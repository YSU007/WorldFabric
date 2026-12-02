package profilemesh

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

const (
	supplierRetentionRows  = 1 << 20
	supplierRetentionBytes = 256 << 20
	supplierRetentionAge   = 15 * time.Second
)

var errSupplierRetentionLimit = errors.New("supplier snapshot exceeds retained baseline budget")

type supplierDeltaState struct {
	gate     chan struct{} // One independently fenced refresh per Runtime.
	baseline *supplierDeltaBaseline
	frames   atomic.Uint64
	changes  atomic.Uint64
	resets   atomic.Uint64
	fallback atomic.Uint64
}

type supplierDeltaBaseline struct {
	manifest mesh.SupplierSnapshot
	bounds   foundation.Bounds
	expires  time.Time
	runs     []supplierCachedRun
}

type supplierCachedRun struct {
	rows     []supplierRow
	sequence uint64
	bytes    int
	reset    bool
	changes  int
}

type supplierRetentionBudget struct{ rows, bytes int }

func (b *supplierRetentionBudget) add(rows, bytes int) error {
	if rows > supplierRetentionRows-b.rows || bytes > supplierRetentionBytes-b.bytes {
		return errSupplierRetentionLimit
	}
	b.rows += rows
	b.bytes += bytes
	return nil
}

// SupplierDeltaStats counts supplier frames, changed rows and resets only
// from complete, revalidated full-world captures.
func (r *Runtime) SupplierDeltaStats() (frames, changes, resets, fallbacks uint64) {
	if r.supplierDelta == nil {
		return 0, 0, 0, 0
	}
	return r.supplierDelta.frames.Load(), r.supplierDelta.changes.Load(), r.supplierDelta.resets.Load(), r.supplierDelta.fallback.Load()
}

func (d *supplierDeltaState) publish(stage *supplierDeltaBaseline) {
	d.baseline = stage
	if stage == nil {
		d.fallback.Add(1)
		return
	}
	stage.expires = time.Now().Add(supplierRetentionAge)
	for _, run := range stage.runs {
		if run.reset {
			d.resets.Add(1)
		} else {
			d.frames.Add(1)
			d.changes.Add(uint64(run.changes))
		}
	}
}

func (r *Runtime) pullSupplierDelta(ctx context.Context, bounds foundation.Bounds, manifest mesh.SupplierSnapshot) ([]entity.View, *supplierDeltaBaseline, error) {
	prior := r.supplierDelta.baseline
	if prior != nil && (prior.bounds != bounds || !sameSupplierManifest(prior.manifest, manifest)) {
		prior, r.supplierDelta.baseline = nil, nil
	}
	replay := prior != nil && time.Now().Before(prior.expires)
	var budget supplierRetentionBudget
	cached, err := pullSupplierRuns(ctx, len(manifest.Suppliers), func(ctx context.Context, i int) (supplierCachedRun, error) {
		var before *supplierCachedRun
		if prior != nil {
			before = &prior.runs[i]
		}
		var cursor *supplierCachedRun
		if replay {
			cursor = before
		}
		frame, err := r.readSupplierFrame(ctx, bounds, manifest, manifest.Suppliers[i], cursor)
		if err != nil {
			return supplierCachedRun{}, err
		}
		return applySupplierFrame(before, frame)
	}, func(run supplierCachedRun) error {
		return budget.add(len(run.rows), run.bytes)
	})
	if err != nil {
		return nil, nil, err
	}
	views, err := mergeDetachedSupplierRuns(ctx, cached)
	if err != nil {
		return nil, nil, err
	}
	return views, &supplierDeltaBaseline{manifest: manifest, bounds: bounds, runs: cached}, nil
}

func mergeDetachedSupplierRuns(ctx context.Context, cached []supplierCachedRun) ([]entity.View, error) {
	runs := make([][]supplierRow, len(cached))
	for i, source := range cached {
		runs[i] = source.rows
	}
	views, err := mergeSupplierRuns(ctx, runs, false)
	if err != nil {
		return nil, err
	}
	// The result's components belong to the caller. The per-supplier baselines
	// must stay immutable, even when a later frame changes only one supplier.
	for i, view := range views {
		if i%2048 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		views[i] = view.Clone()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return views, nil
}

// chargeSupplierRow accounts for the retained scalar row, component metadata,
// and owned payload. This is a logical budget independent of Go heap layout.
func chargeSupplierRow(row supplierRow) int {
	const rowBytes, componentBytes = 64, 64
	size := rowBytes + len(row.view.Kind)
	for key, data := range row.view.Components {
		size += componentBytes + len(key) + len(data)
	}
	return size
}

func applySupplierFrame(prior *supplierCachedRun, frame mesh.ReplicaFrame) (supplierCachedRun, error) {
	if frame.Sequence < frame.Base || (frame.Sequence == frame.Base && len(frame.Changes) != 0) {
		return supplierCachedRun{}, mesh.ErrObservationLimits
	}
	if frame.Reset {
		return resetSupplierRun(prior, frame)
	}
	if prior == nil || frame.Base != prior.sequence {
		return supplierCachedRun{}, mesh.ErrObservationLimits
	}
	return patchSupplierRun(*prior, frame)
}

func resetSupplierRun(prior *supplierCachedRun, frame mesh.ReplicaFrame) (supplierCachedRun, error) {
	if frame.Base != 0 || (prior != nil && frame.Sequence < prior.sequence) {
		return supplierCachedRun{}, mesh.ErrObservationLimits
	}
	if len(frame.Changes) > supplierRetentionRows {
		return supplierCachedRun{}, errSupplierRetentionLimit
	}
	unchanged := prior != nil && prior.sequence == frame.Sequence
	if unchanged && len(prior.rows) != len(frame.Changes) {
		return supplierCachedRun{}, mesh.ErrObservationLimits
	}
	out := supplierCachedRun{sequence: frame.Sequence, reset: true}
	oldPosition := 0
	for _, change := range frame.Changes {
		row := supplierRow{view: change.Replica.View, epoch: change.Replica.Epoch}
		if prior != nil {
			for oldPosition < len(prior.rows) && prior.rows[oldPosition].view.ID < change.ID {
				oldPosition++
			}
			present := oldPosition < len(prior.rows) && prior.rows[oldPosition].view.ID == change.ID
			if present {
				if !validSupplierAdvance(prior.rows[oldPosition], row, unchanged) {
					return supplierCachedRun{}, mesh.ErrObservationLimits
				}
			} else if unchanged {
				return supplierCachedRun{}, mesh.ErrObservationLimits
			}
		}
		out.bytes += chargeSupplierRow(row)
		if out.bytes > supplierRetentionBytes {
			return supplierCachedRun{}, errSupplierRetentionLimit
		}
	}
	if unchanged {
		out.rows = prior.rows
	} else {
		out.rows = packSupplierRows(frame.Changes)
	}
	return out, nil
}

func patchSupplierRun(prior supplierCachedRun, frame mesh.ReplicaFrame) (supplierCachedRun, error) {
	out := supplierCachedRun{sequence: frame.Sequence, bytes: prior.bytes, changes: len(frame.Changes), rows: prior.rows}
	if len(frame.Changes) == 0 {
		return out, nil
	}
	indices := make([]int, len(frame.Changes))
	total := len(prior.rows)
	for i, change := range frame.Changes {
		index, present := slices.BinarySearchFunc(prior.rows, change.ID, func(row supplierRow, id foundation.EntityID) int {
			return cmp.Compare(row.view.ID, id)
		})
		indices[i] = index
		if present {
			total--
			out.bytes -= chargeSupplierRow(prior.rows[index])
		}
		if change.Replica == nil {
			if !present {
				return supplierCachedRun{}, mesh.ErrObservationLimits
			}
			continue
		}
		row := supplierRow{view: change.Replica.View, epoch: change.Replica.Epoch}
		if present && !validSupplierAdvance(prior.rows[index], row, false) {
			return supplierCachedRun{}, mesh.ErrObservationLimits
		}
		total++
		out.bytes += chargeSupplierRow(row)
	}
	if total > supplierRetentionRows || out.bytes > supplierRetentionBytes {
		return supplierCachedRun{}, errSupplierRetentionLimit
	}
	out.rows = make([]supplierRow, 0, total)
	from := 0
	for i, change := range frame.Changes {
		index := indices[i]
		out.rows = append(out.rows, prior.rows[from:index]...)
		from = index
		if index < len(prior.rows) && prior.rows[index].view.ID == change.ID {
			from++
		}
		if change.Replica != nil {
			out.rows = append(out.rows, supplierRow{view: change.Replica.View, epoch: change.Replica.Epoch})
		}
	}
	out.rows = append(out.rows, prior.rows[from:]...)
	return out, nil
}

func validSupplierAdvance(old, next supplierRow, unchanged bool) bool {
	if old.epoch != next.epoch {
		return !unchanged && old.epoch < next.epoch
	}
	if old.view.Version != next.view.Version {
		return !unchanged && old.view.Version < next.view.Version
	}
	return old.view.Kind == next.view.Kind && old.view.Position == next.view.Position &&
		maps.EqualFunc(old.view.Components, next.view.Components, bytes.Equal)
}
