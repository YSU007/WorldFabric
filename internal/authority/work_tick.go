package authority

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// WorkTickTopology holds the topology and member observed in the final
// canonical read of a revisioned work snapshot. A topology modification at or
// before the index revision proves that all of those reads used the same layout.
type WorkTickTopology struct {
	store   *Store
	actor   mesh.Identity
	reads   exactRead
	fuse    bool
	guards  []GuardedMotionCommand
	guarded *fusedGuardedMotion
}

// WorkTickSampleStats describes one V2 work sample, including failed reads.
// Durations are measured at the store adapter boundary. Exact request items
// include the topology and member when the final canonical batch carries them.
type WorkTickSampleStats struct {
	MarkerAttempted        bool
	MarkerRead             time.Duration
	CanonicalRead          time.Duration
	DecodeMerge            time.Duration
	MarkerRows             int
	CanonicalRequests      int
	CanonicalRequestedKeys int
	CanonicalValues        int
	FusionAttempted        bool
	FusionUsed             bool
	FusionLimited          bool
	FusionMiss             bool
	FusionRead             time.Duration
}

func (s *WorkTickSampleStats) observeCanonical(read readWorkBatch) readWorkBatch {
	return func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
		start := time.Now()
		rows, err := read(ctx, keys)
		s.CanonicalRead += time.Since(start)
		s.CanonicalRequests++
		s.CanonicalRequestedKeys += len(keys)
		s.CanonicalValues += len(rows)
		return rows, err
	}
}

// ListForTick can include the topology and member without a separate backend
// read. A nil proof requires a current topology read after the work sample.
func (w *WorkIndex) ListForTick(ctx context.Context, actor mesh.Identity, forMotion bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForTick(ctx, actor, forMotion, false, nil)
}

// ListForFusedTick can read today's work markers and the previous tick's
// hot record hints in one snapshot. The current markers still decide coverage.
func (w *WorkIndex) ListForFusedTick(ctx context.Context, actor mesh.Identity, forMotion bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForTick(ctx, actor, forMotion, forMotion, nil)
}

// ListForGuardedFusedTick uses spare exact read slots for up to eight guarded
// commands. A command without an accepted proof never enters a fused write.
func (w *WorkIndex) ListForGuardedFusedTick(ctx context.Context, actor mesh.Identity, commands []GuardedMotionCommand) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForTick(ctx, actor, true, true, commands[:min(len(commands), MaxGuardedMotionCommands)])
}

func (w *WorkIndex) listForTick(ctx context.Context, actor mesh.Identity, forMotion, fuse bool, guards []GuardedMotionCommand) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	var stats WorkTickSampleStats
	if !w.revisioned {
		snapshot, err := w.List(ctx, actor.Node, forMotion)
		return snapshot, nil, stats, err
	}
	tickTopology := &WorkTickTopology{store: w.store, actor: actor, fuse: fuse, guards: guards}
	snapshot, err := w.list(ctx, actor.Node, forMotion, tickTopology, &stats)
	if err != nil || tickTopology.reads.values == nil {
		return snapshot, nil, stats, err
	}
	return snapshot, tickTopology, stats, nil
}

// Topology decodes the captured values without another backend read.
func (p *WorkTickTopology) Topology(ctx context.Context, withMotion bool) (TopologyState, *MotionWriter, error) {
	if withMotion {
		topology, writer, err := p.store.prepareMotionFromRead(ctx, p.actor, p.reads.get)
		if err == nil {
			writer.guarded = p.guarded
		}
		return topology, writer, err
	}
	topology, err := p.store.readTopology(ctx, p.reads.get)
	if err == nil && topology.revision == 0 {
		err = ErrNotFound
	}
	return topology.state(), nil, err
}

func (p *WorkTickTopology) captureFinalBatch(read readWorkBatch, lastKey string) readWorkBatch {
	memberKey := p.store.memberKey(p.actor.Node)
	topologyKey := p.store.topologyKey()
	oversized := false
	return func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
		// The last key also identifies the final request after bisection.
		if keys[len(keys)-1] != lastKey || oversized || len(keys)+2 > authoritykv.MaxReadBatch {
			return read(ctx, keys)
		}
		request := make([]string, len(keys), len(keys)+2)
		copy(request, keys)
		request = append(request, memberKey, topologyKey)
		rows, err := read(ctx, request)
		if errors.Is(err, authoritykv.ErrReadLimit) || errors.Is(err, authoritykv.ErrTransactionLimit) {
			// Use the existing canonical read and bisection path. The
			// caller must read current fences after it finishes.
			oversized = true
			return read(ctx, keys)
		}
		if err != nil {
			return nil, err
		}
		p.reads.values = map[string]authoritykv.Value{memberKey: {}, topologyKey: {}}
		for _, key := range [...]string{topologyKey, memberKey} {
			if len(rows) != 0 && rows[len(rows)-1].Key == key {
				p.reads.values[key] = rows[len(rows)-1]
				rows = rows[:len(rows)-1]
			}
		}
		return rows, nil
	}
}
