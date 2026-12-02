package meshnode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type timerTopologyHintWitness struct {
	timerFinalizeBackend
	points        atomic.Uint64
	prepareReads  atomic.Uint64
	prepareWrites atomic.Uint64
	beforePrepare func(context.Context) error
	losePrepare   bool
	loseReadback  bool
	blockReadback atomic.Bool
	preparedID    string
}

func (w *timerTopologyHintWitness) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if strings.HasSuffix(key, "/topology") {
		w.points.Add(1)
	}
	if strings.Contains(key, "/records/") && w.blockReadback.CompareAndSwap(true, false) {
		return authoritykv.Value{}, false, authoritykv.ErrUnavailable
	}
	return w.timerFinalizeBackend.Get(ctx, key)
}

func (w *timerTopologyHintWitness) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	if len(keys) == 6 && slices.ContainsFunc(keys, func(key string) bool { return strings.HasSuffix(key, "/topology") }) {
		// Includes both prepare and target commit reads of the same controls.
		w.prepareReads.Add(1)
	}
	return w.timerFinalizeBackend.GetMany(ctx, keys)
}

func (w *timerTopologyHintWitness) TransactRevision(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	for _, write := range writes {
		if write.Delete || !strings.Contains(write.Key, "/records/") {
			continue
		}
		var row authority.Record
		if err := json.Unmarshal(write.Data, &row); err != nil {
			return false, 0, err
		}
		if row.Migration == nil || !row.Migration.TimerTargetFinalize || row.Migration.Stage != authority.Transferring {
			continue
		}
		w.prepareWrites.Add(1)
		if before := w.beforePrepare; before != nil {
			w.beforePrepare = nil
			if err := before(ctx); err != nil {
				return false, 0, err
			}
		}
		ok, revision, err := w.timerFinalizeBackend.TransactRevision(ctx, checks, writes)
		if ok && err == nil {
			w.preparedID = row.Migration.ID
			if w.losePrepare {
				w.blockReadback.Store(w.loseReadback)
				return false, 0, authoritykv.ErrResultUnknown
			}
		}
		return ok, revision, err
	}
	return w.timerFinalizeBackend.TransactRevision(ctx, checks, writes)
}

func TestDueTimerTopologyHintPreservesFencedRoutes(t *testing.T) {
	for _, variant := range []string{"baseline", "saved", "frozen", "frozen_after_read",
		"boundary_before_read", "boundary_after_read", "boundary_target_detached", "unchanged_target_detached",
		"source_replaced", "same_cell", "out_of_bounds", "ordinary", "unknown_prepare", "unknown_unobserved"} {
		t.Run(variant, func(t *testing.T) {
			verifyDueTimerTopologyHint(t, authoritykv.NewMemory(), variant)
		})
		if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
			t.Run("native_"+variant, func(t *testing.T) {
				backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
				if err != nil {
					t.Fatal(err)
				}
				verifyDueTimerTopologyHint(t, backend, variant)
			})
		}
	}
}

func verifyDueTimerTopologyHint(t *testing.T, backend timerFinalizeBackend, variant string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	w := &timerTopologyHintWitness{timerFinalizeBackend: backend}
	fixture := newControlledHandoffCohortWithDeadline(t, ctx, w, 1, false, 1, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	for _, n := range fixture.nodes {
		n.config.DurableEventTimerTransfer = true
		n.config.DurableEventTimerTargetFinalize = true
		n.config.DurableEventTimerActivation = true
	}
	source.config.DurableEventTimerTopologyHint = variant != "baseline"
	before := fixture.before[0]
	id := before.Authority.Entity
	now := time.Now()
	destination := foundation.Vec2{X: 1, Y: before.State.Position.Y}
	switch variant {
	case "same_cell":
		destination.X = -0.5
	case "out_of_bounds":
		destination.X = 3
	}
	command := entity.Command{Target: id, Kind: entity.MoveAndSetComponent, Vector: destination,
		Key: "march", Component: entity.Component{Public: true, Data: []byte("arrived")}}
	timer := authority.Timer{Group: "march", ID: "arrival", At: now.Add(-time.Minute), Command: command}
	base, err := source.store.Commit(ctx, source.identity(), before, authority.Update{
		State: before.State, Timers: []authority.Timer{timer},
	})
	if err != nil {
		t.Fatal(err)
	}
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	old := source.topology.Load()
	var fixturePointReads uint64
	newBoundary := func(ctx context.Context) error {
		beforePoints := w.points.Load()
		defer func() { fixturePointReads += w.points.Load() - beforePoints }()
		assignments := slices.Clone(old.value.Assignments)
		for i := range assignments {
			if assignments[i].Cell == source.member.Cell {
				assignments[i].Bounds.Max.X = 1.5
			} else {
				assignments[i].Bounds.Min.X = 1.5
			}
		}
		_, err := source.store.ApplyTopology(ctx, mesh.TopologyPlan{
			ID: "move-timer-boundary", ExpectedVersion: old.value.Version, Assignments: assignments,
		})
		return err
	}
	switch variant {
	case "frozen":
		if err := freezeDueTimerHintTopology(ctx, backend, fixture.prefix+"topology", old.revision); err != nil {
			t.Fatal(err)
		}
	case "frozen_after_read":
		w.beforePrepare = func(ctx context.Context) error {
			return freezeDueTimerHintTopology(ctx, backend, fixture.prefix+"topology", old.revision)
		}
	case "boundary_before_read", "boundary_target_detached", "source_replaced":
		if err := newBoundary(ctx); err != nil {
			t.Fatal(err)
		}
		if variant == "source_replaced" {
			replacement := source.member
			replacement.Incarnation = "west-replacement"
			if err := source.store.AttachWithEventDeadlineWorkIndex(ctx, replacement, 0); err != nil {
				t.Fatal(err)
			}
		}
		fixturePointReads = 0 // These operations finish before the counters start.
	case "boundary_after_read":
		w.beforePrepare = newBoundary
	case "unknown_prepare", "unknown_unobserved":
		w.losePrepare = true
		w.loseReadback = variant == "unknown_unobserved"
	}
	if variant == "boundary_target_detached" || variant == "unchanged_target_detached" {
		if err := target.store.Detach(ctx, target.identity()); err != nil {
			t.Fatal(err)
		}
	}
	w.points.Store(0)
	w.prepareReads.Store(0)
	cutoff := now
	if variant == "ordinary" {
		cutoff = time.Time{}
	}
	result, err := source.applyDurableAt(ctx, base, command, []authority.Timer{}, &key, cutoff)
	points, prepares, writes := w.points.Load()-fixturePointReads, w.prepareReads.Load(), w.prepareWrites.Load()
	stats := &source.load.timerTopologyHint
	var wantAttempt, wantAvoided, wantFallback, wantConfirmed uint64
	var wantErr error
	switch variant {
	case "baseline":
		if points != 1 || prepares != 2 || writes != 1 {
			t.Fatalf("baseline topology point / exact plan / prepare writes = %d/%d/%d", points, prepares, writes)
		}
	case "saved":
		wantAttempt, wantAvoided, wantConfirmed = 1, 1, 1
		if points != 0 || prepares != 2 || writes != 1 {
			t.Fatalf("hint did not remove only the point read: %d/%d/%d", points, prepares, writes)
		}
	case "frozen", "frozen_after_read":
		wantAttempt, wantAvoided, wantErr = 1, 1, authority.ErrFrozen
		wantWrites := uint64(0)
		if variant == "frozen_after_read" {
			wantWrites = 1
		}
		if points != 0 || writes != wantWrites || w.preparedID != "" {
			t.Fatalf("hint wrote or refreshed a frozen layout: reads=%d writes=%d prepared=%s", points, writes, w.preparedID)
		}
	case "source_replaced":
		wantAttempt, wantAvoided, wantErr = 1, 1, authority.ErrFenced
		if points != 0 || writes != 0 {
			t.Fatalf("replaced source used routing fallback: reads=%d writes=%d", points, writes)
		}
	case "boundary_before_read", "boundary_after_read", "boundary_target_detached", "unchanged_target_detached":
		wantAttempt, wantFallback = 1, 1
		wantWrites := uint64(0)
		if variant == "boundary_after_read" {
			wantWrites = 1 // The attempted migration CAS must reject the changed topology revision.
		}
		if variant == "unchanged_target_detached" {
			wantErr = authority.ErrNoMember
		}
		if points != 1 || writes != wantWrites || w.preparedID != "" {
			t.Fatalf("stale prepare reached storage or did not refresh once: reads=%d writes=%d prepared=%s", points, writes, w.preparedID)
		}
	case "same_cell", "out_of_bounds":
		if variant == "out_of_bounds" {
			wantErr = world.ErrOutOfWorld
		}
		if points != 1 || writes != 0 {
			t.Fatalf("noncrossing case used the hinted path: reads=%d writes=%d", points, writes)
		}
	case "ordinary":
		if points == 0 || writes != 0 {
			t.Fatalf("ordinary move used target timer route: reads=%d writes=%d", points, writes)
		}
	case "unknown_prepare":
		wantAttempt, wantAvoided, wantConfirmed = 1, 1, 1
		if writes != 1 || w.preparedID == "" || result.Migration == nil || result.Migration.ID != w.preparedID {
			t.Fatalf("unknown prepare did not reconcile the same ID: %+v err=%v", result.Migration, err)
		}
	case "unknown_unobserved":
		wantAttempt, wantAvoided, wantErr = 1, 1, authoritykv.ErrResultUnknown
		current, readErr := source.store.Get(ctx, id)
		if readErr != nil || points != 0 || writes != 1 || w.preparedID == "" || current.Migration == nil ||
			current.Migration.ID != w.preparedID || current.Migration.Stage != authority.Transferring ||
			!source.owns(current) || len(current.Timers) != 1 {
			t.Fatalf("unresolved prepare rerouted or changed ownership: reads=%d writes=%d row=%+v err=%v", points, writes, current, readErr)
		}
	}
	if (wantErr == nil && err != nil) || (wantErr != nil && !errors.Is(err, wantErr)) {
		t.Fatalf("applied result = %+v error=%v want=%v", result, err, wantErr)
	}
	if stats.attempted.Load() != wantAttempt || stats.avoidedReads.Load() != wantAvoided ||
		stats.fallbacks.Load() != wantFallback || stats.confirmed.Load() != wantConfirmed {
		t.Fatalf("unexpected route metrics: %d/%d/%d/%d", stats.attempted.Load(), stats.avoidedReads.Load(),
			stats.fallbacks.Load(), stats.confirmed.Load())
	}
	if wantErr == nil && variant != "ordinary" {
		checkDueTimerHintSettlement(t, ctx, source, target, base, key, destination, variant)
		return
	}
	if wantErr != nil {
		inspection, err := source.store.InspectOperations(ctx, id, []string{key.ID})
		if err != nil || len(inspection.Receipts) != 1 || inspection.Receipts[0].Found ||
			(variant != "unknown_unobserved" && inspection.RecordRevision != base.Revision) {
			t.Fatalf("unsettled hinted route changed the timer or created a receipt: %+v err=%v", inspection, err)
		}
	}
}

func freezeDueTimerHintTopology(ctx context.Context, backend timerFinalizeBackend, key string, revision int64) error {
	row, found, err := backend.Get(ctx, key)
	if err != nil || !found || row.Revision != revision {
		return fmt.Errorf("unexpected topology before freezing: found=%v row=%+v err=%v", found, row, err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(row.Data, &raw); err != nil {
		return err
	}
	raw["admission"] = json.RawMessage(`{"change_id":"timer-route-freeze","frozen_cells":["east"]}`)
	data, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	ok, _, err := backend.TransactRevision(ctx, []authoritykv.Check{{Key: key, Revision: row.Revision}},
		[]authoritykv.Write{{Key: key, Data: data}})
	if err == nil && !ok {
		return errors.New("test freeze was rejected")
	}
	return err
}

func checkDueTimerHintSettlement(t *testing.T, ctx context.Context, source, target *Node, base authority.Record,
	key authority.CommandKey, destination foundation.Vec2, variant string,
) {
	t.Helper()
	current, err := source.store.Get(ctx, base.Authority.Entity)
	if err != nil || current.State.Position != destination || len(current.Timers) != 0 {
		t.Fatalf("timer did not commit at the proper destination: %+v error=%v", current, err)
	}
	if variant == "same_cell" || strings.HasPrefix(variant, "boundary_") {
		if !source.owns(current) || current.Authority.Epoch != base.Authority.Epoch || current.Migration != nil {
			t.Fatalf("old layout moved authority out of its actual source Cell: %+v", current)
		}
	} else if !target.owns(current) || current.Authority.Epoch != base.Authority.Epoch+1 || current.Migration == nil {
		t.Fatalf("cross-cell handoff did not advance fenced authority: %+v", current)
	}
	receipts := 0
	_, err = source.store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == current.Authority.Entity && entry.ID == key.ID {
			if entry.Owner != current.Authority.Node || entry.Epoch != current.Authority.Epoch ||
				entry.Version != current.State.Version || entry.Outcome != authority.Applied || entry.Digest != key.Digest {
				return fmt.Errorf("wrong timer receipt: %+v", entry)
			}
			receipts++
		}
		return nil
	})
	if err != nil || receipts != 1 {
		t.Fatalf("expected exactly one durable timer settlement: %d err=%v", receipts, err)
	}
}
