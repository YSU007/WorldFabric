package meshnode

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

type tickTopologyKV struct {
	*authoritykv.Memory
	topologyKey       string
	topologyReads     int
	exactMotionReads  int
	canonicalReads    int
	fusedReads        int
	snapshotReads     int
	afterSnapshot     func(int64)
	beforeExactMotion func()
	beforeCanonical   func(count int, fused bool) error
	afterCanonical    func(fused bool)
}

func (kv *tickTopologyKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if strings.HasSuffix(key, "/topology") {
		kv.topologyKey = key
		kv.topologyReads++
	}
	return kv.Memory.Get(ctx, key)
}

func (kv *tickTopologyKV) List(ctx context.Context, prefix string) ([]authoritykv.Value, error) {
	values, _, err := kv.ListRevision(ctx, prefix)
	return values, err
}

func (kv *tickTopologyKV) ListRevision(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
	values, revision, err := kv.Memory.ListRevision(ctx, prefix)
	kv.snapshotReads++
	if err == nil && kv.afterSnapshot != nil {
		kv.afterSnapshot(revision)
	}
	return values, revision, err
}

func (kv *tickTopologyKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	withTopology := len(keys) != 0 && keys[len(keys)-1] == kv.topologyKey
	canonical := len(keys) != 0 && strings.HasPrefix(keys[0], kv.prefix()+"records/")
	fused := withTopology && canonical
	count := len(keys)
	if withTopology {
		if fused {
			kv.fusedReads++
			count -= 2
		} else {
			kv.exactMotionReads++
		}
		if kv.beforeExactMotion != nil {
			kv.beforeExactMotion()
		}
	}
	if canonical {
		kv.canonicalReads++
		if kv.beforeCanonical != nil {
			if err := kv.beforeCanonical(count, fused); err != nil {
				return nil, err
			}
		}
	}
	values, err := kv.Memory.GetMany(ctx, keys)
	if err == nil && canonical && kv.afterCanonical != nil {
		kv.afterCanonical(fused)
	}
	return values, err
}

func (kv *tickTopologyKV) prefix() string {
	return strings.TrimSuffix(kv.topologyKey, "topology")
}

func newObservedTickFixture(t *testing.T, mode string) (*Node, *tickTopologyKV) {
	t.Helper()
	kv := &tickTopologyKV{Memory: authoritykv.NewMemory()}
	var backend authoritykv.Store = kv
	if mode == "unrevisioned" {
		backend = struct{ authoritykv.Store }{kv}
	}
	return newTickFixtureWithWorkIndex(t, backend, mode == "scoped"), kv
}

func TestDurableTickReadsTopologyOnceWithRevisionedSnapshot(t *testing.T) {
	for _, mode := range []string{"legacy", "scoped", "unrevisioned"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			node, kv := newObservedTickFixture(t, mode)
			kv.topologyReads, kv.exactMotionReads, kv.snapshotReads = 0, 0, 0
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			wantReads := 1
			if mode == "unrevisioned" {
				wantReads = 2
			}
			current := node.topology.Load()
			if kv.topologyReads != wantReads || kv.exactMotionReads != 0 || kv.snapshotReads != 1 || current.revision <= 0 ||
				node.projectedTopology.Load() != current.revision {
				t.Fatalf("empty tick took %d topology reads, %d exact reads, %d snapshots, projected %d from %d",
					kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, node.projectedTopology.Load(), current.revision)
			}
		})
	}
}

func TestDurableTickUsesMotionReadAsTopologyProof(t *testing.T) {
	for _, mode := range []string{"legacy", "scoped"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			node, kv := newObservedTickFixture(t, mode)
			mover := tickMover(t, node)
			kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, kv.canonicalReads, kv.fusedReads = 0, 0, 0, 0, 0
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			wantExact, wantCanonical, wantFused := 1, 0, 0
			if mode == "scoped" {
				wantExact, wantCanonical, wantFused = 0, 1, 1
			}
			if kv.topologyReads != 0 || kv.exactMotionReads != wantExact || kv.snapshotReads != 1 ||
				kv.canonicalReads != wantCanonical || kv.fusedReads != wantFused {
				t.Fatalf("motion tick took %d topology reads, %d exact metadata reads, %d snapshots, %d canonical batches and %d fused batches",
					kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, kv.canonicalReads, kv.fusedReads)
			}
			current := readTickMover(t, node, mover.Authority.Entity)
			if current.State.Position.X != .001 || node.known[current.Authority.Entity].revision != current.Revision ||
				node.projectedTopology.Load() != node.topology.Load().revision {
				t.Fatalf("the exact read did not admit one projected motion step: %+v", current)
			}
		})
	}
}

func TestDurableTickWithoutMotionWriterDoesNotAdvanceScope(t *testing.T) {
	for _, reason := range []string{"frozen", "member_replaced"} {
		t.Run(reason, func(t *testing.T) {
			ctx := context.Background()
			node, kv := newObservedTickFixture(t, "scoped")
			mover := tickMover(t, node)
			wantErr := authority.ErrFenced
			if reason == "frozen" {
				writeTopologyAdmission(t, ctx, kv, kv.prefix(), node.topology.Load().value, node.member.Cell)
				wantErr = errFrozenCell
			} else {
				kv.beforeExactMotion = func() {
					replacement := node.member
					replacement.Incarnation = "motion-replacement"
					if err := node.store.Attach(ctx, replacement); err != nil {
						t.Fatal(err)
					}
				}
			}
			kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, kv.fusedReads = 0, 0, 0, 0
			if err := node.tick(ctx); !errors.Is(err, wantErr) {
				t.Fatalf("missing writer returned %v, wanted %v", err, wantErr)
			}
			if kv.topologyReads != 0 || kv.exactMotionReads != 0 || kv.fusedReads != 1 || kv.snapshotReads != 1 ||
				node.scopeRevision != 0 || node.projectedTopology.Load() != 0 || len(node.known) != 0 {
				t.Fatalf("missing writer issued %d topology reads, %d exact reads, %d fused batches, %d snapshots, published horizon %d",
					kv.topologyReads, kv.exactMotionReads, kv.fusedReads, kv.snapshotReads, node.scopeRevision)
			}
			if current := readTickMover(t, node, mover.Authority.Entity); current.Revision != mover.Revision {
				t.Fatalf("missing writer advanced motion: %+v", current)
			}
			if reason == "frozen" {
				kv.topologyReads, kv.exactMotionReads, kv.snapshotReads = 0, 0, 0
				if err := node.tick(ctx); !errors.Is(err, errFrozenCell) {
					t.Fatalf("cached frozen assignment returned %v", err)
				}
				if kv.topologyReads != 1 || kv.exactMotionReads != 0 || kv.snapshotReads != 0 {
					t.Fatalf("frozen tick took %d topology reads, %d exact reads, %d snapshots",
						kv.topologyReads, kv.exactMotionReads, kv.snapshotReads)
				}
			}
		})
	}
}

func TestDurableTickFusesStaticReadAndKeepsColdTopologyCheck(t *testing.T) {
	ctx := context.Background()
	node, kv := newObservedTickFixture(t, "scoped")
	record, err := node.store.Create(ctx, node.identity(), entity.Spec{Kind: "static"})
	if err != nil {
		t.Fatal(err)
	}
	kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, kv.canonicalReads, kv.fusedReads = 0, 0, 0, 0, 0
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if kv.topologyReads != 0 || kv.exactMotionReads != 0 || kv.snapshotReads != 1 || kv.canonicalReads != 1 ||
		kv.fusedReads != 1 || node.known[record.Authority.Entity].replica == nil {
		t.Fatalf("static row did not use fused topology: current %d, exact %d, prefix %d, canonical %d, fused %d",
			kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, kv.canonicalReads, kv.fusedReads)
	}
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if kv.topologyReads != 1 || kv.exactMotionReads != 0 || kv.snapshotReads != 2 || kv.canonicalReads != 1 || kv.fusedReads != 1 {
		t.Fatalf("cold cache skipped the current topology check: current %d, exact %d, prefix %d, canonical %d, fused %d",
			kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, kv.canonicalReads, kv.fusedReads)
	}
	var out strings.Builder
	node.load.workTickSample.writeMetrics(&out)
	for _, want := range []string{
		`dwe_world_work_tick_sample_stage_duration_seconds_count{stage="marker_range"} 2`,
		`dwe_world_work_tick_sample_stage_duration_seconds_count{stage="canonical_read"} 2`,
		`dwe_world_work_tick_sample_stage_duration_seconds_count{stage="decode_merge"} 2`,
		`dwe_world_work_tick_sample_items_total{kind="marker_rows"} 2`,
		`dwe_world_work_tick_sample_items_total{kind="canonical_requests"} 1`,
		`dwe_world_work_tick_sample_items_total{kind="canonical_requested_keys"} 3`,
		`dwe_world_work_tick_sample_items_total{kind="canonical_values"} 3`,
		`dwe_world_work_tick_sample_topology_total{source="proof"} 1`,
		`dwe_world_work_tick_sample_topology_total{source="store"} 1`,
	} {
		if !strings.Contains(out.String(), want+"\n") {
			t.Errorf("missing metric %q", want)
		}
	}
}

func TestDurableTickUsesOptInFusedWorkRead(t *testing.T) {
	ctx := context.Background()
	node, _ := newObservedTickFixture(t, "scoped")
	mover := tickMover(t, node)
	if _, err := node.store.Create(ctx, node.identity(), entity.Spec{Kind: "static"}); err != nil {
		t.Fatal(err)
	}
	fused := &node.load.workTickSample
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if fused.fusionAttempted.Load() != 0 || fused.fusionUsed.Load() != 0 {
		t.Fatal("the default tick attempted a mixed work read")
	}

	node.config.FusedWorkTickRead = true
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if fused.fusionAttempted.Load() != 0 {
		t.Fatal("fusion attempted before collecting hot work hints")
	}
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	current := readTickMover(t, node, mover.Authority.Entity)
	if current.State.Position.X != .003 || node.known[current.Authority.Entity].revision != current.Revision {
		t.Fatalf("expected one additional fenced motion step and its projection, got %+v", current)
	}
	var output strings.Builder
	fused.writeMetrics(&output)
	for _, want := range []string{
		`dwe_world_work_tick_fusion_total{outcome="attempted"} 1`,
		`dwe_world_work_tick_fusion_total{outcome="used"} 1`,
		`dwe_world_work_tick_fusion_total{outcome="limited"} 0`,
		`dwe_world_work_tick_fusion_total{outcome="miss"} 0`,
		`dwe_world_work_tick_sample_stage_duration_seconds_count{stage="fused_read"} 1`,
	} {
		if !strings.Contains(output.String(), want+"\n") {
			t.Errorf("missing metric %q", want)
		}
	}
	unseen := tickMover(t, node)
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	next := readTickMover(t, node, unseen.Authority.Entity)
	if next.State.Position.X != .001 || fused.fusionAttempted.Load() != 2 ||
		fused.fusionUsed.Load() != 1 || fused.fusionMiss.Load() != 1 {
		t.Fatalf("new mover did not fall back exactly once: %+v", next)
	}
}

func TestDurableTickRechecksTopologyAfterOversizedFusedRead(t *testing.T) {
	for _, limit := range []error{authoritykv.ErrReadLimit, authoritykv.ErrTransactionLimit} {
		t.Run(limit.Error(), func(t *testing.T) {
			checkDurableTickRechecksTopologyAfterOversizedFusedRead(t, limit)
		})
	}
}

func TestDurableTickUsesOptInFusedMarkerDelta(t *testing.T) {
	ctx := context.Background()
	node, _ := newObservedTickFixture(t, "scoped")
	mover := tickMover(t, node)
	node.config.FusedWorkTickRead = true
	node.config.FusedWorkMarkerDelta = true
	for range 2 {
		if err := node.tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	current := readTickMover(t, node, mover.Authority.Entity)
	if current.State.Position.X != .002 || node.known[current.Authority.Entity].revision != current.Revision {
		t.Fatalf("delta sample failed to advance movement and projection: %+v", current)
	}
	var output strings.Builder
	node.load.workTickSample.writeMetrics(&output)
	for _, want := range []string{
		`dwe_world_work_tick_marker_delta_total{outcome="attempted"} 1`,
		`dwe_world_work_tick_marker_delta_total{outcome="proved"} 1`,
		`dwe_world_work_tick_marker_delta_total{outcome="fallback"} 0`,
		`dwe_world_work_tick_marker_delta_rows_total 0`,
	} {
		if !strings.Contains(output.String(), want+"\n") {
			t.Errorf("missing metric %q", want)
		}
	}
}

func checkDurableTickRechecksTopologyAfterOversizedFusedRead(t *testing.T, limit error) {
	t.Helper()
	ctx := context.Background()
	node, kv := newObservedTickFixture(t, "scoped")
	first := tickMover(t, node)
	second := tickMover(t, node)
	layout := node.topology.Load().value
	kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, kv.canonicalReads, kv.fusedReads = 0, 0, 0, 0, 0
	kv.beforeCanonical = func(count int, fused bool) error {
		if fused {
			return limit
		}
		if count == 2 {
			return authoritykv.ErrReadLimit
		}
		return nil
	}
	successfulReads := 0
	kv.afterCanonical = func(fused bool) {
		if fused {
			t.Fatal("oversized batch returned fences")
		}
		successfulReads++
		if successfulReads == 2 {
			writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout, node.member.Cell)
			writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout)
		}
	}
	if err := node.tick(ctx); !errors.Is(err, ErrTopologyChanging) {
		t.Fatalf("fallback accepted a fence that expired during the canonical reads: %v", err)
	}
	if kv.topologyReads != 0 || kv.exactMotionReads != 1 || kv.snapshotReads != 1 || kv.canonicalReads != 4 ||
		kv.fusedReads != 1 || successfulReads != 2 || node.scopeRevision != 0 || node.projectedTopology.Load() != 0 {
		t.Fatalf("fallback did not bisect then read fresh fences: current %d, exact %d, prefix %d, canonical %d, fused %d, successful %d",
			kv.topologyReads, kv.exactMotionReads, kv.snapshotReads, kv.canonicalReads, kv.fusedReads, successfulReads)
	}
	for _, before := range []authority.Record{first, second} {
		if current := readTickMover(t, node, before.Authority.Entity); current.Revision != before.Revision {
			t.Fatalf("rejected work advanced movement: %+v", current)
		}
	}
}

func TestDurableTickRejectsMotionWhenTopologyChangesAfterFusedRead(t *testing.T) {
	ctx := context.Background()
	node, kv := newObservedTickFixture(t, "scoped")
	mover := tickMover(t, node)
	layout := node.topology.Load().value
	kv.afterCanonical = func(fused bool) {
		if fused {
			writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout, node.member.Cell)
		}
	}
	if err := node.tick(ctx); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("motion CAS did not fence a change after sampling: %v", err)
	}
	if current := readTickMover(t, node, mover.Authority.Entity); current.Revision != mover.Revision {
		t.Fatalf("stale captured topology allowed a motion write: %+v", current)
	}
}

func TestDurableTickRejectsFreezeAndThawAfterSnapshot(t *testing.T) {
	for _, mode := range []string{"legacy", "scoped", "unrevisioned"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			node, kv := newObservedTickFixture(t, mode)
			mover := tickMover(t, node)
			layout := node.topology.Load().value
			kv.afterSnapshot = func(int64) {
				writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout, node.member.Cell)
				writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout)
			}
			if err := node.tick(ctx); !errors.Is(err, ErrTopologyChanging) {
				t.Fatalf("freeze and thaw kept routing version %d, tick error %v", layout.Version, err)
			}
			if node.scopeRevision != 0 || node.projectedTopology.Load() != 0 || len(node.known) != 0 {
				t.Fatal("rejected work advanced projection")
			}
			if current := readTickMover(t, node, mover.Authority.Entity); current.Revision != mover.Revision {
				t.Fatalf("rejected work simulated motion: %+v", current)
			}
			kv.afterSnapshot = nil
			if err := node.tick(ctx); err != nil {
				t.Fatalf("next tick after thaw: %v", err)
			}
			if current := readTickMover(t, node, mover.Authority.Entity); current.State.Position.X != .001 ||
				node.known[current.Authority.Entity].revision != current.Revision {
				t.Fatalf("thawed work did not make one projected step: %+v", current)
			}
		})
	}
}

func TestDurableTickAllowsNewerCanonicalReadWithinSnapshotTopology(t *testing.T) {
	ctx := context.Background()
	node, kv := newObservedTickFixture(t, "scoped")
	record, err := node.store.Create(ctx, node.identity(), entity.Spec{Kind: "static"})
	if err != nil {
		t.Fatal(err)
	}
	kv.afterSnapshot = func(revision int64) {
		state, err := entity.Restore(record.State)
		if err != nil {
			t.Fatal(err)
		}
		command := entity.Command{Target: record.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}
		if err := state.Apply(command); err != nil {
			t.Fatal(err)
		}
		record, err = node.store.Commit(ctx, node.identity(), record, authority.Update{State: state.Snapshot()})
		if err != nil || record.Revision <= revision {
			t.Fatalf("write after snapshot %d yielded %d, %v", revision, record.Revision, err)
		}
	}
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if known := node.known[record.Authority.Entity]; known.revision != record.Revision ||
		known.replica == nil || known.replica.View.Position.X != 1 || node.scopeRevision >= record.Revision {
		t.Fatalf("canonical revision %d at horizon %d was not projected: %+v", record.Revision, node.scopeRevision, known)
	}
}

func TestDurableTickRejectsDifferentMotionWriterTopology(t *testing.T) {
	ctx := context.Background()
	kv := &tickTopologyKV{Memory: authoritykv.NewMemory()}
	node := newTickFixture(t, kv)
	mover := tickMover(t, node)
	layout := node.topology.Load().value
	kv.beforeExactMotion = func() {
		writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout, node.member.Cell)
		writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout)
	}
	if err := node.tick(ctx); !errors.Is(err, ErrTopologyChanging) {
		t.Fatalf("writer prepared under a newer topology: %v", err)
	}
	if current := readTickMover(t, node, mover.Authority.Entity); current.Revision != mover.Revision ||
		node.projectedTopology.Load() != 0 {
		t.Fatalf("motion or projection crossed topology revisions: %+v", current)
	}
}

func TestDurableTickRevalidatesWorkReadAfterSample(t *testing.T) {
	for _, work := range []string{"motion_readback", "slow_timer"} {
		t.Run(work, func(t *testing.T) {
			ctx := context.Background()
			kv := &tickTopologyKV{Memory: authoritykv.NewMemory()}
			noRevisionAck := &tickKV{Store: kv}
			node := newTickFixture(t, noRevisionAck)
			mover := tickMover(t, node)
			if work == "slow_timer" {
				due := authority.Timer{ID: "now", At: time.Unix(1, 0), Command: entity.Command{
					Target: mover.Authority.Entity, Kind: entity.SetVelocity,
				}}
				var err error
				mover, err = node.store.Commit(ctx, node.identity(), mover, authority.Update{State: mover.State, Timers: []authority.Timer{due}})
				if err != nil {
					t.Fatal(err)
				}
			}
			layout := node.topology.Load().value
			noRevisionAck.hook = func(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
				ok, err := kv.Transact(ctx, checks, writes)
				if err != nil || !ok {
					t.Fatalf("commit under sampled topology: %t, %v", ok, err)
				}
				writeTopologyAdmission(t, ctx, kv, kv.prefix(), layout, node.member.Cell)
				return ok, err
			}
			if err := node.tick(ctx); !errors.Is(err, ErrTopologyChanging) {
				t.Fatalf("late read crossed topology freeze: %v", err)
			}
			if current := readTickMover(t, node, mover.Authority.Entity); current.Revision <= mover.Revision ||
				node.scopeRevision != 0 || node.projectedTopology.Load() != 0 || len(node.known) != 0 {
				t.Fatalf("late read either failed the valid write or advanced the projection: %+v", current)
			}
		})
	}
}

func TestDurableWorkTickSampleReportsFailedCanonicalReadWithoutTopologyAttempt(t *testing.T) {
	ctx := context.Background()
	node, kv := newObservedTickFixture(t, "scoped")
	tickMover(t, node)
	kv.beforeCanonical = func(int, bool) error { return authoritykv.ErrUnavailable }
	kv.topologyReads, kv.exactMotionReads = 0, 0
	if err := node.tick(ctx); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("canonical read failure changed: %v", err)
	}
	stats := &node.load.workTickSample
	if stats.markerRows.Load() != 1 || stats.requests.Load() != 1 ||
		stats.requestedKeys.Load() != 3 || stats.values.Load() != 0 ||
		stats.topologyProof.Load() != 0 || stats.topologyStore.Load() != 0 ||
		kv.topologyReads != 0 || kv.exactMotionReads != 0 {
		t.Fatal("failed canonical read triggered a topology read or lost its diagnostic counts")
	}
}
