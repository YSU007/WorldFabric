package authority

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type rosterAckTestBackend struct {
	*rosterStampTestBackend
	clusterWrites, plainWrites int
	checks                     []authoritykv.Check
	afterCommit                error
	observeKeys                func([]string)
}

func (b *rosterAckTestBackend) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	if b.observeKeys != nil {
		b.observeKeys(keys)
	}
	return b.rosterStampTestBackend.GetManyWithIdentity(ctx, keys)
}

func (b *rosterAckTestBackend) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	b.plainWrites++
	return b.rosterStampTestBackend.TransactRevision(ctx, checks, writes)
}

func (b *rosterAckTestBackend) TransactRevisionForCluster(ctx context.Context, cluster uint64, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	b.clusterWrites++
	b.checks = slices.Clone(checks)
	if cluster != testStickyCluster {
		return false, 0, authoritykv.ErrClusterChanged
	}
	applied, revision, err := b.rosterStampTestBackend.TransactRevision(ctx, checks, writes)
	if applied && b.afterCommit != nil {
		return false, 0, b.afterCommit
	}
	return applied, revision, err
}

func rosterAckFixture(t *testing.T) (*Store, *WorkIndex, *rosterAckTestBackend, mesh.Identity) {
	t.Helper()
	backend := &rosterAckTestBackend{rosterStampTestBackend: &rosterStampTestBackend{
		stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()},
	}}
	store, index, actor, _ := openRosterStampFixture(t, backend)
	index.EnableRosterWriteAcknowledgements()
	return store, index, backend, actor
}

func stoppingRosterRow(t *testing.T, store *Store, actor mesh.Identity) Record {
	t.Helper()
	row, err := store.Create(context.Background(), actor, entity.Spec{
		Kind: "mover", Position: foundation.Vec2{X: stickyBoundaryShape().Bounds.Min.X + .5}, Velocity: foundation.Vec2{X: -1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func rosterAckSample(t *testing.T, index *WorkIndex, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, *MotionWriter) {
	t.Helper()
	readRosterCache(t, index, actor)
	work, proof, _ := readRosterCache(t, index, actor)
	_, writer, err := proof.Topology(context.Background(), true)
	if err != nil || writer == nil || proof.rosterAck == nil {
		t.Fatalf("missing complete roster witness: %v", err)
	}
	writer.EnableGuardedStops()
	return work, proof, writer
}

func TestRosterAckChainsGuardedStopAndColdStart(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor := rosterAckFixture(t)
	mover := stoppingRosterRow(t, store, actor)
	cold, input := createColdVelocityUnit(t, store, actor)
	work, proof, writer := rosterAckSample(t, index, actor)
	base := index.stickyMarkers.Load()
	stopped, applied, err := writer.TryCommitPageGuarded(ctx, work.Records[:1], time.Now(), time.Second, nil)
	if err != nil || !applied || len(stopped) != 1 || stopped[0].State.Velocity != (foundation.Vec2{}) ||
		backend.clusterWrites != 1 || index.stickyMarkers.Load() != base {
		t.Fatalf("guarded Stop failed or published before the Tick finished: %t, %v", applied, err)
	}
	started, applied, err := proof.TryCommitColdVelocities(ctx, actor, "west", writer.TopologyRevision(), []MotionVelocityInput{input})
	if err != nil || !applied || len(started) != 1 || started[0].State.Velocity.X != 2 || backend.clusterWrites != 2 ||
		!slices.Contains(backend.checks, authoritykv.Check{Key: store.workRosterStampKey(actor.Node), Revision: stopped[0].Revision}) {
		t.Fatalf("cold start did not compare the confirmed Stop stamp: %t, %v, checks=%+v", applied, err, backend.checks)
	}
	proof.PublishRosterAcknowledgements(writer)
	current := index.stickyMarkers.Load()
	if current == base || current.revision != started[0].Revision || index.cached.Load().revision != current.revision || len(current.rows) != 2 ||
		current.rows[0] != (eventWorkMarker{id: mover.Authority.Entity, revision: stopped[0].Revision}) ||
		current.rows[1] != (eventWorkMarker{id: cold.Authority.Entity, revision: started[0].Revision}) {
		t.Fatalf("confirmed changes did not publish together: %+v", current)
	}
	full, delta := backend.fullReads, backend.deltaReads
	refreshed, _, stats := readRosterCache(t, index, actor)
	if stats.MarkerRosterStampProofs != 1 || full != backend.fullReads || delta != backend.deltaReads ||
		refreshed.Records[0].State.Velocity != (foundation.Vec2{}) || refreshed.Records[1].State.Velocity.X != 2 {
		t.Fatalf("next Tick lost a confirmed revision or fetched the prefix: %+v", stats)
	}
	counts := index.RosterAckMetrics()
	if counts["stop_confirmed"] != 1 || counts["cold_confirmed"] != 1 || counts["publish"] != 1 {
		t.Fatalf("flow evidence missing: %+v", counts)
	}
}

func TestRosterAckExternalCreateForcesKnownRejectionAndOrdinaryWrite(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor := rosterAckFixture(t)
	stoppingRosterRow(t, store, actor)
	work, proof, writer := rosterAckSample(t, index, actor)
	base := index.stickyMarkers.Load()
	if _, err := store.RaiseEntityIDFloor(ctx, WideMotionPageWidth); err != nil {
		t.Fatal(err)
	}
	foreign := createRosterCacheRow(t, store, actor, "created-after-proof")
	plain := backend.plainWrites
	_, applied, err := writer.TryCommitPageGuarded(ctx, work.Records, time.Now(), time.Second, nil)
	if err != nil || !applied || backend.clusterWrites != 1 || backend.plainWrites != plain+1 {
		t.Fatalf("known failed comparison did not permit one original transaction: %t, %v", applied, err)
	}
	proof.PublishRosterAcknowledgements(writer)
	if index.stickyMarkers.Load() != base || index.RosterAckMetrics()["stop_compare_miss"] != 1 {
		t.Fatal("failed roster comparison created a false acknowledged baseline")
	}
	updated, _, stats := readRosterCache(t, index, actor)
	if stats.MarkerRosterStampMisses != 1 || !slices.Contains(updated.Indexed, foreign.Authority.Entity) {
		t.Fatal("fallback inventory omitted the externally created row")
	}
}

func TestRosterAckExternalDeletePreventsSyntheticRoster(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor := rosterAckFixture(t)
	_, input := createColdVelocityUnit(t, store, actor)
	if _, err := store.RaiseEntityIDFloor(ctx, WideMotionPageWidth); err != nil {
		t.Fatal(err)
	}
	departing := createRosterCacheRow(t, store, actor, "departing")
	_, proof, writer := rosterAckSample(t, index, actor)
	base := index.stickyMarkers.Load()
	if _, err := store.Commit(ctx, actor, departing, Update{State: departing.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	plain := backend.plainWrites
	if _, applied, err := proof.TryCommitColdVelocities(ctx, actor, "west", writer.TopologyRevision(), []MotionVelocityInput{input}); err != nil || !applied || backend.clusterWrites != 1 || backend.plainWrites != plain+1 {
		t.Fatalf("detected external deletion did not follow the ordinary fenced path: %t %v", applied, err)
	}
	proof.PublishRosterAcknowledgements(writer)
	if index.stickyMarkers.Load() != base || index.RosterAckMetrics()["cold_compare_miss"] != 1 {
		t.Fatal("external deletion allowed synthetic advancement")
	}
	remaining, _, stats := readRosterCache(t, index, actor)
	if stats.MarkerRosterStampMisses != 1 || slices.Contains(remaining.Indexed, departing.Authority.Entity) {
		t.Fatal("fallback inventory retained the deleted entity")
	}
}

func TestRosterAckCanUseCompleteFallbackAfterStampMiss(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor := rosterAckFixture(t)
	stoppingRosterRow(t, store, actor)
	readRosterCache(t, index, actor)
	added := createRosterCacheRow(t, store, actor, "present-before-sample")
	work, proof, stats := readRosterCache(t, index, actor)
	if stats.MarkerRosterStampMisses != 1 || proof.rosterAck == nil || !slices.Contains(work.Indexed, added.Authority.Entity) {
		t.Fatalf("complete identified fallback lost the sampled stamp: %+v", stats)
	}
	_, writer, err := proof.Topology(ctx, true)
	if err != nil || writer == nil {
		t.Fatalf("writer did not use the complete fallback: %v", err)
	}
	writer.EnableGuardedStops()
	if _, applied, err := writer.TryCommitPageGuarded(ctx, work.Records[:1], time.Now(), time.Second, nil); !applied || err != nil || backend.clusterWrites != 1 {
		t.Fatalf("fallback witness did not admit the next confirmed Stop: %t %v", applied, err)
	}
	proof.PublishRosterAcknowledgements(writer)
	refreshed, _, stats := readRosterCache(t, index, actor)
	if stats.MarkerRosterStampProofs != 1 || !slices.Contains(refreshed.Indexed, added.Authority.Entity) {
		t.Fatal("acknowledgement lost the newly proved member of the roster")
	}
}

func TestRosterAckUnknownNeverReplaysStopOrCold(t *testing.T) {
	for _, failure := range []struct {
		name string
		err  error
		cold bool
	}{
		{name: "lost_stop", err: authoritykv.ErrResultUnknown},
		{name: "lost_cold", err: authoritykv.ErrResultUnknown, cold: true},
		{name: "cluster_changed", err: authoritykv.ErrClusterChanged},
	} {
		t.Run(failure.name, func(t *testing.T) {
			ctx := context.Background()
			store, index, backend, actor := rosterAckFixture(t)
			before := stoppingRosterRow(t, store, actor)
			cold, input := createColdVelocityUnit(t, store, actor)
			work, proof, writer := rosterAckSample(t, index, actor)
			base := index.stickyMarkers.Load()
			beforePlain := backend.plainWrites
			backend.afterCommit = failure.err
			var applied bool
			var err error
			if failure.cold {
				before = cold
				_, applied, err = proof.TryCommitColdVelocities(ctx, actor, "west", writer.TopologyRevision(), []MotionVelocityInput{input})
			} else {
				_, applied, err = writer.TryCommitPageGuarded(ctx, work.Records[:1], time.Now(), time.Second, nil)
			}
			if applied || !errors.Is(err, failure.err) || !errors.Is(err, authoritykv.ErrResultUnknown) ||
				backend.clusterWrites != 1 || beforePlain != backend.plainWrites {
				t.Fatalf("unsafe response was retried or acknowledged: %t, %v", applied, err)
			}
			proof.PublishRosterAcknowledgements(writer)
			if index.stickyMarkers.Load() != base || storedRecord(t, store, before.Authority.Entity).State.Version != before.State.Version+1 {
				t.Fatal("unknown acknowledgement advanced proof or committed an extra command")
			}
		})
	}
}

func TestRosterAckSkipsExtraComparisonOverBudget(t *testing.T) {
	ctx := context.Background()
	store, index, backend, actor := rosterAckFixture(t)
	row := stoppingRosterRow(t, store, actor)
	_, proof, _ := rosterAckSample(t, index, actor)
	writes := []authoritykv.Write{{Key: store.workKey(actor.Node, row.Authority.Entity), Data: workIndexV1}}
	stamps, err := store.workRosterStampWrites(writes)
	if err != nil {
		t.Fatal(err)
	}
	if handled, _, err := store.tryRosterWrite(ctx, proof.rosterAck, make([]authoritykv.Check, maxMotionOperationsPerList-1), writes, stamps, 0, false); handled || err != nil ||
		backend.clusterWrites != 0 || index.RosterAckMetrics()["stop_budget_skip"] != 1 {
		t.Fatal("extra stamp comparison exceeded the configured transaction limit")
	}
}

func TestRosterAckOldPublisherCannotOverwriteFreshRoster(t *testing.T) {
	ctx := context.Background()
	store, index, _, actor := rosterAckFixture(t)
	stoppingRosterRow(t, store, actor)
	work, proof, writer := rosterAckSample(t, index, actor)
	if _, applied, err := writer.TryCommitPageGuarded(ctx, work.Records, time.Now(), time.Second, nil); !applied || err != nil {
		t.Fatalf("guarded Stop: %v", err)
	}
	row := createRosterCacheRow(t, store, actor, "later")
	fresh, _, _ := readRosterCache(t, index, actor)
	current, cache := index.stickyMarkers.Load(), index.cached.Load()
	proof.PublishRosterAcknowledgements(writer)
	if index.stickyMarkers.Load() != current || index.cached.Load() != cache || !slices.Contains(fresh.Indexed, row.Authority.Entity) ||
		index.RosterAckMetrics()["publish_miss"] != 1 {
		t.Fatal("old confirmed publisher overwrote a newer sample")
	}
}

func TestRosterAckCannotReplaceSameRevisionCacheOfAnotherSample(t *testing.T) {
	ctx := context.Background()
	store, index, _, actor := rosterAckFixture(t)
	stoppingRosterRow(t, store, actor)
	work, proof, writer := rosterAckSample(t, index, actor)
	if _, applied, err := writer.TryCommitPageGuarded(ctx, work.Records, time.Now(), time.Second, nil); !applied || err != nil {
		t.Fatalf("guarded Stop: %v", err)
	}
	previous, markers := index.cached.Load(), index.stickyMarkers.Load()
	replacement := *previous
	if !index.cached.CompareAndSwap(previous, &replacement) {
		t.Fatal("could not simulate another sample at the same cache revision")
	}
	proof.PublishRosterAcknowledgements(writer)
	if index.cached.Load() != &replacement || index.stickyMarkers.Load() != markers || index.RosterAckMetrics()["publish_miss"] != 1 {
		t.Fatal("numeric cache revision bypassed sampled generation identity")
	}
}
