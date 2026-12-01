package authority

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func createCompactGuardStopRow(t *testing.T, store *Store, actor mesh.Identity) Record {
	t.Helper()
	row, err := store.Create(context.Background(), actor, entity.Spec{
		Kind:       "mover",
		Position:   foundation.Vec2{X: stickyBoundaryShape().Bounds.Min.X + .5},
		Velocity:   foundation.Vec2{X: -1},
		Components: map[string]entity.Component{"health": {Public: true, Data: []byte("1")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func TestCompactGuardStopReuseChecksPredecessorAndMarker(t *testing.T) {
	for _, change := range []string{"none", "guard", "marker", "cluster", "timer", "unknown", "cold_budget"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			store, index, backend, actor := rosterAckFixture(t)
			if change == "cold_budget" {
				index.cacheRows = 1
				index.EnableShardedColdRoster()
				createRosterCacheRow(t, store, actor, "fills-stationary-cache")
			}
			row := createCompactGuardStopRow(t, store, actor)
			id := row.Authority.Entity
			sibling := createMover(t, store, actor, 2)
			now := time.Now().UTC()
			if change == "timer" {
				timer := Timer{ID: "pending", At: now.Add(time.Hour),
					Command: entity.Command{Target: id, Kind: entity.SetVelocity}}
				if _, err := store.Commit(ctx, actor, row, Update{State: row.State, Timers: []Timer{timer}}); err != nil {
					t.Fatal(err)
				}
			}
			work, proof, writer := rosterAckSample(t, index, actor)
			if change == "unknown" {
				backend.afterCommit = authoritykv.ErrResultUnknown
			}
			// The optional budget fixture has one existing stationary row first.
			updated, applied, err := writer.TryCommitPageGuarded(ctx, work.Records[len(work.Records)-2:], now, time.Second, nil)
			if change == "unknown" {
				if applied || !errors.Is(err, authoritykv.ErrResultUnknown) {
					t.Fatalf("lost Stop ACK: applied=%t err=%v", applied, err)
				}
			} else if err != nil || !applied || len(updated) != 2 {
				t.Fatalf("guarded Stop: updated=%d applied=%t err=%v", len(updated), applied, err)
			}
			proof.PublishRosterAcknowledgements(writer)
			cache := index.cached.Load()
			witness, hasWitness := cache.compactGuardBases.rows[id]
			wantWitness := change != "timer" && change != "unknown"
			if (hasWitness && witness.stopped) != wantWitness {
				t.Fatalf("unexpected stopped witness before sample: %+v", witness)
			}
			switch change {
			case "guard":
				// A changed guard alone must reject the entire old cohort.
				key := store.motionPages.baseGuardKey(actor.Node, id)
				if ok, err := backend.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: []byte{1}}}); err != nil || !ok {
					t.Fatalf("replace guard: applied=%t err=%v", ok, err)
				}
			case "marker":
				// Exercise the independent marker comparison with the guard intact.
				writes := []authoritykv.Write{
					{Key: store.workKey(actor.Node, id), Data: workIndexV1},
					{Key: store.workRosterStampKey(actor.Node), Data: workRosterStampV1},
				}
				if ok, err := backend.Memory.Transact(ctx, nil, writes); err != nil || !ok {
					t.Fatalf("refresh marker: applied=%t err=%v", ok, err)
				}
			case "cluster":
				backend.exactOverride = &authoritykv.IdentifiedSnapshot{Revision: cache.revision, ClusterID: testStickyCluster + 1}
				rows, _, stats, err := index.ListForCompactMotionGuardReuseWithRebase(ctx, actor)
				if !errors.Is(err, authoritykv.ErrClusterChanged) || len(rows.Records) != 0 ||
					stats.CompactGuardReuseStoppedRows != 0 || index.cached.Load() != cache {
					t.Fatalf("foreign cluster admitted a stopped witness: %+v err=%v", stats, err)
				}
				return
			}
			if len(updated) != 0 {
				updated[0].State.Components["health"].Data[0] = '2'
			}
			fresh, _, stats := readRosterCache(t, index, actor)
			actual := fresh.Records[len(fresh.Records)-2]
			if actual.State.Velocity != (foundation.Vec2{}) || actual.tickBase != nil ||
				actual.Authority != row.Authority || actual.Fencing != row.Fencing ||
				string(actual.State.Components["health"].Data) != "1" ||
				fresh.Records[len(fresh.Records)-1].State.Position.X != sibling.State.Position.X+1 {
				t.Fatalf("sampled stop or common-page motion differs from durable results: %+v", actual)
			}
			if change == "none" || change == "cold_budget" {
				if stats.CompactGuardReuseStoppedRows != 1 || stats.CanonicalRequests != 0 {
					t.Fatalf("confirmed stop triggered a canonical read: %+v", stats)
				}
				if _, carried := index.cached.Load().compactGuardBases.rows[id]; carried {
					t.Fatal("one-sample stopped witness remained in the hot cache")
				}
				actual.State.Components["health"].Data[0] = '3'
				if string(witness.record.State.Components["health"].Data) != "1" {
					t.Fatal("sample consumer mutated the stopped witness")
				}
				_, coldCached := index.cached.Load().row(id)
				if coldCached != (change == "none") {
					t.Fatal("stationary admission bypassed the cache budget")
				}
				again, _, next := readRosterCache(t, index, actor)
				if next.CompactGuardReuseStoppedRows != 0 || (next.CanonicalRequests == 0) != coldCached ||
					string(again.Records[len(again.Records)-2].State.Components["health"].Data) != "1" {
					t.Fatalf("later sample retained an uncapped or aliased witness: %+v", next)
				}
			} else if stats.CompactGuardReuseStoppedRows != 0 || stats.CanonicalRequests == 0 {
				t.Fatalf("accepted a Stop without current marker and guard evidence: %+v", stats)
			}
			if (len(actual.Timers) != 0) != (change == "timer") {
				t.Fatal("a timer was hidden by the Stop witness")
			}
		})
	}
}

func TestCompactGuardStopWitnessKeepsExistingHotBudgets(t *testing.T) {
	store, _, _, actor := rosterAckFixture(t)
	base := createCompactGuardStopRow(t, store, actor)
	base.State.Velocity = foundation.Vec2{}
	entry := compactGuardBase{record: base, size: 300, guard: base.Revision, stopped: true, rebased: true}
	bases := compactGuardBases{actor: actor, bytes: maxCompactBaseBytes - entry.size + 1}
	bases.rememberEntry(entry)
	if len(bases.rows) != 0 || bases.bytes != maxCompactBaseBytes-entry.size+1 {
		t.Fatal("byte cap admitted a stopped witness")
	}
	bases = compactGuardBases{actor: actor, rows: make(map[foundation.EntityID]compactGuardBase)}
	for id := base.Authority.Entity + 1; len(bases.rows) < maxCompactGuardBases; id++ {
		bases.rows[id] = compactGuardBase{}
	}
	bases.rememberEntry(entry)
	if row, found := bases.rows[base.Authority.Entity]; found {
		t.Fatalf("row cap admitted a stopped witness: %+v", row)
	}
	bases = compactGuardBases{actor: actor}
	terminalMigration := entry
	terminalMigration.record.Migration = &Migration{Stage: Committed}
	bases.rememberEntry(terminalMigration)
	unproved := entry
	unproved.rebased = false
	bases.rememberEntry(unproved)
	genericStatic := entry
	genericStatic.stopped = false
	bases.rememberEntry(genericStatic)
	if len(bases.rows) != 0 {
		t.Fatal("ordinary, migrated, or unproved stationary rows entered the hot witness cache")
	}
}

func TestNativeCompactGuardStopWitnessThreeVoters(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three native etcd voting members")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	endpoints := startNativeColdGuardVoters(t, ctx)
	trace := &nativeColdGuardTrace{RoundTripper: http.DefaultTransport}
	kv, err := authoritykv.NewEtcd(endpoints, &http.Client{Transport: trace})
	if err != nil {
		t.Fatal(err)
	}
	tag, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, kv, "stopped-rebase-"+tag, stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	index.EnableRosterWriteAcknowledgements()
	member := testMember("one", "west", "native-stopped-rebase")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	for _, unknown := range []bool{false, true} {
		stopped := createCompactGuardStopRow(t, store, actor)
		sibling := createMover(t, store, actor, 2)
		id := stopped.Authority.Entity
		work, proof, writer := rosterAckSample(t, index, actor)
		before := index.cached.Load()
		physical := store.motionPages.physicalRecordKey(store.recordKey(id))
		trace.bases = [][]byte{nativeColdGuardKey(physical),
			nativeColdGuardKey(store.motionPages.physicalRecordKey(store.recordKey(sibling.Authority.Entity)))}
		trace.monitor(physical, unknown)
		committed, applied, err := writer.TryCommitPageGuarded(ctx, work.Records[len(work.Records)-2:], time.Now(), time.Second, nil)
		if trace.attempts != 1 {
			t.Fatalf("Stop attempted %d writes", trace.attempts)
		}
		var revision int64
		if unknown {
			if applied || len(committed) != 0 || !errors.Is(err, authoritykv.ErrResultUnknown) || trace.revision <= before.revision {
				t.Fatalf("lost ACK was applied or retried: applied=%t revision=%d err=%v", applied, trace.revision, err)
			}
			revision = trace.revision
		} else {
			if !applied || len(committed) != 2 || err != nil {
				t.Fatalf("confirmed Stop: rows=%d applied=%t err=%v", len(committed), applied, err)
			}
			revision = committed[0].Revision
		}
		proof.PublishRosterAcknowledgements(writer)
		if unknown && index.cached.Load() != before {
			t.Fatal("an unknown Stop published a witness")
		}
		keys := []string{physical, store.motionPages.pageKey(actor.Node, id), store.motionPages.baseGuardKey(actor.Node, id),
			store.workKey(actor.Node, id), store.workRosterStampKey(actor.Node)}
		for _, endpoint := range endpoints {
			voter, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			durable, err := voter.GetManyWithIdentity(ctx, keys)
			if err != nil || len(durable.Values) != len(keys) {
				t.Fatalf("read Stop and page from %s: rows=%d err=%v", endpoint, len(durable.Values), err)
			}
			for _, value := range durable.Values {
				if value.Revision != revision {
					t.Fatalf("Stop key %q committed at %d, want %d", value.Key, value.Revision, revision)
				}
			}
		}
		trace.baseReads = 0
		fresh, _, stats := readRosterCache(t, index, actor)
		observation := fresh.Records[len(fresh.Records)-2]
		if observation.Revision != revision || observation.State.Version != stopped.State.Version+1 ||
			observation.State.Velocity != (foundation.Vec2{}) {
			t.Fatalf("stop was lost or repeated at revision %d: %+v", revision, observation)
		}
		if unknown {
			if stats.CompactGuardReuseStoppedRows != 0 || stats.CanonicalRequests == 0 || trace.baseReads == 0 {
				t.Fatalf("unknown Stop skipped canonical recovery: %+v wire=%d", stats, trace.baseReads)
			}
		} else if stats.CompactGuardReuseStoppedRows != 1 || stats.CanonicalRequests != 0 || trace.baseReads != 0 {
			t.Fatalf("confirmation did not eliminate same-page base reads: %+v wire=%d", stats, trace.baseReads)
		}
		t.Logf("unknown=%t revision=%d preserved at three voters, stopped proofs=%d, canonical reads=%d, wire base requests=%d",
			unknown, revision, stats.CompactGuardReuseStoppedRows, stats.CanonicalRequests, trace.baseReads)
	}
}
