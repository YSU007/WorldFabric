package authority

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/internal/authoritykv"
)

func TestEventTimerWorkSchemaFreshAndStaleAdmission(t *testing.T) {
	ctx := context.Background()
	for _, startV2 := range []bool{false, true} {
		name := "fresh"
		if startV2 {
			name = "stale V2 admission"
		}
		t.Run(name, func(t *testing.T) {
			kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
			store, err := New(kv, "event-timer-schema")
			if err != nil {
				t.Fatal(err)
			}
			member := testMember("one", "west", "after-cutover")
			if err := store.AttachWithEventTimerWorkIndex(ctx, member, 0); !errors.Is(err, ErrEventTimerIndexNotReady) {
				t.Fatalf("admission before V3 opened: %v", err)
			}
			openV3 := func() {
				index, err := store.EnsureEventTimerWorkIndex(ctx, 128)
				if err != nil || !index.revisioned || !index.timerRevisioned || index.cacheRows != 128 {
					t.Fatalf("V3 index: %+v, %v", index, err)
				}
			}
			if startV2 {
				if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
					t.Fatal(err)
				}
				// Complete cutover after the old attach read V2 but before
				// applying its membership CAS. It must retry and reject V3.
				kv.before = openV3
				if err := store.Attach(ctx, member); !errors.Is(err, ErrEventTimerIndexRequired) {
					t.Fatalf("old prepared admission survived V3 cutover: %v", err)
				}
			} else {
				openV3()
			}
			members, err := store.Members(ctx)
			if err != nil || len(members) != 0 {
				t.Fatalf("mixed worker got membership: %v, %v", members, err)
			}
			if err := store.AttachLeased(ctx, member, 1); !errors.Is(err, ErrEventTimerIndexRequired) {
				t.Fatalf("old leased admission: %v", err)
			}
			if err := store.AttachWithLegacyScan(ctx, member, 0); !errors.Is(err, ErrEventTimerIndexRequired) {
				t.Fatalf("legacy scan admission: %v", err)
			}
			if _, err := store.EnsureWorkIndex(ctx); !errors.Is(err, ErrEventTimerIndexRequired) {
				t.Fatalf("ordinary startup in V3 namespace: %v", err)
			}
			if _, err := store.EnsureRevisionedWorkIndex(ctx); !errors.Is(err, ErrEventTimerIndexRequired) {
				t.Fatalf("V2 startup in V3 namespace: %v", err)
			}
			if err := store.AttachWithEventTimerWorkIndex(ctx, member, 0); err != nil {
				t.Fatal(err)
			}
			openV3()
		})
	}
}

type timerBackfillKV struct {
	*observedWorkKV
	cursors []string
}

func (kv *timerBackfillKV) ReadPage(ctx context.Context, prefix, after string, limit int) ([]authoritykv.Value, bool, error) {
	kv.cursors = append(kv.cursors, after)
	// Force the normal cursor contract across several pages with few fixtures.
	return authoritykv.ReadPage(ctx, kv.Memory, prefix, after, min(limit, 2))
}

func TestEventTimerWorkSchemaOfflineUpgradeResumes(t *testing.T) {
	ctx := context.Background()
	for _, initial := range []string{"v1", "v2"} {
		t.Run(initial, func(t *testing.T) {
			kv := &timerBackfillKV{observedWorkKV: &observedWorkKV{Memory: authoritykv.NewMemory()}}
			store, err := New(kv, "event-timer-backfill")
			if err != nil {
				t.Fatal(err)
			}
			open := store.EnsureWorkIndex
			if initial == "v2" {
				open = store.EnsureRevisionedWorkIndex
			}
			if _, err := open(ctx); err != nil {
				t.Fatal(err)
			}
			member := testMember("one", "west", "old")
			actor := memberIdentity(member)
			if err := store.Attach(ctx, member); err != nil {
				t.Fatal(err)
			}
			if _, err := store.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, member.Node)); err != nil {
				t.Fatal(err)
			}
			records := []Record{createAt(t, store, actor, 2), createAt(t, store, actor, 3), createAt(t, store, actor, 4)}
			if _, err := store.EnsureEventTimerWorkIndex(ctx, 0); !errors.Is(err, ErrWorkIndexOnline) {
				t.Fatalf("online V3 cutover: %v", err)
			}
			if err := store.Detach(ctx, actor); err != nil {
				t.Fatal(err)
			}
			// The pending byte has committed when the first page loses its
			// write acknowledgement. Both old and new admission must stop.
			kv.before = func() {
				kv.after = func(ok bool, err error) (bool, error) {
					if !ok || err != nil {
						t.Fatalf("first backfill page did not commit: %v %v", ok, err)
					}
					return false, authoritykv.ErrResultUnknown
				}
			}
			if _, err := store.EnsureEventTimerWorkIndex(ctx, 0); !errors.Is(err, authoritykv.ErrResultUnknown) {
				t.Fatalf("lost V3 backfill acknowledgment: %v", err)
			}
			_, phase, err := store.workSchema(ctx)
			if err != nil || phase != workSchemaV3Rebuild {
				t.Fatalf("pending V3 state: %x %v", phase, err)
			}
			member.Incarnation = "new"
			if err := store.AttachWithEventTimerWorkIndex(ctx, member, 0); !errors.Is(err, ErrWorkIndexUpgrade) {
				t.Fatalf("admission during V3 rebuild: %v", err)
			}
			if _, err := open(ctx); !errors.Is(err, ErrWorkIndexUpgrade) {
				t.Fatalf("earlier index attempted to replace pending V3: %v", err)
			}
			index, err := store.EnsureEventTimerWorkIndex(ctx, 0)
			if err != nil || !index.timerRevisioned {
				t.Fatalf("resume V3 cutover: %+v %v", index, err)
			}
			if len(kv.cursors) != 3 || kv.cursors[0] != "" || kv.cursors[1] != "" || kv.cursors[2] == "" {
				t.Fatalf("rebuild failed to resume and page through the inventory: %v", kv.cursors)
			}
			for _, record := range records {
				id := record.Authority.Entity
				marker, found, err := kv.Get(ctx, store.workKey(actor.Node, id))
				if err != nil || !found || marker.Revision <= record.Revision {
					t.Fatalf("entity %d retained a pre-cutover marker: found=%v revision=%d %v", id, found, marker.Revision, err)
				}
			}
			if err := store.AttachWithEventTimerWorkIndex(ctx, member, 0); err != nil {
				t.Fatal(err)
			}
			recovered, err := store.Recover(ctx, memberIdentity(member), records[0].Authority.Entity)
			if err != nil || recovered.Authority.Epoch <= records[0].Authority.Epoch || recovered.Fencing == records[0].Fencing {
				t.Fatalf("V3 recovery did not advance old authority: %+v %v", recovered.Authority, err)
			}
		})
	}
}
