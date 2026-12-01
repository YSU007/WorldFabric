package authority

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestConfirmedMotionPageCacheKeepsNewestAndBoundsRetention(t *testing.T) {
	index := &WorkIndex{}
	writer := func(sample int64) *MotionWriter {
		return &MotionWriter{confirmedPages: &confirmedWorkPageWriter{index: index, sample: sample}}
	}
	older, newer := writer(1), writer(2)
	page := motionPageValue{page: compactMotionPage{rows: make([]compactMotionEntry, 1, maxConfirmedPageRows)}}
	newer.confirmedPages.remember("page-a", page, 3, 1)
	newer.confirmedPages.remember("page-b", motionPageValue{page: compactMotionPage{rows: make([]compactMotionEntry, 1)}}, 3, 1)
	older.confirmedPages.remember("page-c", page, 2, 1)
	newer.PublishConfirmedMotionPages()
	older.PublishConfirmedMotionPages()
	cache := index.confirmedPages.Load()
	if cache.revision != 3 || len(cache.pages) != 1 || cache.rows != maxConfirmedPageRows || cache.pages["page-a"].value.check.Revision != 3 ||
		newer.confirmedPages.staged.pages != nil {
		t.Fatal("published pages exceeded bounds, remained writable or regressed")
	}
}

type confirmedPageReadFixture struct {
	authoritykv.IdentifiedStore
	snapshot authoritykv.RevisionExactSnapshot
	err      error
	full     authoritykv.IdentifiedSnapshot
	hints    []authoritykv.ExactRevisionHint
	exact    int
}

func (f *confirmedPageReadFixture) GetManyWithRevisionHints(_ context.Context, hints []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error) {
	f.hints = hints
	return f.snapshot, f.err
}

func (f *confirmedPageReadFixture) GetManyWithIdentity(_ context.Context, _ []string) (authoritykv.IdentifiedSnapshot, error) {
	f.exact++
	return f.full, nil
}

func TestConfirmedMotionPageRejectsForeignAndOlderProofs(t *testing.T) {
	actor := mesh.Identity{Node: "one", Incarnation: "current"}
	base := &eventWorkMarkers{node: actor.Node, clusterID: 17, revision: 30}
	keys := []string{"member", "topology", "placement", "stamp", "page", "guard"}
	for _, tc := range []struct {
		name              string
		cluster           uint64
		revision          int64
		readErr, expected error
		full              int
	}{
		{name: "foreign cluster", cluster: 18, revision: 42, expected: authoritykv.ErrClusterChanged},
		{name: "below acknowledged revision", cluster: 17, revision: 40, expected: ErrWorkIndexSchema},
		{name: "compacted response", readErr: authoritykv.ErrSnapshotCompacted, full: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			index := &WorkIndex{}
			if err := index.stickyLineage.check(base.clusterID); err != nil {
				t.Fatal(err)
			}
			index.confirmedPages.Store(&confirmedWorkPages{actor: actor, cluster: base.clusterID, revision: 41,
				until: time.Now().Add(time.Minute), pages: map[string]confirmedWorkPage{"page": {
					value: motionPageValue{check: authoritykv.Check{Key: "page", Revision: 41}},
				}},
			})
			backend := &confirmedPageReadFixture{
				snapshot: authoritykv.RevisionExactSnapshot{ClusterID: tc.cluster, Revision: tc.revision,
					Unchanged: []authoritykv.Check{{Key: "page", Revision: 41}}, UsedHints: true},
				err: tc.readErr, full: authoritykv.IdentifiedSnapshot{ClusterID: base.clusterID, Revision: 42},
			}
			full, pages, err := index.readRosterMotionPages(context.Background(), backend, actor, base, keys)
			if !errors.Is(err, tc.expected) || len(pages) != 0 || tc.full != backend.exact || (tc.full != 0 && full.Revision != 42) {
				t.Fatalf("unexpected proof or fallback: %+v %+v %v", full, pages, err)
			}
			for i, hint := range backend.hints {
				var revision int64
				if keys[i] == "page" {
					revision = 41
				}
				if hint.Key != keys[i] || hint.Revision != revision {
					t.Fatalf("changed full read of key %q with hint %+v", keys[i], hint)
				}
			}
		})
	}
}

func TestNativeConfirmedMotionPageReuse(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three native etcd voters")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	endpoints := startNativeColdGuardVoters(t, ctx)
	for _, version := range []uint32{2, 3} {
		name, open := "V2", OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp
		if version == 3 {
			name, open = "V3", OpenStickyMotionPageGuardTopologyWideWithLosslessPages
		}
		t.Run(name, func(t *testing.T) {
			trace := &nativeColdGuardTrace{RoundTripper: http.DefaultTransport}
			kv, err := authoritykv.NewEtcd(endpoints, &http.Client{Transport: trace})
			if err != nil {
				t.Fatal(err)
			}
			store, err := open(ctx, kv, "confirmed-page-"+name, stickyBoundaryShape(), nil)
			if err != nil {
				t.Fatal(err)
			}
			index, err := store.EnsureRevisionedWorkIndex(ctx)
			if err != nil {
				t.Fatal(err)
			}
			west, east := testMember("one", "west", "ack-page-west"), testMember("two", "east", "ack-page-east")
			for _, member := range []mesh.Member{west, east} {
				if err := store.Attach(ctx, member); err != nil {
					t.Fatal(err)
				}
			}
			actor := memberIdentity(west)
			first := createMover(t, store, actor, 2)
			for range 7 {
				createMover(t, store, actor, 2)
			}
			if index.confirmMotionPages {
				t.Fatal("confirmed pages must be disabled by default")
			}
			index.EnableConfirmedMotionPageReuse()
			pageKey := store.motionPages.pageKey(actor.Node, first.Authority.Entity)
			readWriter := func() (WorkSnapshot, *MotionWriter, WorkTickSampleStats) {
				rows, topology, stats := readRosterCache(t, index, actor)
				_, writer, err := topology.Topology(ctx, true)
				if err != nil || writer == nil {
					t.Fatalf("prepare motion writer: %v", err)
				}
				return rows, writer, stats
			}
			move := func(rows WorkSnapshot, writer *MotionWriter) Record {
				t.Helper()
				out, committed, err := writer.TryCommitPageGuarded(ctx, rows.Records, time.Now(), 50*time.Millisecond, nil)
				if err != nil || !committed || len(out) != len(rows.Records) {
					t.Fatalf("guarded motion: %t %v", committed, err)
				}
				return out[0]
			}
			rows, writer, _ := readWriter()
			confirmed := move(rows, writer)
			if index.confirmedPages.Load() != nil {
				t.Fatal("unpublished writer leaked its overlay")
			}
			writer.PublishConfirmedMotionPages()
			cache := index.confirmedPages.Load()
			if cache == nil || cache.revision != confirmed.Revision {
				t.Fatal("confirmed guarded pages were not published")
			}
			physical, found, err := kv.Get(ctx, pageKey)
			if err != nil || !found || len(physical.Data) < 4 || binary.BigEndian.Uint32(physical.Data) != version {
				t.Fatalf("unexpected physical format or missing page: %t %v", found, err)
			}
			trace.monitor(pageKey, false)
			sampled, externalWriter, stats := readWriter()
			if trace.readRequests != 1 || stats.ConfirmedMotionPages != 1 || stats.ConfirmedMotionBytes != len(physical.Data) ||
				stats.CanonicalRequests != 0 || sampled.Records[0].State.Position != confirmed.State.Position ||
				sampled.Records[0].Revision != confirmed.Revision || sampled.Revision < confirmed.Revision {
				t.Fatalf("next Tick must prove this page in its own linearizable sample: requests %d stats %+v", trace.readRequests, stats)
			}
			sampled.Records[0].State.Components["public"].Data[0] = 'X'
			external := move(sampled, externalWriter) // A physical page update outside the published hint.
			if _, committed, err := writer.TryCommitPageGuarded(ctx, rows.Records, time.Now(), 50*time.Millisecond, nil); committed || err != nil {
				t.Fatalf("stale page CAS committed or failed unexpectedly: %t %v", committed, err)
			}
			next, lostWriter, stats := readWriter()
			if stats.ConfirmedMotionPages != 0 || next.Records[0].Revision != external.Revision ||
				next.Records[0].State.Position != external.State.Position || string(next.Records[0].State.Components["public"].Data) != "position tag" {
				t.Fatalf("did not reread newer page or snapshot mutated canonical components: %+v", stats)
			}
			trace.monitor(pageKey, true)
			if _, applied, err := lostWriter.TryCommitPageGuarded(ctx, next.Records, time.Now(), 50*time.Millisecond, nil); applied ||
				!errors.Is(err, authoritykv.ErrResultUnknown) || trace.attempts != 1 || trace.revision <= external.Revision {
				t.Fatalf("lost commit ACK should be unknown with one send: applied=%t attempts=%d err=%v", applied, trace.attempts, err)
			}
			lostWriter.PublishConfirmedMotionPages()
			if index.confirmedPages.Load() != cache {
				t.Fatal("unknown commit incorrectly published a page")
			}
			lostRevision := trace.revision
			trace.monitor(pageKey, false)
			current, nextWriter, stats := readWriter()
			if stats.ConfirmedMotionPages != 0 || current.Records[0].Revision != lostRevision ||
				current.Records[0].State.Version != external.State.Version+1 ||
				cache.pages[pageKey].value.check.Revision != confirmed.Revision {
				t.Fatalf("fresh read lost the committed step or changed old pages: %+v", stats)
			}
			moved := move(current, nextWriter)
			nextWriter.PublishConfirmedMotionPages()
			latest := index.confirmedPages.Load()
			expired := *latest
			expired.until = time.Time{}
			index.confirmedPages.Store(&expired)
			trace.monitor(pageKey, false)
			if sampled, _, stats := readWriter(); trace.readRequests != 1 || stats.ConfirmedMotionPages != 0 || sampled.Records[0].Revision != moved.Revision {
				t.Fatalf("expired proof did not go straight to a complete read: %+v", stats)
			}
			index.confirmedPages.Store(latest)
			member, exists, err := kv.Get(ctx, store.memberKey(actor.Node))
			if err != nil || !exists {
				t.Fatalf("read member: %t %v", exists, err)
			}
			applied, err := kv.Transact(ctx, []authoritykv.Check{{Key: member.Key, Revision: member.Revision}},
				[]authoritykv.Write{{Key: member.Key, Data: member.Data}})
			if err != nil || !applied {
				t.Fatalf("refresh member fence: %t %v", applied, err)
			}
			trace.monitor(pageKey, false)
			beforeFreeze, freezeWriter, stats := readWriter()
			if trace.readRequests != 2 || stats.ConfirmedMotionPages != 0 || beforeFreeze.Records[0].Revision != moved.Revision {
				t.Fatalf("member revision changed without a complete read: requests %d stats %+v", trace.readRequests, stats)
			}
			migration := Migration{ID: OffloadMigrationID("ack-page-migrate"), Target: memberIdentity(east), TargetCell: "east",
				GeometryVersion: 1, Destination: moved.State}
			if _, err := store.Begin(ctx, actor, moved, migration); err != nil {
				t.Fatal(err)
			}
			frozen := advance(t, store, actor, first.Authority.Entity, migration.ID, Frozen)
			during, _, stats := readWriter()
			if stats.ConfirmedMotionPages != 0 || during.Records[0].Revision != frozen.Revision || during.Records[0].Migration.Stage != Frozen {
				t.Fatalf("the pre-transfer cache hid a frozen record: %+v", stats)
			}
			if _, committed, err := freezeWriter.TryCommitPageGuarded(ctx, beforeFreeze.Records, time.Now(), 50*time.Millisecond, nil); committed || err != nil {
				t.Fatalf("old guarded write during freeze: %t %v", committed, err)
			}
		})
	}
}
