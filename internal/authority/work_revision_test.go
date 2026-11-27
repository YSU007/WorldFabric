package authority

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type revisionedWorkPageKV struct {
	*observedWorkKV
	pageSizes []int
}

func (kv *revisionedWorkPageKV) ListRevisionWithPageSize(ctx context.Context, prefix string, size int) ([]authoritykv.Value, int64, error) {
	kv.pageSizes = append(kv.pageSizes, size)
	return kv.ListRevision(ctx, prefix)
}

func TestRevisionedWorkIndexUsesCompactMarkerPages(t *testing.T) {
	kv := &revisionedWorkPageKV{observedWorkKV: &observedWorkKV{Memory: authoritykv.NewMemory()}}
	s, west, _ := setupTopology(t, kv)
	row := createAt(t, s, west, 2)
	wantWork(t, &WorkIndex{store: s}, west.Node, row.Authority.Entity)
	if len(kv.pageSizes) != 0 {
		t.Fatalf("legacy work used compact page sizes %v", kv.pageSizes)
	}
	wantWork(t, &WorkIndex{store: s, revisioned: true}, west.Node, row.Authority.Entity)
	if len(kv.pageSizes) != 1 || kv.pageSizes[0] != 2048 {
		t.Fatalf("revisioned work requested page sizes %v", kv.pageSizes)
	}
}

func TestRevisionedWorkIndexOfflineUpgradeResumes(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	s, west, east := setupTopology(t, kv)
	legacy := openWorkIndex(t, s)
	record := createAt(t, s, west, 2)
	id := record.Authority.Entity
	wantWork(t, legacy, west.Node, id)
	if _, err := s.EnsureRevisionedWorkIndex(ctx); !errors.Is(err, ErrWorkIndexOnline) {
		t.Fatalf("online cutover: %v", err)
	}
	westMember, err := s.Member(ctx, west.Node)
	if err != nil {
		t.Fatal(err)
	}
	for _, actor := range []mesh.Identity{west, east} {
		if err := s.Detach(ctx, actor); err != nil {
			t.Fatal(err)
		}
	}

	// Lose the backfill write acknowledgment after the pending marker. The
	// pending schema bars admission until a retry verifies the full index.
	kv.before = func() {
		kv.after = func(ok bool, err error) (bool, error) {
			if !ok || err != nil {
				t.Fatalf("backfill did not finish before losing acknowledgment: %v %v", ok, err)
			}
			return false, authoritykv.ErrResultUnknown
		}
	}
	if _, err := s.EnsureRevisionedWorkIndex(ctx); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("lost backfill acknowledgment: %v", err)
	}
	if _, err := s.EnsureWorkIndex(ctx); !errors.Is(err, ErrWorkIndexUpgrade) {
		t.Fatalf("ordinary startup while pending: %v", err)
	}
	westMember.Incarnation = "after-upgrade"
	if err := s.Attach(ctx, westMember); !errors.Is(err, ErrWorkIndexUpgrade) {
		t.Fatalf("membership while pending: %v", err)
	}
	index, err := s.EnsureRevisionedWorkIndex(ctx)
	if err != nil || !index.revisioned {
		t.Fatalf("resume cutover: %+v %v", index, err)
	}
	marker, found, err := kv.Get(ctx, s.workKey(west.Node, id))
	if err != nil || !found || marker.Revision <= record.Revision {
		t.Fatalf("backfill marker does not establish freshness: %+v %v", marker, err)
	}
	if loaded := openWorkIndex(t, s); !loaded.revisioned {
		t.Fatal("completed index schema did not survive reopening")
	}
	if err := s.Attach(ctx, westMember); err != nil {
		t.Fatal(err)
	}
	restored, err := s.Recover(ctx, memberIdentity(westMember), id)
	if err != nil || restored.Authority.Epoch != record.Authority.Epoch+1 {
		t.Fatalf("owner recovery from previous schema: %+v %v", restored, err)
	}
	wantWork(t, index, west.Node, id)
	kv.rowReads, kv.changedReads = 0, 0
	if ready := wantWork(t, index, west.Node, id).Records[0]; ready.Revision != restored.Revision || kv.rowReads != 0 || kv.changedReads != 0 {
		t.Fatalf("reused record did not match restored revision: %+v, reads %d/%d", ready, kv.rowReads, kv.changedReads)
	}
}

func TestRevisionedWorkIndexColdProofAndMotion(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	s, west, east := setupTopology(t, kv)
	westMember, err := s.Member(ctx, west.Node)
	if err != nil {
		t.Fatal(err)
	}
	eastMember, err := s.Member(ctx, east.Node)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []mesh.Member{westMember, eastMember} {
		if err := s.Detach(ctx, memberIdentity(member)); err != nil {
			t.Fatal(err)
		}
	}
	index, err := s.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	westMember.Incarnation, eastMember.Incarnation = "revision-west", "revision-east"
	for _, member := range []mesh.Member{westMember, eastMember} {
		if err := s.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	west, east = memberIdentity(westMember), memberIdentity(eastMember)
	cold, err := s.Create(ctx, west, entity.Spec{
		Kind: "static", Position: foundation.Vec2{X: 2},
		Components: map[string]entity.Component{"flag": {Data: []byte{7}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := cold.Authority.Entity
	kv.beforeExact = func() {
		state := cold.State
		state.Version++
		state.Components["flag"] = entity.Component{Data: []byte{8}}
		cold, err = s.Commit(ctx, west, cold, Update{State: state})
		if err != nil {
			t.Fatal(err)
		}
	}
	late := wantWork(t, index, west.Node, id)
	if _, cached := index.cached.Load().rows[id]; cached || late.Revision >= cold.Revision ||
		late.Records[0].State.Components["flag"].Data[0] != 8 {
		t.Fatalf("newer canonical row was incorrectly tied to an older marker: %+v", late)
	}
	first := wantWork(t, index, west.Node, id)
	first.Records[0].State.Components["flag"].Data[0] = 99
	kv.rowReads, kv.changedReads = 0, 0
	warm := wantWork(t, index, west.Node, id)
	if kv.rowReads != 0 || kv.changedReads != 0 || warm.Records[0].State.Components["flag"].Data[0] != 8 {
		t.Fatalf("cold cache reads or aliased record: %d/%d %+v", kv.rowReads, kv.changedReads, warm)
	}

	// A cached result is coherent with its index snapshot even if another
	// writer moves the entity on immediately after the linearizable read.
	kv.afterIndex = func() {
		cold.State.Version++
		cold.State.Velocity.X = 1
		cold, err = s.Commit(ctx, west, storedRecord(t, s, id), Update{State: cold.State})
		if err != nil {
			t.Fatal(err)
		}
	}
	asOf := wantWork(t, index, west.Node, id)
	if asOf.Revision >= cold.Revision || asOf.Records[0].State.Velocity.X != 0 {
		t.Fatalf("cached results crossed the index horizon: %+v", asOf)
	}
	mover := wantWork(t, index, west.Node, id).Records[0]
	if mover.Revision != cold.Revision || mover.tickBase == nil || mover.State.Velocity.X != 1 {
		t.Fatalf("hot transition failed to refresh body and provenance: %+v", mover)
	}

	edge, err := s.Create(ctx, east, entity.Spec{
		Kind: "edge", Position: foundation.Vec2{X: 19}, Velocity: foundation.Vec2{X: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := wantWork(t, index, east.Node, edge.Authority.Entity)
	writer, err := s.PrepareMotion(ctx, east)
	if err != nil {
		t.Fatal(err)
	}
	stopped, err := writer.Commit(ctx, rows.Records, time.Now(), time.Second)
	if err != nil || stopped[0].State.Velocity != (foundation.Vec2{}) {
		t.Fatalf("edge stop: %+v %v", stopped, err)
	}
	wantWork(t, index, east.Node, edge.Authority.Entity)
	kv.rowReads, kv.changedReads = 0, 0
	wantWork(t, index, east.Node, edge.Authority.Entity)
	if kv.rowReads != 0 || kv.changedReads != 0 {
		t.Fatalf("edge stop did not stamp cacheable record: %d/%d", kv.rowReads, kv.changedReads)
	}
}

func TestLegacyAdmissionComparesWorkSchemaAtCommit(t *testing.T) {
	ctx := context.Background()
	kv := &observedWorkKV{Memory: authoritykv.NewMemory()}
	s, west, east := setupTopology(t, kv)
	member, err := s.Member(ctx, west.Node)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Detach(ctx, west); err != nil {
		t.Fatal(err)
	}
	if err := s.Detach(ctx, east); err != nil {
		t.Fatal(err)
	}
	kv.before = func() {
		if _, err := s.EnsureRevisionedWorkIndex(ctx); err != nil {
			t.Fatal(err)
		}
	}
	member.Incarnation = "stale-schema"
	if err := s.AttachWithLegacyScan(ctx, member, 0); !errors.Is(err, ErrWorkIndexRequired) {
		t.Fatalf("legacy member slipped past schema CAS: %v", err)
	}
	if _, err := s.Member(ctx, member.Node); !errors.Is(err, ErrNoMember) {
		t.Fatalf("legacy member registered: %v", err)
	}
}
