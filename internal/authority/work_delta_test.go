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

type workDeltaResponse struct {
	rows     []authoritykv.Value
	revision int64
	total    int64
	complete bool
}

type workDeltaObservation struct {
	prefix string
	after  int64
	limit  int
	rows   int
}

type workDeltaKV struct {
	*observedWorkKV
	deltas []workDeltaObservation
	adjust func(*workDeltaResponse) error
}

func (kv *workDeltaKV) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int) ([]authoritykv.Value, int64, int64, bool, error) {
	rows, revision, err := kv.Memory.ListRevision(ctx, prefix)
	if err != nil {
		return nil, 0, 0, false, err
	}
	total := int64(len(rows))
	changes := slices.DeleteFunc(rows, func(row authoritykv.Value) bool { return row.Revision <= after })
	result := workDeltaResponse{
		rows: changes[:min(limit, len(changes))], revision: revision, total: total, complete: len(changes) <= limit,
	}
	kv.deltas = append(kv.deltas, workDeltaObservation{prefix: prefix, after: after, limit: limit, rows: len(result.rows)})
	if kv.adjust != nil {
		err = kv.adjust(&result)
	}
	return result.rows, result.revision, result.total, result.complete, err
}

func (kv *workDeltaKV) resetReads() {
	kv.indexReads, kv.rowReads, kv.changedReads = 0, 0, 0
	kv.deltas = nil
}

func assertWorkDeltaReads(t *testing.T, kv *workDeltaKV, full, delta, canonical int) {
	t.Helper()
	if kv.indexReads != full || len(kv.deltas) != delta || kv.rowReads != canonical || kv.changedReads != 0 {
		t.Fatalf("work reads full=%d delta=%+v canonical keys=%d changed keys=%d, want full=%d delta=%d canonical=%d",
			kv.indexReads, kv.deltas, kv.rowReads, kv.changedReads, full, delta, canonical)
	}
}

func assertWorkDeltaRequest(t *testing.T, kv *workDeltaKV, prefix string, after int64, rows int) {
	t.Helper()
	if len(kv.deltas) != 1 || kv.deltas[0].prefix != prefix || kv.deltas[0].after != after ||
		kv.deltas[0].rows != rows || kv.deltas[0].limit <= 0 {
		t.Fatalf("delta calls %+v, want %q after %d with %d changes", kv.deltas, prefix, after, rows)
	}
}

func workDeltaFixture(t *testing.T) (*Store, *WorkIndex, *workDeltaKV, mesh.Identity, mesh.Identity) {
	t.Helper()
	ctx := context.Background()
	kv := &workDeltaKV{observedWorkKV: &observedWorkKV{Memory: authoritykv.NewMemory()}}
	s, err := New(kv, "work-delta-test")
	if err != nil {
		t.Fatal(err)
	}
	index, err := s.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := index.EnablePrefixChanges(); err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "delta-west"), testMember("two", "east", "delta-east")
	for _, member := range []mesh.Member{west, east} {
		if err := s.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, west.Node)); err != nil {
		t.Fatal(err)
	}
	return s, index, kv, memberIdentity(west), memberIdentity(east)
}

func coldDeltaRecord(t *testing.T, s *Store, actor mesh.Identity, x float64, flag byte) Record {
	t.Helper()
	row, err := s.Create(context.Background(), actor, entity.Spec{
		Kind: "cold", Position: foundation.Vec2{X: x},
		Components: map[string]entity.Component{"flag": {Data: []byte{flag}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func commitDeltaCommand(t *testing.T, s *Store, actor mesh.Identity, row Record, command entity.Command) Record {
	t.Helper()
	state, err := entity.Restore(row.State)
	if err != nil {
		t.Fatal(err)
	}
	command.Target = row.Authority.Entity
	if err := state.Apply(command); err != nil {
		t.Fatal(err)
	}
	next, err := s.Commit(context.Background(), actor, row, Update{State: state.Snapshot(), Timers: row.Timers})
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func TestWorkDeltaBootstrapsThenProvesStableMembership(t *testing.T) {
	ctx := context.Background()
	s, index, kv, owner, _ := workDeltaFixture(t)
	kv.resetReads()
	empty := wantWork(t, index, owner.Node)
	assertWorkDeltaReads(t, kv, 1, 0, 0)
	first := coldDeltaRecord(t, s, owner, 2, 7)
	id := first.Authority.Entity
	kv.resetReads()
	initial := wantWork(t, index, owner.Node, id)
	assertWorkDeltaReads(t, kv, 0, 1, 1)
	assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), empty.Revision, 1)
	initial.Indexed[0] = 999
	initial.Records[0].State.Components["flag"].Data[0] = 99

	// A fresh namespace revision with no marker change must be proved by
	// the current delta response, without leaking the previous result's data.
	ok, revision, err := kv.Memory.TransactRevision(ctx, nil, []authoritykv.Write{{Key: "unrelated", Data: []byte{1}}})
	if !ok || err != nil || revision <= initial.Revision {
		t.Fatalf("could not create a newer revision: %t %d %v", ok, revision, err)
	}
	kv.resetReads()
	warm := wantWork(t, index, owner.Node, id)
	assertWorkDeltaReads(t, kv, 0, 1, 0)
	assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), initial.Revision, 0)
	if warm.Revision != revision || warm.Records[0].Revision != first.Revision ||
		warm.Records[0].State.Components["flag"].Data[0] != 7 {
		t.Fatalf("stable proof did not use the current revision and detached cold record: %+v", warm)
	}
	kv.resetReads()
	wantWork(t, index, owner.Node, id)
	assertWorkDeltaReads(t, kv, 0, 1, 0)
	assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), warm.Revision, 0)
	if got := index.MarkerDeltaStats(); got != (WorkMarkerDeltaStats{Attempts: 3, Proved: 3}) {
		t.Fatalf("stable proof statistics: %+v", got)
	}
}

func TestWorkDeltaRefreshesColdStateAndWakesMotion(t *testing.T) {
	ctx := context.Background()
	s, index, kv, owner, _ := workDeltaFixture(t)
	cold := coldDeltaRecord(t, s, owner, 2, 1)
	unchanged := coldDeltaRecord(t, s, owner, 4, 3)
	id, other := cold.Authority.Entity, unchanged.Authority.Entity
	initial := wantWork(t, index, owner.Node, id, other)

	cold = commitDeltaCommand(t, s, owner, cold, entity.Command{
		Kind: entity.SetComponent, Key: "flag", Component: entity.Component{Data: []byte{2}},
	})
	kv.resetReads()
	changed := wantWork(t, index, owner.Node, id, other)
	assertWorkDeltaReads(t, kv, 0, 1, 1)
	assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), initial.Revision, 1)
	if changed.Records[0].Revision != cold.Revision || changed.Records[0].State.Components["flag"].Data[0] != 2 ||
		changed.Records[1].Revision != unchanged.Revision || changed.Revision < cold.Revision {
		t.Fatalf("changed cold sample was not refreshed independently: %+v", changed)
	}

	awake := commitDeltaCommand(t, s, owner, cold, entity.Command{Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1}})
	kv.resetReads()
	active, proof, err := index.ListForTick(ctx, owner, true)
	if err != nil || proof == nil || !slices.Equal(active.Indexed, []foundation.EntityID{id, other}) || len(active.Records) != 2 {
		t.Fatalf("wake did not produce a complete fenced sample: %+v proof=%v err=%v", active, proof, err)
	}
	assertWorkDeltaReads(t, kv, 0, 1, 3)
	assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), changed.Revision, 1)
	if active.Records[0].Revision != awake.Revision || active.Records[1].Revision != unchanged.Revision {
		t.Fatalf("wake did not preserve the hot body and cold sibling: %+v", active)
	}
	top, writer, err := proof.Topology(ctx, true)
	now := time.Now()
	if err != nil || writer == nil || top.Revision > active.Revision || !writer.Accepts(active.Records[0], now, time.Second) {
		t.Fatalf("delta lost motion proof: %+v writer=%v err=%v", top, writer, err)
	}
	moved, err := writer.Commit(ctx, active.Records[:1], now, time.Second)
	if err != nil || len(moved) != 1 || moved[0].State.Position.X != 3 || moved[0].Revision <= awake.Revision {
		t.Fatalf("motion from delta sample: %+v %v", moved, err)
	}
	marker, found, err := kv.Get(ctx, s.workKey(owner.Node, id))
	if err != nil || !found || marker.Revision != awake.Revision {
		t.Fatalf("ordinary hot motion changed its marker: %+v %t %v", marker, found, err)
	}
	kv.resetReads()
	hot := wantWork(t, index, owner.Node, id, other)
	assertWorkDeltaReads(t, kv, 0, 1, 1)
	assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), active.Revision, 0)
	if hot.Records[0].Revision != moved[0].Revision || hot.Records[0].State.Position.X != 3 ||
		hot.Records[1].Revision != unchanged.Revision {
		t.Fatalf("unchanged marker was used as the hot row revision: %+v", hot)
	}
}

func TestWorkDeltaRemovalAndEqualCountReplacementUseCurrentMembership(t *testing.T) {
	for _, replace := range []bool{false, true} {
		name := "deletion"
		if replace {
			name = "equal-count replacement"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s, index, kv, owner, _ := workDeltaFixture(t)
			gone := createAt(t, s, owner, 2)
			kept := createAt(t, s, owner, 3)
			initial := wantWork(t, index, owner.Node, gone.Authority.Entity, kept.Authority.Entity)
			deleted, err := s.Commit(ctx, owner, gone, Update{State: gone.State, Deleted: true})
			if err != nil {
				t.Fatal(err)
			}
			want := []foundation.EntityID{kept.Authority.Entity}
			last := deleted.Revision
			changes := 0
			if replace {
				newRow := createAt(t, s, owner, 4)
				last = newRow.Revision
				want = append(want, newRow.Authority.Entity)
				changes++
			}
			kv.resetReads()
			fallback := wantWork(t, index, owner.Node, want...)
			assertWorkDeltaReads(t, kv, 1, 1, changes)
			assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), initial.Revision, changes)
			if fallback.Revision < last || index.MarkerDeltaStats() != (WorkMarkerDeltaStats{Attempts: 1, Fallback: 1}) {
				t.Fatalf("membership fallback published stale evidence: %+v stats=%+v", fallback, index.MarkerDeltaStats())
			}
			kv.resetReads()
			wantWork(t, index, owner.Node, want...)
			assertWorkDeltaReads(t, kv, 0, 1, 0)
			assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), fallback.Revision, 0)
		})
	}
}

func TestWorkDeltaFallsBackForIncompleteAndKnownLimits(t *testing.T) {
	for _, tc := range []struct {
		name   string
		adjust func(*workDeltaResponse) error
	}{
		{name: "incomplete", adjust: func(result *workDeltaResponse) error {
			result.rows, result.complete = result.rows[:1], false
			return nil
		}},
		{name: "read limit", adjust: func(*workDeltaResponse) error { return authoritykv.ErrReadLimit }},
		{name: "transaction limit", adjust: func(*workDeltaResponse) error { return authoritykv.ErrTransactionLimit }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, index, kv, owner, _ := workDeltaFixture(t)
			previous := createAt(t, s, owner, 2)
			initial := wantWork(t, index, owner.Node, previous.Authority.Entity)
			a := createAt(t, s, owner, 3)
			b := createAt(t, s, owner, 4)
			kv.adjust = tc.adjust
			kv.resetReads()
			fallback := wantWork(t, index, owner.Node, previous.Authority.Entity, a.Authority.Entity, b.Authority.Entity)
			assertWorkDeltaReads(t, kv, 1, 1, 2)
			assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), initial.Revision, 2)
			if fallback.Revision < b.Revision || index.MarkerDeltaStats() != (WorkMarkerDeltaStats{Attempts: 1, Fallback: 1}) {
				t.Fatalf("read limit used partial evidence: %+v stats=%+v", fallback, index.MarkerDeltaStats())
			}
		})
	}
}

func TestWorkDeltaFailureCannotAdvanceMembershipProof(t *testing.T) {
	for _, tc := range []struct {
		name   string
		adjust func(*workDeltaResponse) error
		want   error
		full   int
	}{
		{name: "unavailable", adjust: func(*workDeltaResponse) error { return authoritykv.ErrUnavailable }, want: authoritykv.ErrUnavailable},
		{name: "malformed count", adjust: func(r *workDeltaResponse) error { r.total = 0; return nil }, want: ErrWorkIndexSchema},
		{name: "future row", adjust: func(r *workDeltaResponse) error { r.rows[0].Revision = r.revision + 1; return nil }, want: ErrWorkIndexSchema},
		{name: "duplicate row", adjust: func(r *workDeltaResponse) error { r.rows = append(r.rows, r.rows[0]); return nil }, want: ErrWorkIndexSchema},
		{name: "wrong prefix", adjust: func(r *workDeltaResponse) error { r.rows[0].Key = "foreign/key"; return nil }, want: ErrWorkIndexSchema},
		{name: "wrong marker payload", adjust: func(r *workDeltaResponse) error { r.rows[0].Data = []byte{255}; return nil }, want: ErrWorkIndexSchema},
		{name: "full fallback before observed horizon", adjust: func(r *workDeltaResponse) error {
			r.complete = false
			r.revision++
			return nil
		}, want: ErrWorkIndexSchema, full: 1},
		{name: "canceled after read", want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, index, kv, owner, _ := workDeltaFixture(t)
			previous := createAt(t, s, owner, 2)
			initial := wantWork(t, index, owner.Node, previous.Authority.Entity)
			added := createAt(t, s, owner, 3)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			kv.adjust = tc.adjust
			if tc.want == context.Canceled {
				kv.adjust = func(*workDeltaResponse) error { cancel(); return nil }
			}
			kv.resetReads()
			got, err := index.List(ctx, owner.Node, true)
			if !errors.Is(err, tc.want) || got.Revision != 0 || len(got.Indexed) != 0 || len(got.Records) != 0 ||
				kv.indexReads != tc.full || len(kv.deltas) != 1 {
				t.Fatalf("failed evidence published or silently recovered membership: %+v err=%v reads=%d/%d",
					got, err, kv.indexReads, len(kv.deltas))
			}
			if got := index.MarkerDeltaStats(); tc.want == ErrWorkIndexSchema && got.Proved != 0 {
				t.Fatalf("malformed delta counted as proof: %+v", got)
			}
			kv.adjust = nil
			kv.resetReads()
			wantWork(t, index, owner.Node, previous.Authority.Entity, added.Authority.Entity)
			assertWorkDeltaReads(t, kv, 0, 1, 1)
			assertWorkDeltaRequest(t, kv, s.workPrefix(owner.Node), initial.Revision, 1)
		})
	}
}

func TestWorkDeltaDoesNotReuseAnotherOwnersProof(t *testing.T) {
	s, index, kv, west, east := workDeltaFixture(t)
	westRow := createAt(t, s, west, 2)
	eastRow := createAt(t, s, east, 12)
	wantWork(t, index, west.Node, westRow.Authority.Entity)
	kv.resetReads()
	eastSnapshot := wantWork(t, index, east.Node, eastRow.Authority.Entity)
	assertWorkDeltaReads(t, kv, 1, 0, 1)
	kv.resetReads()
	wantWork(t, index, east.Node, eastRow.Authority.Entity)
	assertWorkDeltaReads(t, kv, 0, 1, 0)
	assertWorkDeltaRequest(t, kv, s.workPrefix(east.Node), eastSnapshot.Revision, 0)
	kv.resetReads()
	wantWork(t, index, west.Node, westRow.Authority.Entity)
	assertWorkDeltaReads(t, kv, 1, 0, 1)
}
