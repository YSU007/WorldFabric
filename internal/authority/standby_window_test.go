package authority

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type standbyWindowTestKV struct {
	*authoritykv.Memory
	leasedKey     string
	limitedPrefix string
	pageLimit     int
	write         func(context.Context, []authoritykv.Check, []authoritykv.Write) (bool, int64, error)
}

func (k *standbyWindowTestKV) ReadPage(ctx context.Context, prefix, after string, limit int) ([]authoritykv.Value, bool, error) {
	if prefix == k.limitedPrefix {
		limit = min(limit, k.pageLimit)
	}
	return authoritykv.ReadPage(ctx, k.Memory, prefix, after, limit)
}

func (k *standbyWindowTestKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	value, found, err := k.Memory.Get(ctx, key)
	if found && key == k.leasedKey {
		value.LeaseID = 1
	}
	return value, found, err
}

func (k *standbyWindowTestKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	values, err := k.Memory.GetMany(ctx, keys)
	for i := range values {
		if values[i].Key == k.leasedKey {
			values[i].LeaseID = 1
		}
	}
	return values, err
}

func (k *standbyWindowTestKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	applied, _, err := k.TransactRevision(ctx, checks, writes)
	return applied, err
}

func (k *standbyWindowTestKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	if k.write != nil {
		return k.write(ctx, checks, writes)
	}
	return k.Memory.TransactRevision(ctx, checks, writes)
}

func TestStandbyWindowResumesAfterPartialCommit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		want       error
		lost       bool
		faultIndex int
		pageLimit  int
	}{
		{name: "comparison rejected", want: ErrConflict, faultIndex: standbyWindowBatchSize},
		{name: "commit acknowledgement lost", want: authoritykv.ErrResultUnknown, lost: true, faultIndex: standbyWindowBatchSize},
		{name: "later window acknowledgement lost", want: authoritykv.ErrResultUnknown, lost: true,
			faultIndex: standbyWindowPages * standbyWindowBatchSize},
		{name: "short page retains source scope", want: ErrConflict, faultIndex: standbyWindowBatchSize,
			pageLimit: 2 * standbyWindowBatchSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testStandbyWindowResume(t, tc.want, tc.lost, tc.faultIndex, tc.pageLimit)
		})
	}
}

func testStandbyWindowResume(t *testing.T, want error, lost bool, faultIndex, pageLimit int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	raw := &standbyWindowTestKV{Memory: authoritykv.NewMemory()}
	source := testMember("one", "west", "primary")
	spare := testMember("spare", "west", "replacement")
	actor, candidate := memberIdentity(source), memberIdentity(spare)
	s, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, raw, "standby-window",
		stickyBoundaryShape(), []mesh.Standby{{Node: spare.Node, Cell: spare.Cell}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.EnsureRevisionedWorkIndex(ctx); err != nil {
		t.Fatal(err)
	}
	for _, member := range []mesh.Member{source, spare} {
		if err := s.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	raw.leasedKey = s.memberKey(spare.Node)
	if pageLimit > 0 {
		raw.limitedPrefix = s.workPrefix(source.Node)
		raw.pageLimit = pageLimit
	}
	rows := make([]Record, standbyWindowPages*standbyWindowBatchSize+2)
	for i := range rows {
		rows[i] = createAt(t, s, actor, 8)
	}
	// Batches follow the lexicographic work-marker keys.
	slices.SortFunc(rows, func(a, b Record) int {
		return cmp.Compare(idPart(a.Authority.Entity), idPart(b.Authority.Entity))
	})
	if err := s.Detach(ctx, actor); err != nil {
		t.Fatal(err)
	}
	if ok, err := raw.Memory.Transact(ctx, nil, []authoritykv.Write{{
		Key: s.leasedMemberKey(actor.Node), Data: []byte(actor.Incarnation),
	}}); err != nil || !ok {
		t.Fatalf("record source lease history: %t %v", ok, err)
	}
	plan := mesh.TopologyPlan{ID: "window-resume", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	canonical := mesh.Topology{Assignments: plan.Assignments}
	canonicalTopology(&canonical)
	plan.Assignments = canonical.Assignments
	if err := s.prepareStandbyRecovery(ctx, plan, source.Node, candidate, nil); err != nil {
		t.Fatal(err)
	}
	progress, revision, err := s.readStandbyRecovery(ctx, s.kv.Get)
	if err != nil || progress.Scan != standbyScanTarget {
		t.Fatalf("start target scan: %+v %d %v", progress, revision, err)
	}
	live, member, checks, err := s.standbyStepState(ctx, s.kv.Get, progress, revision, candidate)
	if err != nil {
		t.Fatal(err)
	}
	var timing standbyTiming
	if _, err := s.scanStandbyPage(ctx, live, member, &progress, checks, &timing); err != nil {
		t.Fatal(err)
	}
	progress, revision, err = s.readStandbyRecovery(ctx, s.kv.Get)
	if err != nil || progress.Scan != standbyScanSource || progress.After != "" || progress.Scanned {
		t.Fatalf("start source scan: %+v %d %v", progress, revision, err)
	}
	live, member, checks, err = s.standbyStepState(ctx, s.kv.Get, progress, revision, candidate)
	if err != nil {
		t.Fatal(err)
	}

	first := s.motionPages.physicalRecordKey(s.recordKey(rows[0].Authority.Entity))
	faultRow := rows[faultIndex]
	fault := s.motionPages.physicalRecordKey(s.recordKey(faultRow.Authority.Entity))
	firstCommitted := make(chan struct{}, 1)
	raw.write = func(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
		contains := func(key string) bool {
			return slices.ContainsFunc(writes, func(write authoritykv.Write) bool { return write.Key == key && !write.Delete })
		}
		fail := contains(fault)
		if fail {
			select {
			case <-firstCommitted:
			case <-ctx.Done():
				return false, 0, ctx.Err()
			}
			if !lost {
				return false, 0, nil
			}
		}
		applied, revision, err := raw.Memory.TransactRevision(ctx, checks, writes)
		if applied && err == nil && contains(first) {
			firstCommitted <- struct{}{}
		}
		if fail && applied && err == nil {
			return false, 0, authoritykv.ErrResultUnknown
		}
		return applied, revision, err
	}
	markerReads := timing.markerReads
	newRevision, err := s.scanStandbyWindow(ctx, live, member, &progress, checks, &timing)
	if timing.markerReads != markerReads+1 {
		t.Fatalf("faulted checkpoint read %d marker pages, want 1", timing.markerReads-markerReads)
	}
	raw.write = nil
	if !errors.Is(err, want) || newRevision != 0 {
		t.Fatalf("faulted window: revision=%d err=%v, want %v", newRevision, err, want)
	}
	if progress.After != "" || progress.Scanned {
		t.Fatalf("faulted window advanced caller progress: %+v", progress)
	}
	progress, gotRevision, err := s.readStandbyRecovery(ctx, s.kv.Get)
	if err != nil || gotRevision != revision || progress.Scan != standbyScanSource || progress.After != "" || progress.Scanned {
		t.Fatalf("faulted window advanced durable progress: %+v %d %v", progress, gotRevision, err)
	}
	assertTopologyVersion(t, s, plan.ExpectedVersion)
	if _, present, err := raw.Get(ctx, s.topologyReceiptKey(plan.ID)); present || err != nil {
		t.Fatalf("partially staged window published a receipt: %t %v", present, err)
	}

	staged := make(map[foundation.EntityID]Record)
	for _, prior := range rows {
		id := prior.Authority.Entity
		current := storedRecord(t, s, id)
		switch current.Authority.Node {
		case source.Node:
			if current.Authority.Epoch != prior.Authority.Epoch {
				t.Fatalf("unstaged entity %d changed epoch", id)
			}
		case spare.Node:
			staged[id] = current
			if current.Authority.Epoch != prior.Authority.Epoch+1 {
				t.Fatalf("staged entity %d has epoch %d", id, current.Authority.Epoch)
			}
			if _, present, err := raw.Get(ctx, s.workKey(source.Node, id)); present || err != nil {
				t.Fatalf("staged entity %d retained source marker: %t %v", id, present, err)
			}
			if _, err := s.GetActive(ctx, id); !errors.Is(err, ErrFenced) {
				t.Fatalf("staged entity %d writable before publication: %v", id, err)
			}
		default:
			t.Fatalf("unexpected authority: %+v", current.Authority)
		}
	}
	if _, ok := staged[rows[0].Authority.Entity]; !ok {
		t.Fatal("the unaffected batch did not commit")
	}
	if _, ok := staged[faultRow.Authority.Entity]; ok != lost {
		t.Fatalf("faulted batch committed=%t, want %t", ok, lost)
	}

	var continued bool
	for !progress.Scanned {
		live, member, checks, err = s.standbyStepState(ctx, s.kv.Get, progress, gotRevision, candidate)
		if err != nil {
			t.Fatal(err)
		}
		gotRevision, err = s.scanStandbyWindow(ctx, live, member, &progress, checks, &timing)
		if err != nil || gotRevision <= revision {
			t.Fatalf("resume failed window: revision=%d error=%v", gotRevision, err)
		}
		if pageLimit > 0 && !continued {
			// Exactly the first batch committed before the injected conflict.
			last := rows[standbyWindowBatchSize+pageLimit-1].Authority.Entity
			expected := s.workKey(source.Node, last)
			durable, durableRevision, err := s.readStandbyRecovery(ctx, s.kv.Get)
			if err != nil || durableRevision != gotRevision || durable.Scan != standbyScanSource || durable.Scanned || durable.After != expected {
				t.Fatalf("short page cursor: %+v revision=%d err=%v, want last marker %s", durable, durableRevision, err, expected)
			}
			continued = true
		}
	}
	published, err := s.ApplyFailover(ctx, plan, source.Node, candidate)
	if err != nil || published.Version != plan.ExpectedVersion+1 || published.ChangeID != plan.ID {
		t.Fatalf("publish resumed failover: %+v %v", published, err)
	}
	for _, prior := range rows {
		id := prior.Authority.Entity
		current, err := s.GetActive(ctx, id)
		if err != nil || current.Authority.Node != spare.Node || current.Authority.Epoch != prior.Authority.Epoch+1 {
			t.Fatalf("recover entity %d exactly once: %+v %v", id, current.Authority, err)
		}
		if earlier, ok := staged[id]; ok && (current.Revision != earlier.Revision || current.Fencing != earlier.Fencing) {
			t.Fatalf("replayed already staged entity %d: revision=%d was %d", id, current.Revision, earlier.Revision)
		}
	}
}
