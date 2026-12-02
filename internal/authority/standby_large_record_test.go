package authority

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func largeStandbySpec() entity.Spec {
	components := make(map[string]entity.Component, 12)
	payload := bytes.Repeat([]byte("p"), entity.MaxComponentBytes)
	for i := range 12 {
		components[strconv.Itoa(i)] = entity.Component{Data: payload}
	}
	return entity.Spec{Kind: "large", Position: foundation.Vec2{X: 8}, Components: components}
}

type standbyLargeRecordKV struct {
	*failoverGeometryKV
	recordKey    string
	attempts     int
	reject       bool
	dropAck      bool
	beforeReject func()
}

func (k *standbyLargeRecordKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	for _, write := range writes {
		if write.Key != k.recordKey || len(write.Data) <= maxTopologyBytes {
			continue
		}
		k.attempts++
		if k.reject {
			if k.beforeReject != nil {
				before := k.beforeReject
				k.beforeReject = nil
				before()
			}
			return false, authoritykv.ErrRejected
		}
		ok, err := k.Memory.Transact(ctx, checks, writes)
		if err == nil && ok && k.dropAck {
			k.dropAck = false
			return false, authoritykv.ErrResultUnknown
		}
		return ok, err
	}
	return k.Memory.Transact(ctx, checks, writes)
}

func TestStandbyLargeRecordKeepsProgressAtomic(t *testing.T) {
	ctx := context.Background()
	kv := &standbyLargeRecordKV{failoverGeometryKV: &failoverGeometryKV{
		handoffKV: &handoffKV{Memory: authoritykv.NewMemory()},
	}}
	s, source, _ := setupTopology(t, kv)
	work := openWorkIndex(t, s)
	original, err := s.Create(ctx, source, largeStandbySpec())
	if err != nil {
		t.Fatal(err)
	}
	kv.recordKey = s.recordKey(original.Authority.Entity)
	normal := createAt(t, s, source, 8)
	ordinary := mesh.TopologyPlan{ID: "ordinary", ExpectedVersion: 1, Assignments: topologyAssignments(6, source.Node)}
	if _, err := s.applyTopology(ctx, ordinary); !errors.Is(err, ErrTopologyLimit) || kv.attempts != 0 {
		t.Fatalf("explicit topology exceeded its unchanged local budget: attempts=%d err=%v", kv.attempts, err)
	}

	spare := testMember("standby", "west", "replacement")
	if err := s.Attach(ctx, spare); err != nil {
		t.Fatal(err)
	}
	kv.leasedReplacement = s.memberKey(spare.Node)
	loseGeometryTestMember(t, s, kv.failoverGeometryKV, source)
	plan := mesh.TopologyPlan{ID: "oversize", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	owner := memberIdentity(spare)
	kv.reject = true
	if _, err := s.ApplyFailover(ctx, plan, source.Node, owner); !errors.Is(err, authoritykv.ErrRejected) {
		t.Fatalf("backend rejection was hidden: %v", err)
	}
	if current := storedRecord(t, s, original.Authority.Entity); current.Revision != original.Revision {
		t.Fatalf("the rejected CAS wrote the large record: before=%d after=%d", original.Revision, current.Revision)
	}
	recovery, _, err := s.readStandbyRecovery(ctx, s.kv.Get)
	if err != nil || recovery.Scan != standbyScanSource || recovery.After != "" || recovery.Scanned {
		t.Fatalf("the rejected CAS changed progress: %+v %v", recovery, err)
	}
	kv.reject, kv.dropAck = false, true
	if _, err := s.ApplyFailover(ctx, plan, source.Node, owner); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("an applied but unacknowledged CAS was not reported: %v", err)
	}
	after := storedRecord(t, s, original.Authority.Entity)
	recovery, progressRev, err := s.readStandbyRecovery(ctx, s.kv.Get)
	if err != nil || progressRev != after.Revision || recovery.After != s.workKey(source.Node, original.Authority.Entity) {
		t.Fatalf("record and cursor did not advance atomically: record rev=%d progress rev=%d cursor=%q err=%v",
			after.Revision, progressRev, recovery.After, err)
	}
	if _, err := s.GetActive(ctx, original.Authority.Entity); !errors.Is(err, ErrFenced) {
		t.Fatalf("large staged row is routable before topology publication: %v", err)
	}
	if current := storedRecord(t, s, normal.Authority.Entity); current.Revision != normal.Revision {
		t.Fatalf("another page row bypassed the bounded budget: before=%d after=%d", normal.Revision, current.Revision)
	}

	result, err := s.ApplyFailover(ctx, plan, source.Node, owner)
	if err != nil || result.Version != 2 || kv.attempts != 2 {
		t.Fatalf("retry did not resume after the staged row: version=%d backend attempts=%d err=%v", result.Version, kv.attempts, err)
	}
	active, err := s.GetActive(ctx, original.Authority.Entity)
	if err != nil || active.Revision != after.Revision || active.Authority.Epoch != original.Authority.Epoch+1 ||
		identity(active.Authority) != owner || active.Fencing == original.Fencing || !reflect.DeepEqual(active.State, original.State) {
		t.Fatalf("large record was rewritten or damaged: revision=%d epoch=%d err=%v", active.Revision, active.Authority.Epoch, err)
	}
	targetWork, err := work.List(ctx, spare.Node, false)
	if err != nil || len(targetWork.Records) != 2 {
		t.Fatalf("target work index missed staged rows: count=%d err=%v", len(targetWork.Records), err)
	}
}

func TestNativeStandbyStagesLargeSingleRecord(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_STANDBY_ETCD")
	if endpoint == "" {
		t.Skip("DWE_TEST_STANDBY_ETCD points at an isolated native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(kv, "native-large-standby-"+id)
	if err != nil {
		t.Fatal(err)
	}
	work, err := s.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	src := testMember("one", "west", "original-member")
	east := testMember("two", "east", "other-member")
	spare := testMember("spare", "west", "standby-member")
	for _, member := range []mesh.Member{src, east, spare} {
		lease, err := kv.GrantLease(ctx, 60)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.AttachLeased(ctx, member, lease.ID); err != nil {
			t.Fatal(err)
		}
	}
	source, target := memberIdentity(src), memberIdentity(spare)
	if _, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, src.Node)); err != nil {
		t.Fatal(err)
	}
	original, err := s.Create(ctx, source, largeStandbySpec())
	if err != nil {
		t.Fatal(err)
	}
	stored, found, err := kv.Get(ctx, s.recordKey(original.Authority.Entity))
	if err != nil || !found || len(stored.Data) <= maxTopologyBytes {
		t.Fatalf("native fixture does not exceed the local budget: size=%d found=%t err=%v", len(stored.Data), found, err)
	}
	if err := s.Detach(ctx, source); err != nil {
		t.Fatal(err)
	}
	plan := mesh.TopologyPlan{ID: "native-large-record", ExpectedVersion: 1, Assignments: topologyAssignments(10, spare.Node)}
	result, err := s.ApplyFailover(ctx, plan, src.Node, target)
	if err != nil || result.Version != 2 {
		t.Fatalf("native backend did not promote the large record: version=%d err=%v", result.Version, err)
	}
	workRows, err := work.List(ctx, spare.Node, false)
	if err != nil || len(workRows.Records) != 1 {
		t.Fatalf("native target work index missed the staged row: count=%d err=%v", len(workRows.Records), err)
	}
	observed := workRows.Records[0]
	if identity(observed.Authority) != target || observed.Authority.Epoch != original.Authority.Epoch+1 ||
		observed.Fencing == original.Fencing || !reflect.DeepEqual(observed.State, original.State) {
		t.Fatalf("native recovery changed entity contents: epoch=%d revision=%d", observed.Authority.Epoch, observed.Revision)
	}
	t.Logf("native etcd accepted a staged record with %d raw bytes alongside its work entries and cursor", len(stored.Data))
}
