package authority

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type motionHintCollectionBackend interface {
	authoritykv.PrefixExactStore
	authoritykv.RevisionStore
	revisionHintReader
}

type delayedMotionHintAck struct {
	motionHintCollectionBackend
	key     string
	applied chan int64
	release chan struct{}
}

func (kv *delayedMotionHintAck) FusedReadBudget() int {
	if provider, ok := kv.motionHintCollectionBackend.(interface{ FusedReadBudget() int }); ok {
		return provider.FusedReadBudget()
	}
	return authoritykv.MaxReadBatch
}

func (kv *delayedMotionHintAck) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, revision, err := kv.motionHintCollectionBackend.TransactRevision(ctx, checks, writes)
	if err == nil && ok && len(writes) != 0 && writes[0].Key == kv.key {
		kv.applied <- revision
		select {
		case <-ctx.Done():
			return false, 0, ctx.Err()
		case <-kv.release:
		}
	}
	return ok, revision, err
}

func TestTickMotionHintCollectionRetainsOutOfOrderAcks(t *testing.T) {
	s, index, actor, kv := revisionHintFixture(t, 2)
	assertOutOfOrderTickMotionHints(t, s, index, actor, kv, 1)
}

func TestNativeTickMotionHintCollectionReusesWideDisjointAcks(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_TICK_HINT_ETCD")
	if endpoint == "" {
		t.Skip("set DWE_TEST_TICK_HINT_ETCD to isolated native etcd with a raised transaction limit")
	}
	kv, err := authoritykv.NewEtcdWithFusedReadBudget([]string{endpoint}, nil, authoritykv.MaxFusedReadBudget)
	if err != nil {
		t.Fatal(err)
	}
	id, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(kv, "tick-hint-collection-"+id)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	member := testMember("worker", "cell", "boot")
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -10}, Max: foundation.Vec2{X: 10, Y: 10}}
	if _, err := s.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}); err != nil {
		t.Fatal(err)
	}
	index, err := s.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	seedTickWork(t, s, actor, MaxMotionBatch+4)
	assertOutOfOrderTickMotionHints(t, s, index, actor, kv, MaxMotionBatch)
}

func assertOutOfOrderTickMotionHints(t *testing.T, s *Store, index *WorkIndex, actor mesh.Identity, backend motionHintCollectionBackend, split int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now := time.Unix(100, 0)
	work, writer, _ := readRevisionHintTick(t, index, actor)
	kv := &delayedMotionHintAck{
		motionHintCollectionBackend: backend, key: s.recordKey(work.Indexed[0]),
		applied: make(chan int64, 1), release: make(chan struct{}),
	}
	s.kv = kv
	finish := writer.BeginTickHintCollection()
	if finish == nil {
		t.Fatal("collection unsupported")
	}
	type outcome struct {
		rows []Record
		err  error
	}
	firstDone := make(chan outcome, 1)
	go func() {
		rows, err := writer.Commit(ctx, work.Records[:split], now, time.Second)
		firstDone <- outcome{rows, err}
	}()
	var firstRevision int64
	select {
	case firstRevision = <-kv.applied:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second, err := writer.Commit(ctx, work.Records[split:], now, time.Second)
	if err != nil || len(second) != len(work.Records)-split || second[0].Revision <= firstRevision {
		t.Fatalf("second disjoint batch failed while first ACK was held: %+v %v", second, err)
	}
	admission := index.motionHints.Load()
	if admission == nil || len(admission.rows) != 0 {
		t.Fatal("published before all motion batches joined")
	}
	close(kv.release)
	var first outcome
	select {
	case first = <-firstDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if first.err != nil || len(first.rows) != split || first.rows[0].Revision != firstRevision {
		t.Fatalf("held ACK was lost: %+v %v", first, first.err)
	}
	finish()
	accepted := index.motionHints.Load()
	finish()
	if accepted == admission || index.motionHints.Load() != accepted ||
		len(accepted.rows) != len(work.Records) || accepted.revision != second[0].Revision {
		t.Fatal("tick did not publish one complete, idempotent acknowledgement set")
	}
	current, _, stats := readRevisionHintTick(t, index, actor)
	if !stats.FusionUsed || stats.RevisionHintCandidates != len(work.Records) ||
		stats.RevisionHintVerified != len(work.Records) || stats.CanonicalRequests != 0 {
		t.Fatalf("all acknowledged rows were not proved on the next fused read: %+v", stats)
	}
	for i, id := range work.Indexed {
		revision := firstRevision
		if i >= split {
			revision = second[0].Revision
		}
		if row := current.Records[i]; row.Revision != revision || row.State.Position.X != 2 ||
			accepted.rows[s.recordKey(id)].Revision != revision {
			t.Fatalf("entity %d did not use its own acknowledged revision %d: %+v", id, revision, row)
		}
	}
	expected := current.Records[0]
	state := expected.State
	if err := state.ApplyKinematics(entity.Command{Target: state.ID, Kind: entity.Move, Vector: foundation.Vec2{X: 3}}); err != nil {
		t.Fatal(err)
	}
	newer, err := s.Commit(ctx, actor, expected, Update{State: state, Timers: expected.Timers})
	if err != nil {
		t.Fatal(err)
	}
	current, _, stats = readRevisionHintTick(t, index, actor)
	if !stats.FusionUsed || stats.RevisionHintCandidates != len(work.Records) ||
		stats.RevisionHintVerified != len(work.Records)-1 || current.Records[0].Revision != newer.Revision ||
		current.Records[0].State.Version != newer.State.Version || current.Records[0].State.Position.X != 3 ||
		current.Records[0].Fencing != expected.Fencing {
		t.Fatalf("a newer canonical record lost to a previously acknowledged row: %+v", stats)
	}
	t.Logf("acknowledged rows %d + %d at revisions %d and %d, next fused read verified all %d; after a mutation verified %d",
		len(first.rows), len(second), firstRevision, second[0].Revision, len(work.Records), stats.RevisionHintVerified)
}

func TestTickMotionHintCollectionKeepsKnownSiblingOfAmbiguousBatch(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	for _, mode := range []string{"lost", "readback", "contradictory"} {
		t.Run(mode, func(t *testing.T) {
			s, index, actor, kv := revisionHintFixture(t, 2)
			work, writer, _ := readRevisionHintTick(t, index, actor)
			finish := writer.BeginTickHintCollection()
			if finish == nil {
				t.Fatal("collection unsupported")
			}
			known, err := writer.Commit(ctx, work.Records[:1], now, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			kv.afterMotion = func(ok bool, revision int64, err error) (bool, int64, error) {
				if !ok || revision <= known[0].Revision || err != nil {
					t.Fatal(ok, revision, err)
				}
				switch mode {
				case "lost":
					return false, 0, authoritykv.ErrResultUnknown
				case "readback":
					return true, 0, nil
				default:
					return true, work.Revision, nil
				}
			}
			rows, readback, err := writer.CommitWithReadback(ctx, work.Records[1:], now, time.Second)
			if mode == "readback" {
				if err != nil || !readback || len(rows) != 1 {
					t.Fatalf("readback path changed: %+v %t %v", rows, readback, err)
				}
			} else if !errors.Is(err, authoritykv.ErrResultUnknown) || readback || rows != nil {
				t.Fatalf("unknown outcome changed: %+v %t %v", rows, readback, err)
			}
			finish()
			cache := index.motionHints.Load()
			if len(cache.rows) != 1 || cache.rows[s.recordKey(work.Indexed[0])].Revision != known[0].Revision {
				t.Fatal("ambiguous batch contributed hints or removed the confirmed sibling")
			}
			current, _, stats := readRevisionHintTick(t, index, actor)
			if !stats.FusionUsed || stats.RevisionHintCandidates != 1 || stats.RevisionHintVerified != 1 ||
				current.Records[1].State.Position.X != 2 || current.Records[1].Revision <= cache.revision {
				t.Fatalf("next sample did not recover the unconfirmed row independently: %+v", stats)
			}
		})
	}
}

func TestTickMotionHintCollectionDoesNotOverwriteNewerAdmission(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	for _, mode := range []string{"same floor", "newer empty", "replacement"} {
		t.Run(mode, func(t *testing.T) {
			s, index, actor, _ := revisionHintFixture(t, 2)
			work, older, _ := readRevisionHintTick(t, index, actor)
			finishOlder := older.BeginTickHintCollection()
			if finishOlder == nil {
				t.Fatal("older admission failed")
			}
			nextActor := actor
			if mode != "same floor" {
				if _, err := older.Commit(ctx, work.Records[:1], now, time.Second); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "replacement" {
				replacement := testMember(actor.Node, "cell", "replacement")
				if err := s.Attach(ctx, replacement); err != nil {
					t.Fatal(err)
				}
				nextActor = memberIdentity(replacement)
				seedTickWork(t, s, nextActor, 1)
			}
			fresh, younger, _ := readRevisionHintTick(t, index, nextActor)
			if (younger.hintFloor == older.hintFloor) != (mode == "same floor") {
				t.Fatal("fixture did not create the intended admission floors")
			}
			finishYounger := younger.BeginTickHintCollection()
			if finishYounger == nil || younger.BeginTickHintCollection() != nil {
				t.Fatal("younger admission missing or repeated")
			}
			if mode != "newer empty" {
				if _, err := younger.Commit(ctx, fresh.Records[len(fresh.Records)-1:], now, time.Second); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "same floor" {
				if rows, err := older.Commit(ctx, work.Records[:1], now, time.Second); err != nil ||
					rows[0].Revision <= younger.hintCollection.revision {
					t.Fatalf("older tick did not ACK after the younger tick: %+v %v", rows, err)
				}
			}
			finishYounger()
			current := index.motionHints.Load()
			finishOlder()
			if index.motionHints.Load() != current || current.actor != nextActor ||
				(len(current.rows) == 0) != (mode == "newer empty") {
				t.Fatal("late acknowledgement overwrote a newer admission")
			}
			if mode != "same floor" {
				stale := *older
				stale.hintCollection = nil
				if stale.BeginTickHintCollection() != nil || index.motionHints.Load() != current {
					t.Fatal("stale sample or member fence replaced a newer admission")
				}
				if mode == "newer empty" {
					rows, err := stale.Commit(ctx, work.Records[1:], now, time.Second)
					if err != nil || len(rows) != 1 || rows[0].Revision <= current.tickFloor || index.motionHints.Load() != current {
						t.Fatalf("denied admission affected durable progress or hint authority: %+v %v", rows, err)
					}
				}
			}
		})
	}
}

func TestTickMotionHintCollectionBoundsKeepAllOrDiscard(t *testing.T) {
	for _, mode := range []string{"row cap", "byte cap", "row overflow", "byte overflow", "duplicate"} {
		t.Run(mode, func(t *testing.T) {
			s, index, actor, _ := revisionHintFixture(t, 1)
			_, writer, _ := readRevisionHintTick(t, index, actor)
			finish := writer.BeginTickHintCollection()
			if finish == nil {
				t.Fatal("collection unsupported")
			}
			count, size := 1, 0
			switch mode {
			case "row cap", "row overflow":
				count = maxFusedWorkHot
				if mode == "row overflow" {
					count++
				}
			case "byte cap":
				size = maxTickMotionHintBytes
			case "byte overflow":
				size = maxTickMotionHintBytes + 1
			case "duplicate":
				count = 2
			}
			for i := range count {
				if mode == "duplicate" {
					i = 0
				}
				writes := []authoritykv.Write{{Key: s.prefix + fmt.Sprintf("records/%d", i), Data: make([]byte, size)}}
				// Exercise the collection's independent bounds without
				// constructing impossible single-batch storage receipts.
				writer.rememberMotionHint(writer.hintFloor+1, writes, 1)
			}
			finish()
			want := 0
			if mode == "row cap" || mode == "byte cap" {
				want = count
			}
			cache := index.motionHints.Load()
			if cache == nil || len(cache.rows) != want || cache.actor != actor {
				t.Fatalf("cache at bound did not retain %d rows for %v", want, actor)
			}
		})
	}
}
