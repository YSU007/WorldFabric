package authority

import (
	"context"
	"errors"
	"math"
	"os"
	"reflect"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func sourceCondition(t *testing.T, s *Store, source, target Record) entity.ConditionedCommand {
	t.Helper()
	view, anchor, err := s.ObserveCommandSource(context.Background(), source.Authority.Entity)
	if err != nil || view.ID != source.Authority.Entity || view.Version != source.State.ViewVersion ||
		anchor.Revision != uint64(source.Revision) || anchor.Epoch != source.Authority.Epoch {
		t.Fatalf("source observation = %+v %+v %v", view, anchor, err)
	}
	return entity.ConditionedCommand{Source: anchor, Command: entity.Command{
		Target: target.Authority.Entity, Kind: entity.SetComponent, ExpectedViewVersion: target.State.ViewVersion,
		Key: "result", Component: entity.Component{Public: true, Data: []byte("settled")},
	}}
}

func TestConditionedCommitRejectsStaleSourceAtTransaction(t *testing.T) {
	ctx := context.Background()
	for _, which := range []string{"source motion", "source migration", "source member restart", "topology", "target revision"} {
		t.Run(which, func(t *testing.T) {
			kv := &handoffKV{Memory: authoritykv.NewMemory()}
			s, sourceOwner, targetOwner := setupTopology(t, kv)
			source := createAt(t, s, sourceOwner, 2)
			target := createAt(t, s, targetOwner, 12)
			command := sourceCondition(t, s, source, target)
			key, err := ConditionedKey("race", command)
			if err != nil {
				t.Fatal(err)
			}
			targetRevision := target.Revision
			kv.before = func() {
				switch which {
				case "source motion":
					state := moving(source.State, 3)
					_, err = s.Commit(ctx, sourceOwner, source, Update{State: state})
				case "source migration":
					migration := Migration{ID: "source-migration", Target: targetOwner, TargetCell: target.Authority.Cell,
						GeometryVersion: 1, Destination: moving(source.State, 13)}
					_, err = s.Begin(ctx, sourceOwner, source, migration)
				case "source member restart":
					err = s.Attach(ctx, testMember(sourceOwner.Node, source.Authority.Cell, "replacement-source"))
				case "topology":
					row, exists, readErr := kv.Memory.Get(ctx, s.topologyKey())
					if readErr != nil || !exists {
						t.Fatalf("read original topology: %+v %v", row, readErr)
					}
					ok, writeErr := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: row.Key, Data: row.Data}})
					if !ok || writeErr != nil {
						t.Fatalf("write new topology revision: %v %v", ok, writeErr)
					}
				case "target revision":
					current, writeErr := s.Commit(ctx, targetOwner, target, Update{State: moving(target.State, 14)})
					targetRevision, err = current.Revision, writeErr
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, replayed, err := s.CommitConditioned(ctx, targetOwner, target, "race", command); replayed ||
				!errors.Is(err, entity.ErrVersionConflict) {
				t.Fatalf("stale source or target accepted: replay %t err %v", replayed, err)
			}
			after := storedRecord(t, s, target.Authority.Entity)
			if after.Revision != targetRevision || len(after.State.Components) != 0 {
				t.Fatalf("rejected commit changed target: %+v", after)
			}
			if found, err := s.LookupReceipt(ctx, target.Authority.Entity, key); found || err != nil {
				t.Fatalf("rejected commit wrote receipt: %t %v", found, err)
			}
			if _, replayed, err := s.CommitConditioned(ctx, targetOwner, target, "race", command); replayed ||
				!errors.Is(err, entity.ErrVersionConflict) {
				t.Fatalf("original operation silently refreshed its condition: replay %t err %v", replayed, err)
			}
		})
	}
}

type revisionedConditionBackend interface {
	authoritykv.RevisionStore
	authoritykv.ScopedStore
}

type lossAfterConditionedWrite struct {
	revisionedConditionBackend
	loss bool
}

func (k *lossAfterConditionedWrite) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	applied, revision, err := k.revisionedConditionBackend.TransactRevision(ctx, checks, writes)
	if k.loss && err == nil && applied {
		k.loss = false
		return false, 0, authoritykv.ErrResultUnknown
	}
	return applied, revision, err
}

func TestConditionedCommitReplaysOriginalReceipt(t *testing.T) {
	testConditionedReplyLoss(t, authoritykv.NewMemory())
}

func TestNativeConditionedCommitReplaysOriginalReceipt(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_CONDITIONED_ETCD")
	if endpoint == "" {
		t.Skip("DWE_TEST_CONDITIONED_ETCD points at an isolated native etcd")
	}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	testConditionedReplyLoss(t, kv)
}

func testConditionedReplyLoss(t *testing.T, backend revisionedConditionBackend) {
	t.Helper()
	ctx := context.Background()
	kv := &lossAfterConditionedWrite{revisionedConditionBackend: backend}
	s, sourceOwner, targetOwner := setupTopology(t, kv)
	source := createAt(t, s, sourceOwner, 2)
	target := addTimer(t, s, targetOwner, createAt(t, s, targetOwner, 12))
	command := sourceCondition(t, s, source, target)

	kv.loss = true
	if _, replayed, err := s.CommitConditioned(ctx, targetOwner, target, "single", command); replayed ||
		!errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("lost successful write acknowledgement = %t %v", replayed, err)
	}
	committed := storedRecord(t, s, target.Authority.Entity)
	if string(committed.State.Components["result"].Data) != "settled" ||
		committed.State.Version != target.State.Version+1 || !reflect.DeepEqual(target.Timers, committed.Timers) {
		t.Fatalf("successful receipt did not settle exactly one mutation: %+v", committed)
	}
	move := Migration{ID: "source-handoff", Target: targetOwner, TargetCell: target.Authority.Cell,
		GeometryVersion: 1, Destination: moving(source.State, 13)}
	if _, err := s.Begin(ctx, sourceOwner, source, move); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.ObserveCommandSource(ctx, source.Authority.Entity); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen source provided an observation: %v", err)
	}
	for _, stage := range []Stage{Frozen, Transferring, TargetReady, Committing, Committed} {
		who := sourceOwner
		if stage == TargetReady || stage == Committed {
			who = targetOwner
		}
		advance(t, s, who, source.Authority.Entity, move.ID, stage)
	}
	if _, replayed, err := s.CommitConditioned(ctx, targetOwner, target, "single", command); !replayed || err != nil {
		t.Fatalf("original settlement failed replay after migration: %t %v", replayed, err)
	}
	if _, replayed, err := s.CommitConditioned(ctx, targetOwner, target, "different", command); replayed ||
		!errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("stale pre-handoff source reused for a new operation: %t %v", replayed, err)
	}
	changedFence := command
	changedFence.Source.FenceDigest[0] ^= 1
	if _, _, err := s.CommitConditioned(ctx, targetOwner, target, "single", changedFence); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("same ID with changed source fencing digest escaped the original receipt: %v", err)
	}
	fresh := sourceCondition(t, s, storedRecord(t, s, source.Authority.Entity), committed)
	if _, _, err := s.CommitConditioned(ctx, targetOwner, target, "single", fresh); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("same ID replaced immutable source or write: %v", err)
	}
	if got := storedRecord(t, s, target.Authority.Entity); !reflect.DeepEqual(got, committed) {
		t.Fatalf("replay changed target or timers: %+v", got)
	}
}

func TestConditionedValidationAndLegacyReceiptCollision(t *testing.T) {
	ctx := context.Background()
	s, owner, other := setupTopology(t, authoritykv.NewMemory())
	source := createAt(t, s, owner, 2)
	target := createAt(t, s, other, 12)
	command := sourceCondition(t, s, source, target)
	for name, tamper := range map[string]func(*entity.ConditionedCommand){
		"same source and target": func(value *entity.ConditionedCommand) { value.Source.Source = target.Authority.Entity },
		"another scope":          func(value *entity.ConditionedCommand) { value.Source.Scope[1] ^= 1 },
		"no fence digest":        func(value *entity.ConditionedCommand) { value.Source.FenceDigest = [32]byte{} },
		"no member":              func(value *entity.ConditionedCommand) { value.Source.MembershipRevision = 0 },
		"no source revision":     func(value *entity.ConditionedCommand) { value.Source.Revision = 0 },
		"revision overflow":      func(value *entity.ConditionedCommand) { value.Source.Revision = math.MaxUint64 },
		"no target version":      func(value *entity.ConditionedCommand) { value.Command.ExpectedViewVersion = 0 },
		"target movement":        func(value *entity.ConditionedCommand) { value.Command.Kind = entity.Move },
	} {
		t.Run(name, func(t *testing.T) {
			changed := command
			tamper(&changed)
			if _, _, err := s.CommitConditioned(ctx, other, target, "bad", changed); !errors.Is(err, entity.ErrInvalid) {
				t.Fatalf("malformed anchor or command got %v", err)
			}
		})
	}

	legacy := commandKey("command:upgrade", "previous unconditioned command")
	if _, err := s.Commit(ctx, other, target, Update{State: target.State, Key: &legacy}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CommitConditioned(ctx, other, target, "upgrade", command); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("conditioned command replayed an old ID as a different operation: %v", err)
	}
	if err := s.Detach(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.ObserveCommandSource(ctx, source.Authority.Entity); !errors.Is(err, ErrFenced) {
		t.Fatalf("detached source issued an anchor: %v", err)
	}
}

func TestConditionedProofRequiresCoherentReadAndCommitAllowsPointReads(t *testing.T) {
	ctx := context.Background()
	memory := authoritykv.NewMemory()
	s, owner, _ := setupTopology(t, memory)
	source := createAt(t, s, owner, 2)
	target := createAt(t, s, owner, 3)
	command := sourceCondition(t, s, source, target)
	pointOnly, err := New(&testKV{Store: memory}, "test/world")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := pointOnly.ObserveCommandSource(ctx, source.Authority.Entity); !errors.Is(err, ErrConditionedReadUnsupported) {
		t.Fatalf("point-only store supplied a coherent source proof: %v", err)
	}
	next, replayed, err := pointOnly.CommitConditioned(ctx, owner, target, "same-owner", command)
	if err != nil || replayed || next.State.Position != (foundation.Vec2{X: 3}) ||
		string(next.State.Components["result"].Data) != "settled" {
		t.Fatalf("same-member conditioned point path: %+v %t %v", next, replayed, err)
	}
}

func TestConditionedAnchorRejectsIndependentBackendWithAlignedRevisions(t *testing.T) {
	ctx := context.Background()
	old, oldSourceOwner, oldTargetOwner := setupTopology(t, authoritykv.NewMemory())
	oldSource := createAt(t, old, oldSourceOwner, 2)
	oldTarget := createAt(t, old, oldTargetOwner, 12)
	condition := sourceCondition(t, old, oldSource, oldTarget)

	fresh, freshSourceOwner, freshTargetOwner := setupTopology(t, authoritykv.NewMemory())
	freshSource := createAt(t, fresh, freshSourceOwner, 2)
	freshTarget := createAt(t, fresh, freshTargetOwner, 12)
	freshCondition := sourceCondition(t, fresh, freshSource, freshTarget)
	freshDigest := freshCondition.Source.FenceDigest
	freshCondition.Source.FenceDigest = condition.Source.FenceDigest
	if !reflect.DeepEqual(condition, freshCondition) || condition.Source.FenceDigest == freshDigest {
		t.Fatalf("independent fixtures fail to isolate the canonical fence digest: %+v %+v", condition, freshCondition)
	}
	if _, replayed, err := fresh.CommitConditioned(ctx, freshTargetOwner, freshTarget, "old-backend", condition); replayed ||
		!errors.Is(err, entity.ErrVersionConflict) {
		t.Fatalf("another backend with aligned revisions accepted old source: %t %v", replayed, err)
	}
	if stored := storedRecord(t, fresh, freshTarget.Authority.Entity); stored.Revision != freshTarget.Revision {
		t.Fatalf("rejected scope changed target state: %+v", stored)
	}
	freshCondition.Source.FenceDigest = freshDigest
	next, replayed, err := fresh.CommitConditioned(ctx, freshTargetOwner, freshTarget, "fresh-backend", freshCondition)
	if err != nil || replayed || string(next.State.Components["result"].Data) != "settled" {
		t.Fatalf("fresh source observation failed: %+v %t %v", next, replayed, err)
	}
}

func TestConditionedObservationRejectsReadLimitWithoutPointFallback(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, owner, _ := setupTopology(t, kv)
	source := createAt(t, s, owner, 2)
	kv.batchError = authoritykv.ErrReadLimit
	kv.pointReads = 0
	if _, _, err := s.ObserveCommandSource(ctx, source.Authority.Entity); !errors.Is(err, ErrConditionedReadUnsupported) ||
		kv.pointReads != 1 {
		t.Fatalf("oversize coherent read fell back to additional point reads: %d %v", kv.pointReads, err)
	}
}
