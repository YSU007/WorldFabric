package authority

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var (
	joinTestKey  = SpawnKey{Scope: "test-join", ID: "recoverable-attempt"}
	joinTestTime = time.Unix(2000, 0).UTC()
)

func createTestJoin(t *testing.T, s *Store, owner mesh.Identity, x float64) (JoinGrant, Record) {
	t.Helper()
	spec := entity.Spec{Kind: "player", Position: foundation.Vec2{X: x}}
	grant, replay, err := s.CreatePendingJoin(context.Background(), owner, joinTestKey, spec, joinTestTime, time.Minute)
	if err != nil || replay || grant.Entity == 0 || grant.State != JoinPending ||
		!grant.Deadline.Equal(joinTestTime.Add(time.Minute)) {
		t.Fatalf("new grant = %+v, replay=%t, err=%v", grant, replay, err)
	}
	record := storedRecord(t, s, grant.Entity)
	if len(record.Timers) != 1 || !sameTimer(record.Timers[0], joinExpiryTimer(grant.Entity, grant.Deadline)) {
		t.Fatalf("grant has no matching persistent expiry: %+v", record.Timers)
	}
	return grant, record
}

func TestPendingJoinCommitsTimerAndGrantAndDoesNotExtendExpiry(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, source, _ := setupTopology(t, kv)
	grant, record := createTestJoin(t, s, source, 8)
	key, err := s.spawnKey(joinTestKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{key, s.nextIDKey(), s.workKey(source.Node, grant.Entity)} {
		row, found, err := kv.Get(ctx, path)
		if err != nil || !found || row.Revision != record.Revision {
			t.Fatalf("join write %q is missing from create transaction: rev=%d found=%t err=%v", path, row.Revision, found, err)
		}
	}
	spec := record.State.Spec
	observed, replay, err := s.CreatePendingJoin(ctx, mesh.Identity{}, joinTestKey, spec, joinTestTime.Add(time.Hour), 2*time.Hour)
	if err != nil || !replay || observed != grant || storedRecord(t, s, grant.Entity).Revision != record.Revision {
		t.Fatalf("retry refreshed grant or entity: %+v, replay=%t, err=%v", observed, replay, err)
	}
	changed := spec
	changed.Velocity.Y++
	if _, _, err := s.LookupPendingJoin(ctx, joinTestKey, changed); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("changed spawn intent resolved original grant: %v", err)
	}
	if _, _, err := s.CreateKeyed(ctx, source, joinTestKey, spec); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("plain create reused reserved join key: %v", err)
	}
	ordinary := SpawnKey{Scope: joinTestKey.Scope, ID: "ordinary"}
	if _, _, err := s.CreateKeyed(ctx, source, ordinary, spec); err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.LookupJoinGrant(ctx, ordinary); err != nil || found {
		t.Fatalf("plain spawn exposed a grant: found=%t err=%v", found, err)
	}
	if _, _, err := s.CreatePendingJoin(ctx, source, ordinary, spec, joinTestTime, time.Minute); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("join reused a plain spawn key: %v", err)
	}
	if _, err := s.Commit(ctx, source, record, Update{State: record.State}); !errors.Is(err, ErrConflict) {
		t.Fatalf("ordinary commit removed the reservation timer: %v", err)
	}
}

func TestJoinClaimRemovesOnlyExpiryAndReplaysForOneClaimant(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setupTopology(t, kv)
	grant, record := createTestJoin(t, s, source, 8)
	timer := Timer{ID: "ordinary", At: grant.Deadline.Add(time.Hour), Command: entity.Command{Target: grant.Entity, Kind: entity.Move}}
	record, err := s.Commit(ctx, source, record, Update{State: record.State, Timers: append(record.Timers, timer)})
	if err != nil {
		t.Fatal(err)
	}
	if expired, err := s.ClaimJoin(ctx, source, joinTestKey, "gateway", record, grant.Deadline); !errors.Is(err, ErrJoinExpired) ||
		expired.State != JoinExpired || expired.Entity != grant.Entity {
		t.Fatalf("claim at deadline: %+v, %v", expired, err)
	}
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("claim did not commit before dropping response: %t, %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	const claimant = "gateway-process-one"
	claimed, err := s.ClaimJoin(ctx, source, joinTestKey, claimant, record, joinTestTime)
	if err != nil || claimed.State != JoinClaimed || claimed.Entity != grant.Entity || claimed.Deadline != grant.Deadline {
		t.Fatalf("claim was not resolved: %+v, %v", claimed, err)
	}
	stored := storedRecord(t, s, grant.Entity)
	key, err := s.spawnKey(joinTestKey)
	if err != nil {
		t.Fatal(err)
	}
	row, found, err := kv.Get(ctx, key)
	if err != nil || !found || row.Revision != stored.Revision || bytes.Contains(row.Data, []byte(claimant)) ||
		!sameTimers(stored.Timers, []Timer{timer}) {
		t.Fatalf("claim did not commit with timer cancellation: receipt_revision=%d row_revision=%d timers=%+v err=%v",
			row.Revision, stored.Revision, stored.Timers, err)
	}
	stub := Record{Authority: mesh.Authority{Entity: grant.Entity}}
	duplicate, err := s.ClaimJoin(ctx, mesh.Identity{}, joinTestKey, claimant, stub, grant.Deadline.Add(time.Hour))
	if err != nil || duplicate != claimed || storedRecord(t, s, grant.Entity).Revision != stored.Revision {
		t.Fatalf("same claimant replayed a write: %+v, %v", duplicate, err)
	}
	if _, err := s.ClaimJoin(ctx, source, joinTestKey, "gateway-process-two", stored, joinTestTime); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("different claimant received the prior success: %v", err)
	}
	if _, err := s.Commit(ctx, source, stored, Update{State: stored.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	expired, found, err := s.LookupJoinGrant(ctx, joinTestKey)
	if err != nil || !found || expired.State != JoinExpired || expired.Entity != grant.Entity || expired.Deadline != grant.Deadline {
		t.Fatalf("deleted grant: %+v, found=%t err=%v", expired, found, err)
	}
	if _, err := s.ClaimJoin(ctx, source, joinTestKey, claimant, stored, joinTestTime); !errors.Is(err, ErrJoinExpired) {
		t.Fatalf("claimed but deleted grant returned %v", err)
	}
}

func TestJoinClaimCompetesWithExpiry(t *testing.T) {
	ctx := context.Background()
	for _, expiryWins := range []bool{true, false} {
		name := "claim won"
		if expiryWins {
			name = "expiry won"
		}
		t.Run(name, func(t *testing.T) {
			kv := &testKV{Store: authoritykv.NewMemory()}
			s, source, _ := setup(t, kv)
			grant, record := createTestJoin(t, s, source, 8)
			operation := commandKey("fire-plan:_system/join:expire", "despawn")
			claim := func() error {
				_, err := s.ClaimJoin(ctx, source, joinTestKey, "gateway", record, grant.Deadline.Add(-time.Nanosecond))
				return err
			}
			expire := func() error {
				_, err := s.Commit(ctx, source, record, Update{
					State: record.State, Deleted: true, Key: &operation, Effect: &record.Timers[0].Command,
				})
				return err
			}
			first, second, expectedErr, expectedState := expire, claim, ErrConflict, JoinClaimed
			if expiryWins {
				first, second, expectedErr, expectedState = claim, expire, ErrJoinExpired, JoinExpired
			}
			racingErr, winnerErr := raceJoinWrites(t, kv, first, second)
			if winnerErr != nil || !errors.Is(racingErr, expectedErr) {
				t.Fatalf("claim/expiry outcome: loser=%v winner=%v", racingErr, winnerErr)
			}
			observed, found, err := s.LookupJoinGrant(ctx, joinTestKey)
			if err != nil || !found || observed.State != expectedState || observed.Entity != grant.Entity {
				t.Fatalf("final join outcome: %+v, found=%t err=%v", observed, found, err)
			}
			written, err := s.LookupReceipt(ctx, grant.Entity, operation)
			current := storedRecord(t, s, grant.Entity)
			if err != nil || written != expiryWins || current.Deleted != expiryWins || len(current.Timers) != 0 {
				t.Fatalf("timer outcome: receipt=%t deleted=%t timers=%d err=%v", written, current.Deleted, len(current.Timers), err)
			}
		})
	}
}

func TestJoinClaimCompetesWithOtherGateway(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setup(t, kv)
	_, record := createTestJoin(t, s, source, 8)
	claim := func(instance string) func() error {
		return func() error {
			_, err := s.ClaimJoin(ctx, source, joinTestKey, instance, record, joinTestTime)
			return err
		}
	}
	loser, winner := raceJoinWrites(t, kv, claim("first-gateway"), claim("second-gateway"))
	if !errors.Is(loser, ErrOperationConflict) || winner != nil {
		t.Fatalf("competing gateway claims: loser=%v winner=%v", loser, winner)
	}
	if err := claim("second-gateway")(); err != nil {
		t.Fatalf("winning claimant could not replay: %v", err)
	}
}

func raceJoinWrites(t *testing.T, kv *testKV, first, second func() error) (error, error) {
	t.Helper()
	reached, release := make(chan struct{}), make(chan struct{})
	kv.arm(func() {
		close(reached)
		<-release
	}, nil)
	finished := make(chan error, 1)
	go func() { finished <- first() }()
	select {
	case <-reached:
	case err := <-finished:
		t.Fatalf("first write did not attempt its CAS: %v", err)
	}
	winnerErr := second()
	close(release)
	return <-finished, winnerErr
}

func TestJoinExpirySurvivesMigrationAndOwnerRecovery(t *testing.T) {
	ctx := context.Background()
	s, source, target := setupTopology(t, authoritykv.NewMemory())
	grant, record := createTestJoin(t, s, source, 8)
	request := transfer(record, target, "move-join")
	removed := request
	removed.Timers = []Timer{}
	if _, err := s.Begin(ctx, source, record, removed); !errors.Is(err, ErrConflict) {
		t.Fatalf("migration removed the join expiry: %v", err)
	}
	if _, err := s.Begin(ctx, source, record, request); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimJoin(ctx, source, joinTestKey, "gateway", record, joinTestTime); !errors.Is(err, ErrFrozen) {
		t.Fatalf("claim during frozen migration: %v", err)
	}
	id := grant.Entity
	advance(t, s, source, id, request.ID, Frozen)
	advance(t, s, source, id, request.ID, Transferring)
	advance(t, s, target, id, request.ID, TargetReady)
	advance(t, s, source, id, request.ID, Committing)
	transferred := advance(t, s, target, id, request.ID, Committed)
	if _, err := s.ClaimJoin(ctx, source, joinTestKey, "gateway", record, joinTestTime); !errors.Is(err, ErrFenced) {
		t.Fatalf("claim by old topology owner: %v", err)
	}
	restarted := testMember(target.Node, transferred.Authority.Cell, "boot-restarted")
	if err := s.Attach(ctx, restarted); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimJoin(ctx, target, joinTestKey, "gateway", transferred, joinTestTime); !errors.Is(err, ErrFenced) {
		t.Fatalf("claim by old incarnation: %v", err)
	}
	newOwner := memberIdentity(restarted)
	recovered, err := s.Recover(ctx, newOwner, id)
	if err != nil || recovered.Authority.Epoch <= transferred.Authority.Epoch || recovered.Fencing == transferred.Fencing ||
		!sameTimers(recovered.Timers, record.Timers) {
		t.Fatalf("recovery did not keep expiry across ownership changes: %+v, %v", recovered.Authority, err)
	}
	if _, err := s.ClaimJoin(ctx, newOwner, joinTestKey, "gateway", recovered, grant.Deadline); !errors.Is(err, ErrJoinExpired) {
		t.Fatalf("claim after recovery at its original deadline: %v", err)
	}
	if _, err := s.Commit(ctx, newOwner, recovered, Update{State: recovered.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	expired, hit, err := s.LookupJoinGrant(ctx, joinTestKey)
	if err != nil || !hit || expired.State != JoinExpired || expired.Entity != id || expired.Deadline != grant.Deadline {
		t.Fatalf("expiration after migration and recovery: %+v, found=%t, err=%v", expired, hit, err)
	}
}

func TestPendingJoinReplaysAfterCommitResponseLoss(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setup(t, kv)
	kv.arm(nil, func(ok bool, err error) (bool, error) {
		if !ok || err != nil {
			t.Fatalf("create did not commit before dropping response: %t, %v", ok, err)
		}
		return false, authoritykv.ErrResultUnknown
	})
	spec := entity.Spec{Kind: "player"}
	grant, replay, err := s.CreatePendingJoin(ctx, source, joinTestKey, spec, joinTestTime, time.Minute)
	if err != nil || !replay || grant.State != JoinPending || grant.Entity == 0 {
		t.Fatalf("unknown create was not confirmed: %+v, replay=%t err=%v", grant, replay, err)
	}
	read, exists, err := s.LookupPendingJoin(ctx, joinTestKey, spec)
	if err != nil || !exists || read != grant {
		t.Fatalf("creation was not rediscoverable: %+v, exists=%t err=%v", read, exists, err)
	}
}

type joinReceiptReadGate struct {
	authoritykv.Store
	key              string
	armed            atomic.Bool
	reached, release chan struct{}
}

func (g *joinReceiptReadGate) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	value, found, err := g.Store.Get(ctx, key)
	if key == g.key && g.armed.CompareAndSwap(true, false) {
		close(g.reached)
		<-g.release
	}
	return value, found, err
}

func TestJoinClaimReplaysAcrossSequentialLinearizableReads(t *testing.T) {
	ctx := context.Background()
	kv := &joinReceiptReadGate{
		Store: authoritykv.NewMemory(), reached: make(chan struct{}), release: make(chan struct{}),
	}
	s, source, _ := setup(t, kv)
	grant, record := createTestJoin(t, s, source, 8)
	var err error
	kv.key, err = s.spawnKey(joinTestKey)
	if err != nil {
		t.Fatal(err)
	}
	kv.armed.Store(true)

	done := make(chan error, 1)
	const claimant = "same-gateway"
	go func() {
		_, err := s.ClaimJoin(ctx, source, joinTestKey, claimant, record, joinTestTime)
		done <- err
	}()
	select {
	case <-kv.reached:
	case err := <-done:
		t.Fatalf("first claim returned before reading receipt: %v", err)
	}
	claimed, err := s.ClaimJoin(ctx, source, joinTestKey, claimant, record, joinTestTime)
	close(kv.release)
	if err != nil || claimed.State != JoinClaimed || claimed.Entity != grant.Entity {
		t.Fatalf("second claim did not commit: %+v, %v", claimed, err)
	}
	if err := <-done; err != nil {
		t.Fatalf("same claimant failed on sequential read retry: %v", err)
	}
}

func TestJoinClaimChecksTopologyAdmissionRevision(t *testing.T) {
	ctx := context.Background()
	kv := &testKV{Store: authoritykv.NewMemory()}
	s, source, _ := setupTopology(t, kv)
	grant, record := createTestJoin(t, s, source, 8)
	live, err := s.topologyAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	frozen, err := s.geometryAdmission(live.Topology, &topologyAdmission{
		ChangeID: "freeze-join-cell", FrozenCells: []foundation.CellID{record.Authority.Cell},
	})
	if err != nil {
		t.Fatal(err)
	}
	claim := func() error {
		_, err := s.ClaimJoin(ctx, source, joinTestKey, "gateway", record, joinTestTime)
		return err
	}
	freeze := func() error {
		ok, err := kv.Transact(ctx, []authoritykv.Check{s.topologyCheck(live)}, []authoritykv.Write{frozen})
		if !ok && err == nil {
			return ErrConflict
		}
		return err
	}
	claimErr, freezeErr := raceJoinWrites(t, kv, claim, freeze)
	if !errors.Is(claimErr, ErrFrozen) || freezeErr != nil {
		t.Fatalf("claim used pre-freeze admission: claim=%v freeze=%v", claimErr, freezeErr)
	}
	stillPending, found, err := s.LookupJoinGrant(ctx, joinTestKey)
	current := storedRecord(t, s, grant.Entity)
	if err != nil || !found || stillPending != grant || current.Revision != record.Revision ||
		!sameTimers(current.Timers, record.Timers) {
		t.Fatalf("failed claim changed durable state: grant=%+v record=%d err=%v", stillPending, current.Revision, err)
	}
}
