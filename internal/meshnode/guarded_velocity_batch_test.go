package meshnode

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

type guardedVelocityFaultKV struct {
	*velocityRouteKV
	compareFailed atomic.Bool
}

func (kv *guardedVelocityFaultKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	if kv.compareFailed.Swap(false) {
		return false, 0, nil
	}
	return kv.velocityRouteKV.TransactRevision(ctx, checks, writes)
}

func seedGuardedVelocityPlayer(t *testing.T, ctx context.Context, node *Node) authority.Record {
	t.Helper()
	row, err := node.store.Create(ctx, node.identity(), entity.Spec{Kind: mmo.KindPlayer, Components: map[string]entity.Component{
		mmo.HealthKey: {Public: true, Data: []byte("10")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func guardedVelocityTestRequest(t *testing.T, ctx context.Context, row authority.Record, id string, velocity float64) *guardedVelocityRequest {
	t.Helper()
	command := entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: velocity}}
	key, err := operationKey("command:", id, command)
	if err != nil {
		t.Fatal(err)
	}
	return &guardedVelocityRequest{
		ctx: ctx, done: make(chan guardedVelocityReply, 1), op: authority.GuardedVelocityBatchOperation{
			Command: command, Key: *key, Condition: entity.PublicUintCondition{Kind: mmo.KindPlayer, Key: mmo.HealthKey},
		},
	}
}

func receiveGuardedVelocityTestReply(t *testing.T, ctx context.Context, request *guardedVelocityRequest) guardedVelocityReply {
	t.Helper()
	select {
	case reply := <-request.done:
		return reply
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return guardedVelocityReply{}
	}
}

func TestGuardedVelocityQueuePreservesPerEntityOrderAcrossCohorts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	node := newTickFixture(t, kv)
	node.guardedVelocity = newGuardedVelocityQueue()
	first, second := seedGuardedVelocityPlayer(t, ctx, node), seedGuardedVelocityPlayer(t, ctx, node)
	cancelled, discard := context.WithCancel(ctx)
	discard()
	cancelledRequest := guardedVelocityTestRequest(t, cancelled, first, "cancelled", 13)
	node.guardedVelocity.incoming <- cancelledRequest
	jobs := []*guardedVelocityRequest{
		guardedVelocityTestRequest(t, ctx, first, "first", 2),
		guardedVelocityTestRequest(t, ctx, second, "second", 3),
		guardedVelocityTestRequest(t, ctx, first, "third", 4),
	}
	for _, job := range jobs {
		node.guardedVelocity.incoming <- job
	}
	go node.runGuardedVelocity(ctx)
	defer func() {
		cancel()
		<-node.guardedVelocity.done
	}()
	for _, job := range jobs {
		reply := receiveGuardedVelocityTestReply(t, ctx, job)
		if reply.err != nil || reply.owner.Entity != job.op.Command.Target {
			t.Fatalf("unexpected guarded authority or error: %+v", reply)
		}
	}
	if node.guardedVelocity.attempts.Load() != 1 || node.guardedVelocity.items.Load() != 2 || kv.writes.Load() != 2 {
		t.Fatal("a repeated entity was folded into its own cohort or a cancelled request was dispatched")
	}
	var entries []authority.JournalEntry
	if _, err := node.store.ReplayJournalFrom(ctx, authority.JournalCursor{}, func(entry authority.JournalEntry) error {
		entries = append(entries, entry)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ids := []string{"command:first", "command:second", "command:third"}
	if len(entries) != len(ids) || entries[0].Revision != entries[1].Revision || entries[2].Revision <= entries[1].Revision {
		t.Fatalf("unexpected durable journal ordering: %+v", entries)
	}
	delivered := []string{entries[0].ID, entries[1].ID, entries[2].ID}
	if !slices.Equal(delivered, ids) {
		t.Fatalf("queued command order = %v, want %v", delivered, ids)
	}
	if row := readTickMover(t, node, first.State.ID); row.State.Velocity.X != 4 || row.State.Version != first.State.Version+2 {
		t.Fatal("queued velocity did not settle exactly once for the repeated entity")
	}
}

func TestGuardedVelocityCohortRetriesOnlyKnownNoWrite(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		mode := "compare-conflict"
		if unknown {
			mode = "lost-ack"
		}
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &guardedVelocityFaultKV{velocityRouteKV: &velocityRouteKV{Memory: authoritykv.NewMemory()}}
			node := newTickFixture(t, kv)
			node.guardedVelocity = newGuardedVelocityQueue()
			rows := []authority.Record{seedGuardedVelocityPlayer(t, ctx, node), seedGuardedVelocityPlayer(t, ctx, node)}
			jobs := []*guardedVelocityRequest{
				guardedVelocityTestRequest(t, ctx, rows[0], "one", 2),
				guardedVelocityTestRequest(t, ctx, rows[1], "two", 4),
			}
			kv.loseAck.Store(unknown)
			kv.compareFailed.Store(!unknown)
			node.writeGuardedVelocityCohort(ctx, jobs)
			for i, job := range jobs {
				reply := receiveGuardedVelocityTestReply(t, ctx, job)
				if unknown {
					if !errors.Is(reply.err, authoritykv.ErrResultUnknown) {
						t.Fatalf("ambiguous write did not reach caller: %v", reply.err)
					}
				} else if reply.err != nil {
					t.Fatal(reply.err)
				}
				row := readTickMover(t, node, rows[i].State.ID)
				if row.State.Version != rows[i].State.Version+1 || row.State.Velocity != job.op.Command.Vector {
					t.Fatal("guarded command was skipped or repeated")
				}
			}
			if unknown && (kv.writes.Load() != 1 || node.guardedVelocity.fallback.Load() != 0) ||
				!unknown && (kv.writes.Load() != 2 || node.guardedVelocity.fallback.Load() != 1) {
				t.Fatal("incorrect scalar retry after the cohort outcome")
			}
		})
	}
}

func TestGuardedVelocityRejectsFullQueueBeforeDispatch(t *testing.T) {
	node := newTickFixture(t, authoritykv.NewMemory())
	node.guardedVelocity = newGuardedVelocityQueue()
	ctx := context.Background()
	player := seedGuardedVelocityPlayer(t, ctx, node)
	request := guardedVelocityTestRequest(t, ctx, player, "overload", 2)
	for range cap(node.guardedVelocity.incoming) {
		node.guardedVelocity.incoming <- request
	}
	if _, err := node.submitGuardedVelocity(ctx, request.op.Command, request.op.Key, request.op.Condition); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("overloaded queue did not reject the request: %v", err)
	}
	if row := readTickMover(t, node, player.State.ID); row.Revision != player.Revision {
		t.Fatal("queue saturation changed authority state")
	}
}

func TestGuardedVelocityCancelBeforeDispatchReleasesQueue(t *testing.T) {
	wait, stopWaiting := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopWaiting()
	workerCtx, stop := context.WithCancel(context.Background())
	defer stop()
	clientCtx, cancel := context.WithCancel(wait)
	defer cancel()
	kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
	node := newTickFixture(t, kv)
	node.guardedVelocity = newGuardedVelocityQueue()
	player := seedGuardedVelocityPlayer(t, wait, node)
	request := guardedVelocityTestRequest(t, clientCtx, player, "canceled-in-lock-wait", 2)

	node.motionMu.Lock()
	defer node.motionMu.Unlock()
	go node.runGuardedVelocity(workerCtx)
	response := make(chan error, 1)
	go func() {
		_, err := node.submitGuardedVelocity(clientCtx, request.op.Command, request.op.Key, request.op.Condition)
		response <- err
	}()
	stripe := &node.authorityWrites[uint64(player.State.ID)%authorityWriteStripes]
	for stripe.TryLock() {
		stripe.Unlock()
		select {
		case <-wait.Done():
			t.Fatal("worker did not reach the held execution barrier")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-response:
		if !errors.Is(err, context.Canceled) || errors.Is(err, authoritykv.ErrResultUnknown) {
			t.Fatalf("a request canceled before dispatch reported an ambiguous result: %v", err)
		}
	case <-wait.Done():
		t.Fatal(wait.Err())
	}
	stop()
	select {
	case <-node.guardedVelocity.done:
	case <-wait.Done():
		t.Fatal("shutdown remained blocked by the held tick lock")
	}
	if !stripe.TryLock() {
		t.Fatal("shutdown retained an entity stripe")
	}
	stripe.Unlock()
	if row := readTickMover(t, node, player.State.ID); row.Revision != player.Revision || kv.writes.Load() != 0 {
		t.Fatal("the canceled request dispatched a write")
	}
}

type guardedVelocityDelayedAckKV struct {
	*velocityRouteKV
	block            atomic.Bool
	applied, release chan struct{}
}

func (kv *guardedVelocityDelayedAckKV) TransactRevision(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	ok, rev, err := kv.velocityRouteKV.TransactRevision(ctx, checks, writes)
	if ok && err == nil && kv.block.Swap(false) {
		close(kv.applied)
		select {
		case <-kv.release:
		case <-ctx.Done():
			return false, 0, errors.Join(authoritykv.ErrResultUnknown, ctx.Err())
		}
	}
	return ok, rev, err
}

func TestGuardedVelocityCancelAfterDispatchReplaysOnlyReceipt(t *testing.T) {
	ctx, shutdown := context.WithTimeout(context.Background(), 3*time.Second)
	defer shutdown()
	client, cancel := context.WithCancel(ctx)
	defer cancel()
	kv := &guardedVelocityDelayedAckKV{
		velocityRouteKV: &velocityRouteKV{Memory: authoritykv.NewMemory()},
		applied:         make(chan struct{}), release: make(chan struct{}),
	}
	node := newTickFixture(t, kv)
	node.guardedVelocity = newGuardedVelocityQueue()
	player := seedGuardedVelocityPlayer(t, ctx, node)
	request := guardedVelocityTestRequest(t, client, player, "canceled-after-commit", 4)
	kv.block.Store(true)
	go node.runGuardedVelocity(ctx)
	defer func() {
		closeUnlessClosed(kv.release)
		shutdown()
		<-node.guardedVelocity.done
	}()
	first := make(chan error, 1)
	go func() {
		_, err := node.submitGuardedVelocity(client, request.op.Command, request.op.Key, request.op.Condition)
		first <- err
	}()
	select {
	case <-kv.applied:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case err := <-first:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, authoritykv.ErrResultUnknown) {
			t.Fatalf("cancellation after dispatch lost ambiguity: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(kv.release)
	owner, err := node.submitGuardedVelocity(ctx, request.op.Command, request.op.Key, request.op.Condition)
	if err != nil || owner != player.Authority {
		t.Fatalf("original request ID did not recover the committed receipt: %+v %v", owner, err)
	}
	row := readTickMover(t, node, player.State.ID)
	if kv.writes.Load() != 1 || row.State.Version != player.State.Version+1 || row.State.Velocity != request.op.Command.Vector {
		t.Fatalf("receipt replay introduced another write: %+v, attempts=%d", row, kv.writes.Load())
	}
}

func TestGuardedVelocityHTTPUsesEnabledQueue(t *testing.T) {
	for _, tc := range []struct {
		name        string
		dualIngress bool
	}{
		{"direct-owner", true},
		{"single-ingress-relay", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &velocityRouteKV{Memory: authoritykv.NewMemory()}
			game, player, fixture := durableMMOInputFixtureMode(t, ctx, kv,
				velocityInputMode{dualIngress: tc.dualIngress, ownerHint: true, guarded: true})
			node := fixture.nodes[1]
			node.guardedVelocity = newGuardedVelocityQueue()
			go node.runGuardedVelocity(ctx)
			defer func() {
				cancel()
				<-node.guardedVelocity.done
			}()
			input := profile.InputRequest{ID: "queued-http-input", Velocity: foundation.Vec2{X: 5}}
			if err := game.Input(ctx, player, input); err != nil {
				t.Fatal(err)
			}
			if row := readTickMover(t, node, player); row.State.Velocity != input.Velocity || node.guardedVelocity.singles.Load() != 1 {
				t.Fatalf("guarded HTTP command did not go through the authoritative queue: %+v", row.State)
			}
			// An ingress which already owns the entity uses the same queue on
			// its routed path. Retrying that request reads its committed receipt.
			request := mesh.GuardedVelocityRequest{
				CommandRequest: mesh.CommandRequest{ID: "queued-local-relay", Command: entity.Command{
					Target: player, Kind: entity.SetVelocity, Vector: input.Velocity,
				}},
				Condition: entity.PublicUintCondition{Kind: mmo.KindPlayer, Key: mmo.HealthKey, NonZero: true},
			}
			writes := kv.writes.Load()
			var owner mesh.Authority
			for range 2 {
				if err := mesh.Call(ctx, node.http, node.member.Endpoint, mesh.RoutedGuardedVelocityPath, node.config.Secret, request, &owner); err != nil {
					t.Fatal(err)
				}
			}
			if owner.Entity != player || node.guardedVelocity.singles.Load() != 3 || kv.writes.Load() != writes+1 {
				t.Fatalf("guarded local relay did not dispatch and replay through the same queue: %+v", owner)
			}
		})
	}
}
