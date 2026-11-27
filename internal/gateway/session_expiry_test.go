package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

type expiryTestGame struct {
	fakeGame
	leave func(context.Context, foundation.EntityID) error
}

func (g *expiryTestGame) Leave(ctx context.Context, actor foundation.EntityID) error {
	return g.leave(ctx, actor)
}

type idleTestClock struct {
	ticks atomic.Int64
}

func (c *idleTestClock) now() time.Time { return time.Unix(10, c.ticks.Load()) }

func newIdleGateway(t *testing.T, game *expiryTestGame, ttl time.Duration) (*Gateway, *idleTestClock) {
	t.Helper()
	g, err := New(game, Config{JoinToken: joinSecret, MaxSessions: 1, IdleTTL: ttl})
	if err != nil {
		t.Fatal(err)
	}
	clock := &idleTestClock{}
	g.now = clock.now
	return g, clock
}

type lostResponse struct {
	*httptest.ResponseRecorder
	wrote bool
}

func (w *lostResponse) Write([]byte) (int, error) {
	w.wrote = true
	return 0, io.ErrClosedPipe
}

func TestIdleExpiryReclaimsJoinWithLostResponse(t *testing.T) {
	const ttl = time.Second
	game := &expiryTestGame{}
	g, clock := newIdleGateway(t, game, ttl)
	var removed []foundation.EntityID
	game.leave = func(_ context.Context, actor foundation.EntityID) error {
		removed = append(removed, actor)
		return nil
	}

	r := httptest.NewRequest(http.MethodPost, "/v1/join", strings.NewReader(`{"name":"lost"}`))
	r.Header.Set("Authorization", "Bearer "+joinSecret)
	lost := &lostResponse{ResponseRecorder: httptest.NewRecorder()}
	g.ServeHTTP(lost, r)
	if !lost.wrote || lost.Body.Len() != 0 || game.joinCount() != 1 || g.SessionCount() != 1 {
		t.Fatal("expected a spawned session and an undelivered response")
	}
	assertStatus(t, request(g, "/v1/join", joinSecret, `{"name":"blocked"}`), http.StatusTooManyRequests)

	clock.ticks.Add(int64(ttl - time.Nanosecond))
	g.expireIdle(context.Background())
	if len(removed) != 0 || g.SessionCount() != 1 {
		t.Fatal("live session was removed before its deadline")
	}
	clock.ticks.Add(1)
	g.expireIdle(context.Background())
	if len(removed) != 1 || removed[0] != 1 || g.SessionCount() != 0 {
		t.Fatalf("orphan was not reclaimed: removed = %v, sessions = %d", removed, g.SessionCount())
	}
	replacement := joinPlayer(t, g)
	if replacement.Entity == removed[0] {
		t.Fatal("replacement reused the old actor")
	}
}

func TestExpiredTokenStaysClosedUntilFencedLeaveCanBeConfirmed(t *testing.T) {
	const ttl = time.Second
	game := &expiryTestGame{}
	g, clock := newIdleGateway(t, game, ttl)
	first := joinPlayer(t, g)
	calls := 0
	game.leave = func(ctx context.Context, actor foundation.EntityID) error {
		calls++
		if actor != first.Entity {
			t.Fatalf("cleanup used actor %d, want %d", actor, first.Entity)
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > sessionCleanupTimeout {
			t.Fatalf("cleanup request lacked a short deadline: %v %v", deadline, ok)
		}
		if !g.mu.TryLock() {
			t.Fatal("cleanup held the session map lock during Leave")
		}
		g.mu.Unlock()
		assertStatus(t, request(g, "/v1/observe", first.Token, `{}`), http.StatusUnauthorized)
		assertStatus(t, request(g, "/v1/leave", first.Token, ""), http.StatusUnauthorized)
		if calls == 1 {
			return context.DeadlineExceeded // The previous Leave outcome is unknown.
		}
		return entity.ErrNotFound // The same actor no longer exists at current authority.
	}

	clock.ticks.Add(int64(ttl))
	g.expireIdle(context.Background())
	if calls != 1 || g.SessionCount() != 1 {
		t.Fatalf("failed cleanup released capacity: calls = %d, sessions = %d", calls, g.SessionCount())
	}
	assertStatus(t, request(g, "/v1/input", first.Token, `{"id":"expired"}`), http.StatusUnauthorized)
	assertStatus(t, request(g, "/v1/join", joinSecret, `{"name":"too-early"}`), http.StatusTooManyRequests)
	g.expireIdle(context.Background())
	if calls != 1 {
		t.Fatalf("cleanup ignored retry backoff: %d calls", calls)
	}

	clock.ticks.Add(int64(sessionRetryDelay))
	g.expireIdle(context.Background())
	if calls != 2 || g.SessionCount() != 0 || len(game.calls()) != 0 {
		t.Fatalf("cleanup or token state was inconsistent: %d cleanup calls, %d sessions, inputs %v",
			calls, g.SessionCount(), game.calls())
	}
	second := joinPlayer(t, g)
	if first.Token == second.Token {
		t.Fatal("replacement got the retired token")
	}
	assertStatus(t, request(g, "/v1/input", first.Token, `{"id":"expired"}`), http.StatusUnauthorized)
	assertStatus(t, request(g, "/v1/input", second.Token, `{"id":"active"}`), http.StatusOK)
}

func TestIdleExpiryWaitsForActiveRequestAndUsesItsCompletionTime(t *testing.T) {
	const ttl = time.Second
	game := &expiryTestGame{fakeGame: fakeGame{entered: make(chan struct{}), release: make(chan struct{})}}
	g, clock := newIdleGateway(t, game, ttl)
	deletions := 0
	game.leave = func(context.Context, foundation.EntityID) error {
		deletions++
		return nil
	}
	first := joinPlayer(t, g)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- request(g, "/v1/input", first.Token, `{"id":"running"}`)
	}()
	select {
	case <-game.entered:
	case <-time.After(3 * time.Second):
		close(game.release)
		t.Fatal("input did not reach game")
	}

	clock.ticks.Add(int64(2 * ttl))
	g.expireIdle(context.Background())
	close(game.release)
	assertStatus(t, <-done, http.StatusOK)
	g.expireIdle(context.Background())
	if deletions != 0 || g.SessionCount() != 1 {
		t.Fatal("expired a request in flight or ignored its completion")
	}

	clock.ticks.Add(int64(ttl))
	g.expireIdle(context.Background())
	if deletions != 1 || g.SessionCount() != 0 {
		t.Fatal("released request never expired")
	}
}

func TestDefaultSessionsRemainValidUntilExplicitLeave(t *testing.T) {
	game := &expiryTestGame{}
	g, clock := newIdleGateway(t, game, 0)
	deletions := 0
	game.leave = func(context.Context, foundation.EntityID) error {
		deletions++
		return nil
	}
	first := joinPlayer(t, g)
	clock.ticks.Add(int64(24 * time.Hour))
	g.expireIdle(context.Background())
	assertStatus(t, request(g, "/v1/input", first.Token, `{"id":"still-valid"}`), http.StatusOK)
	assertStatus(t, request(g, "/v1/leave", first.Token, ""), http.StatusOK)
	if deletions != 1 || g.SessionCount() != 0 {
		t.Fatal("zero-value configuration changed explicit Leave")
	}
}

func TestIdleExpiryStopsWithGatewayContext(t *testing.T) {
	game := &expiryTestGame{}
	g, clock := newIdleGateway(t, game, time.Millisecond)
	first := joinPlayer(t, g)
	clock.ticks.Add(int64(time.Millisecond))
	attempt := make(chan context.Context, 1)
	game.leave = func(ctx context.Context, _ foundation.EntityID) error {
		attempt <- ctx
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.RunSessionExpiry(ctx)
	}()
	var active context.Context
	select {
	case active = <-attempt:
	case <-time.After(3 * time.Second):
		t.Fatal("session expiry did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("session expiry did not stop")
	}
	if active.Err() != context.Canceled || g.SessionCount() != 1 {
		t.Fatalf("cancel released capacity or failed to reach the cleanup request: %v", active.Err())
	}
	assertStatus(t, request(g, "/v1/input", first.Token, `{"id":"expired"}`), http.StatusUnauthorized)
}
