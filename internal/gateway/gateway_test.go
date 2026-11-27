package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
)

const joinSecret = "example-gateway-join-token"

func TestSessionBindsActorAcrossRouteChange(t *testing.T) {
	game := &fakeGame{node: "west"}
	g := setupGateway(t, game, Config{MaxSessions: 2})
	assertStatus(t, request(g, "/v1/join", "wrong", `{"name":"player"}`), http.StatusUnauthorized)
	first := joinPlayer(t, g)
	second := joinPlayer(t, g)
	if first.Token == second.Token || first.Entity == second.Entity {
		t.Fatal("session identities were not independent")
	}
	assertStatus(t, request(g, "/v1/input", joinSecret, `{"id":"spoof","velocity":{"x":5}}`), http.StatusUnauthorized)
	assertStatus(t, request(g, "/v1/input", first.Token, `{"id":"spoof","entity":2,"velocity":{"x":5}}`), http.StatusBadRequest)
	assertStatus(t, request(g, "/v1/input", first.Token, `{"id":"before","velocity":{"x":5}}`), http.StatusOK)
	game.setOwner("east")
	assertStatus(t, request(g, "/v1/input", first.Token, `{"id":"after","velocity":{"x":6}}`), http.StatusOK)
	strike, err := json.Marshal(profile.StrikeRequest{ID: "attack", Target: second.Entity})
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, request(g, "/v1/strike", first.Token, string(strike)), http.StatusOK)

	calls := game.calls()
	expected := []gameCall{
		{"input", "west", first.Entity, 0, "before"},
		{"input", "east", first.Entity, 0, "after"},
		{"strike", "east", first.Entity, second.Entity, "attack"},
	}
	if !reflect.DeepEqual(calls, expected) {
		t.Fatalf("routes after moving authority = %+v, want %+v", calls, expected)
	}

	assertStatus(t, request(g, "/v1/leave", first.Token, ""), http.StatusOK)
	assertStatus(t, request(g, "/v1/input", first.Token, `{"id":"expired"}`), http.StatusUnauthorized)
	assertStatus(t, request(g, "/v1/input", second.Token, `{"id":"other-player"}`), http.StatusOK)
}

func TestObservationRetriesReliableFramesAndReplacesPositions(t *testing.T) {
	game := &fakeGame{}
	g := setupGateway(t, game, Config{})
	session := joinPlayer(t, g)
	first := view(1, 1, 1, "initial")
	game.setViews(view(2, 1, 2, "other"), first)
	reset := observePlayer(t, g, session.Token, ObserveRequest{Ack: 0})
	if reset.Reliable == nil || !reset.Reliable.Reset || reset.Reliable.Sequence != 1 ||
		len(reset.Reliable.Changes) != 2 || reset.Reliable.Changes[0].Entity != 1 ||
		reset.Reliable.Changes[0].Kind != interest.Enter || reset.Reliable.Changes[1].Entity != 2 {
		t.Fatalf("first reliable reset = %+v", reset.Reliable)
	}
	if reset.PositionSequence != 1 || len(reset.Positions) != 2 {
		t.Fatalf("first positions = %+v", reset)
	}

	// The backend may reuse its projection bytes after the call returns.
	first.Components["label"][0] = 'x'
	game.setViews(view(1, 2, 3, "updated"), view(2, 1, 2, "other"))
	retry := observePlayer(t, g, session.Token, ObserveRequest{Ack: 0})
	if !reflect.DeepEqual(retry.Reliable, reset.Reliable) || string(retry.Reliable.Changes[0].State.Components["label"]) != "initial" {
		t.Fatalf("reliable retransmission changed: initial=%+v retry=%+v", reset.Reliable, retry.Reliable)
	}
	if retry.PositionSequence <= reset.PositionSequence || retry.Positions[0].Position.X != 3 || retry.Positions[0].Version != 2 {
		t.Fatalf("reliable retry did not carry newer position: %+v", retry)
	}

	update := observePlayer(t, g, session.Token, ObserveRequest{Ack: reset.Reliable.Sequence})
	assertReliable(t, update, 2, 1, interest.Update, "updated")
	game.setViews(view(1, 3, 4, "updated"), view(2, 1, 2, "other"), view(3, 1, 3, "new"))
	unacked := observePlayer(t, g, session.Token, ObserveRequest{Ack: reset.Reliable.Sequence})
	if !reflect.DeepEqual(update.Reliable, unacked.Reliable) || len(unacked.Positions) != 2 || unacked.Positions[0].Position.X != 4 {
		t.Fatalf("position for unannounced entity or rewritten reliable delta: %+v", unacked)
	}
	if previous := game.previous(); len(previous) != 2 {
		t.Fatalf("profile did not receive observed membership for hysteresis: %v", previous)
	}

	game.setViews(view(1, 4, 5, "updated"), view(3, 1, 3, "new"))
	membership := observePlayer(t, g, session.Token, ObserveRequest{Ack: update.Reliable.Sequence})
	if membership.Reliable == nil || membership.Reliable.Sequence != 3 || len(membership.Reliable.Changes) != 2 ||
		membership.Reliable.Changes[0].Kind != interest.Leave || membership.Reliable.Changes[0].Entity != 2 ||
		membership.Reliable.Changes[1].Kind != interest.Enter || membership.Reliable.Changes[1].Entity != 3 {
		t.Fatalf("membership delta = %+v", membership.Reliable)
	}
	latest := observePlayer(t, g, session.Token, ObserveRequest{Ack: membership.Reliable.Sequence})
	if latest.Reliable != nil || latest.PositionSequence <= membership.PositionSequence || latest.Positions[0].Position.X != 5 {
		t.Fatalf("pure position response = %+v", latest)
	}
	bad := request(g, "/v1/observe", session.Token, `{"ack":99}`)
	assertStatus(t, bad, http.StatusConflict)
	if !strings.Contains(bad.Body.String(), "resync_required") {
		t.Fatalf("bad ACK response = %s", bad.Body)
	}
	snapshot := observePlayer(t, g, session.Token, ObserveRequest{Resync: true})
	if snapshot.Reliable == nil || !snapshot.Reliable.Reset || snapshot.Reliable.Sequence <= membership.Reliable.Sequence {
		t.Fatalf("explicit resync = %+v", snapshot)
	}
}

func TestPendingProjectionRevocationReplacesReset(t *testing.T) {
	game := &fakeGame{}
	g := setupGateway(t, game, Config{})
	session := joinPlayer(t, g)
	first := view(1, 1, 1, "visible")
	first.Components["revocable"] = []byte("removed")
	game.setViews(first, view(2, 1, 2, "second"))
	old := observePlayer(t, g, session.Token, ObserveRequest{})

	game.setViews(view(1, 2, 1, "visible"))
	response := request(g, "/v1/observe", session.Token, `{"ack":0}`)
	assertStatus(t, response, http.StatusOK)
	if bytes.Contains(response.Body.Bytes(), []byte("revocable")) {
		t.Fatal("revoked field was retransmitted")
	}
	latest := decodeResponse[ObserveResponse](t, response)
	assertReliable(t, latest, old.Reliable.Sequence+1, 1, interest.Enter, "visible")
	if !latest.Reliable.Reset || len(latest.Positions) != 1 || latest.Positions[0].Entity != 1 {
		t.Fatalf("replacement reset includes removed entities: %+v", latest)
	}
	if !bytes.Contains(response.Body.Bytes(), []byte(`"position":{"x":1,"y":0}`)) {
		t.Fatalf("position did not use snake_case fields: %s", response.Body)
	}
}

func TestGatewayLimitsAndSafeFailures(t *testing.T) {
	game := &fakeGame{}
	g := setupGateway(t, game, Config{MaxSessions: 1, MaxEntities: 1, MaxFrameBytes: 512})
	session := joinPlayer(t, g)
	assertStatus(t, request(g, "/v1/join", joinSecret, `{"name":"extra"}`), http.StatusTooManyRequests)
	if game.joinCount() != 1 {
		t.Fatal("extra session spawned an unmanaged player")
	}
	big := `{"id":"` + strings.Repeat("x", maxRequestBytes) + `"}`
	assertStatus(t, request(g, "/v1/input", session.Token, big), http.StatusRequestEntityTooLarge)
	if len(game.calls()) != 0 {
		t.Fatal("oversized body reached the runtime")
	}

	game.setViews(view(1, 1, 1, ""), view(2, 1, 2, ""))
	assertStatus(t, request(g, "/v1/observe", session.Token, "{}"), http.StatusTooManyRequests)
	game.setViews(view(1, 1, 1, strings.Repeat("x", 512)))
	assertStatus(t, request(g, "/v1/observe", session.Token, "{}"), http.StatusTooManyRequests)
	game.setViews(view(1, 2, 1, "small"))
	valid := observePlayer(t, g, session.Token, ObserveRequest{})
	assertReliable(t, valid, 1, 1, interest.Enter, "small")

	game.setViews(view(1, 1, -1, "stale"))
	assertStatus(t, request(g, "/v1/observe", session.Token, "{}"), http.StatusServiceUnavailable)
	game.setViews(view(1, 3, 2, "small"))

	game.mu.Lock()
	game.observeErr = errors.New("peer refused token " + session.Token)
	game.mu.Unlock()
	failed := request(g, "/v1/observe", session.Token, `{"ack":1}`)
	assertStatus(t, failed, http.StatusServiceUnavailable)
	if strings.Contains(failed.Body.String(), session.Token) {
		t.Fatal("gateway exposed the backend error or token")
	}
	game.mu.Lock()
	game.observeErr = nil
	game.mu.Unlock()
	replayed := observePlayer(t, g, session.Token, ObserveRequest{})
	assertReliable(t, replayed, 1, 1, interest.Enter, "small")
	if replayed.Positions[0].Position.X != 2 {
		t.Fatalf("failed observations affected replay order: %+v", replayed)
	}
	assertStatus(t, request(g, "/v1/leave", session.Token, "{}"), http.StatusOK)
	joinPlayer(t, g)
}

func TestGatewayRejectsConcurrentSessionWork(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	game := &fakeGame{entered: entered, release: release}
	g := setupGateway(t, game, Config{})
	session := joinPlayer(t, g)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- request(g, "/v1/input", session.Token, `{"id":"pending"}`)
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("input never entered runtime")
	}
	busy := request(g, "/v1/observe", session.Token, "{}")
	close(release)
	assertStatus(t, busy, http.StatusTooManyRequests)
	assertStatus(t, <-done, http.StatusOK)
	assertStatus(t, request(g, "/v1/observe", session.Token, "{}"), http.StatusOK)
}

func setupGateway(t *testing.T, game *fakeGame, config Config) *Gateway {
	t.Helper()
	config.JoinToken = joinSecret
	g, err := New(game, config)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func request(g *Gateway, path, token, payload string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload))
	r.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	g.ServeHTTP(response, r)
	return response
}

func assertStatus(t *testing.T, response *httptest.ResponseRecorder, status int) {
	t.Helper()
	if response.Code != status {
		t.Fatalf("HTTP status = %d, want %d, body %s", response.Code, status, response.Body)
	}
	if got := response.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("cache directive = %q", got)
	}
}

func decodeResponse[T any](t *testing.T, response *httptest.ResponseRecorder) T {
	t.Helper()
	var result T
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func joinPlayer(t *testing.T, g *Gateway) JoinResponse {
	t.Helper()
	response := request(g, "/v1/join", joinSecret, `{"name":"player","position":{"x":1,"y":0}}`)
	assertStatus(t, response, http.StatusOK)
	joined := decodeResponse[JoinResponse](t, response)
	if joined.Token == "" || joined.Entity == 0 {
		t.Fatal("Join did not issue a usable identity")
	}
	return joined
}

func observePlayer(t *testing.T, g *Gateway, token string, requestBody ObserveRequest) ObserveResponse {
	t.Helper()
	payload, err := json.Marshal(requestBody)
	if err != nil {
		t.Fatal(err)
	}
	response := request(g, "/v1/observe", token, string(payload))
	assertStatus(t, response, http.StatusOK)
	return decodeResponse[ObserveResponse](t, response)
}

func assertReliable(t *testing.T, response ObserveResponse, sequence uint64, id foundation.EntityID, kind interest.ChangeKind, label string) {
	t.Helper()
	frame := response.Reliable
	if frame == nil || frame.Sequence != sequence || len(frame.Changes) != 1 {
		t.Fatalf("reliable frame = %+v, expected sequence %d and one change", frame, sequence)
	}
	change := frame.Changes[0]
	if change.Entity != id || change.Kind != kind || change.State == nil || string(change.State.Components["label"]) != label {
		t.Fatalf("reliable update = %+v, want %s of %d with %q", change, kind, id, label)
	}
}

func view(id foundation.EntityID, version foundation.Version, x float64, label string) entity.View {
	return entity.View{
		ID: id, Kind: "subject", Version: version, Position: foundation.Vec2{X: x},
		Components: map[string][]byte{"label": []byte(label)},
	}
}

type gameCall struct {
	action, owner string
	actor, target foundation.EntityID
	id            string
}

type fakeGame struct {
	mu         sync.Mutex
	joins      foundation.EntityID
	node       string
	history    []gameCall
	views      []entity.View
	last       map[foundation.EntityID]struct{}
	observeErr error
	entered    chan struct{}
	release    chan struct{}
}

func (g *fakeGame) Join(context.Context, profile.JoinRequest) (foundation.EntityID, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.joins++
	return g.joins, nil
}

func (g *fakeGame) Input(ctx context.Context, actor foundation.EntityID, r profile.InputRequest) error {
	g.mu.Lock()
	g.history = append(g.history, gameCall{"input", g.node, actor, 0, r.ID})
	g.mu.Unlock()
	if g.entered == nil {
		return nil
	}
	close(g.entered)
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *fakeGame) Strike(_ context.Context, actor foundation.EntityID, r profile.StrikeRequest) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.history = append(g.history, gameCall{"strike", g.node, actor, r.Target, r.ID})
	return nil
}

func (g *fakeGame) Observe(_ context.Context, _ foundation.EntityID, previous map[foundation.EntityID]struct{}) ([]entity.View, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.last = previous
	return g.views, g.observeErr
}

func (g *fakeGame) Leave(context.Context, foundation.EntityID) error { return nil }

func (g *fakeGame) setOwner(node string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.node = node
}

func (g *fakeGame) calls() []gameCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]gameCall(nil), g.history...)
}

func (g *fakeGame) joinCount() foundation.EntityID {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.joins
}

func (g *fakeGame) setViews(views ...entity.View) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.views = views
}

func (g *fakeGame) previous() map[foundation.EntityID]struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.last
}
