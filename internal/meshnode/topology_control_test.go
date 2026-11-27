package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const geometryControlNamespace = "geometry-control-test"

func TestTopologyControlRequiresAdmin(t *testing.T) {
	ctx := context.Background()
	n := &Node{config: mesh.Config{AdminToken: "control-admin", ClientToken: "control-client"}}
	mux := http.NewServeMux()
	n.topologyHandlers(mux)
	for _, tc := range []struct {
		name, method, path, token string
		body                      any
		status                    int
	}{
		{"client progress denied", http.MethodGet, mesh.TopologyProgressPath, n.config.ClientToken, nil, http.StatusUnauthorized},
		{"client cancel denied", http.MethodPost, mesh.TopologyCancelPath, n.config.ClientToken, mesh.TopologyCancelRequest{ID: "split"}, http.StatusUnauthorized},
		{"admin progress requires store", http.MethodGet, mesh.TopologyProgressPath, n.config.AdminToken, nil, http.StatusNotImplemented},
		{"admin cancel requires store", http.MethodPost, mesh.TopologyCancelPath, n.config.AdminToken, mesh.TopologyCancelRequest{ID: "split"}, http.StatusNotImplemented},
		{"cancel requires change ID", http.MethodPost, mesh.TopologyCancelPath, n.config.AdminToken, mesh.TopologyCancelRequest{}, http.StatusBadRequest},
		{"cancel rejects unknown JSON fields", http.MethodPost, mesh.TopologyCancelPath, n.config.AdminToken, map[string]string{"id": "split", "other": "unused"}, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := topologyControlRequest(t, ctx, mux, tc.method, tc.path, tc.token, tc.body)
			if response.Code != tc.status {
				t.Fatalf("control status = %d, want %d, body = %s", response.Code, tc.status, response.Body)
			}
		})
	}
}

func TestTopologyControlProgressAndCancel(t *testing.T) {
	ctx := context.Background()
	n, kv, plan, _ := topologyControlFixture(t)
	mux := http.NewServeMux()
	n.topologyHandlers(mux)
	token := n.config.AdminToken
	missing := topologyControlRequest(t, ctx, mux, http.MethodGet, mesh.TopologyProgressPath, token, nil)
	requireTopologyControlError(t, missing, http.StatusNotFound, "topology_change_not_found")
	cancelRequest := mesh.TopologyCancelRequest{ID: plan.ID}
	noCancel := topologyControlRequest(t, ctx, mux, http.MethodPost, mesh.TopologyCancelPath, token, cancelRequest)
	requireTopologyControlError(t, noCancel, http.StatusNotFound, "topology_change_not_found")

	beginInterruptedTopologyChange(t, mux, token, kv, plan)
	response := topologyControlRequest(t, ctx, mux, http.MethodGet, mesh.TopologyProgressPath, token, nil)
	var progress mesh.TopologyProgress
	if err := json.Unmarshal(response.Body.Bytes(), &progress); response.Code != http.StatusOK || err != nil ||
		progress.ID != plan.ID || progress.ExpectedVersion != plan.ExpectedVersion ||
		progress.Phase == "" || progress.Processed != 0 || progress.StartedAt.IsZero() {
		t.Fatalf("unexpected active progress = %d %+v %v", response.Code, progress, err)
	}
	wrong := topologyControlRequest(t, ctx, mux, http.MethodPost, mesh.TopologyCancelPath, token, mesh.TopologyCancelRequest{ID: "other"})
	if wrong.Code != http.StatusNotFound && wrong.Code != http.StatusConflict {
		t.Fatalf("mismatched change ID accepted: %d %s", wrong.Code, wrong.Body)
	}
	for range 2 {
		response := topologyControlRequest(t, ctx, mux, http.MethodPost, mesh.TopologyCancelPath, token, cancelRequest)
		if response.Code != http.StatusOK {
			t.Fatalf("cancel and repeat must succeed: %d %s", response.Code, response.Body)
		}
	}
	missing = topologyControlRequest(t, ctx, mux, http.MethodGet, mesh.TopologyProgressPath, token, nil)
	requireTopologyControlError(t, missing, http.StatusNotFound, "topology_change_not_found")
	replay := topologyControlRequest(t, ctx, mux, http.MethodPost, "/v3/topology", token, plan)
	requireTopologyControlError(t, replay, http.StatusConflict, "topology_change_canceled")
	topology, err := n.store.Topology(ctx)
	if err != nil || topology.Version != plan.ExpectedVersion {
		t.Fatalf("canceled plan changed public topology: %+v, %v", topology, err)
	}
}

func TestTopologyControlResumesAfterAdminRequestEnds(t *testing.T) {
	n, kv, plan, original := topologyControlFixture(t)
	mux := http.NewServeMux()
	n.topologyHandlers(mux)
	beginInterruptedTopologyChange(t, mux, n.config.AdminToken, kv, plan)

	reopened, err := authority.New(kv, geometryControlNamespace)
	if err != nil {
		t.Fatal(err)
	}
	restarted := Node{
		store: reopened, member: mesh.Member{Node: "new-controller"},
		config: mesh.Config{TickInterval: time.Hour},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	stopped := make(chan error, 1)
	go func() { stopped <- restarted.Run(ctx) }()
	defer func() {
		cancel()
		<-stopped
	}()
	select {
	case topology := <-kv.published:
		if topology.Version != plan.ExpectedVersion+1 || topology.ChangeID != plan.ID {
			t.Fatalf("resumption published unexpected topology: %+v", topology)
		}
	case <-ctx.Done():
		t.Fatal("a fresh controller did not resume the persisted topology change")
	}
	next, err := reopened.Get(ctx, original.Authority.Entity)
	if err != nil || next.Authority.Node != "east" || next.Authority.Epoch != original.Authority.Epoch+1 ||
		next.Fencing == original.Fencing || next.State.ViewVersion != original.State.ViewVersion ||
		next.State.Position != original.State.Position {
		t.Fatalf("resumed topology did not preserve and reassign entity: %+v, %v", next, err)
	}
	if _, err := reopened.TopologyProgress(ctx); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("completed plan stayed active: %v", err)
	}
}

func topologyControlRequest(t *testing.T, ctx context.Context, handler http.Handler,
	method, path, token string, payload any,
) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	if payload != nil {
		if err := json.NewEncoder(&body).Encode(payload); err != nil {
			t.Fatal(err)
		}
	}
	request := httptest.NewRequestWithContext(ctx, method, path, &body)
	request.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func requireTopologyControlError(t *testing.T, response *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var out mesh.HTTPError
	if err := json.Unmarshal(response.Body.Bytes(), &out); response.Code != status || err != nil || out.Code != code {
		t.Fatalf("got %d %s, want %d %s", response.Code, response.Body, status, code)
	}
}

func beginInterruptedTopologyChange(t *testing.T, handler http.Handler, token string, kv *topologyControlKV, plan mesh.TopologyPlan) {
	t.Helper()
	requestContext, cancel := context.WithCancel(context.Background())
	defer cancel()
	kv.interrupt = cancel
	response := topologyControlRequest(t, requestContext, handler, http.MethodPost, "/v3/topology", token, plan)
	if kv.interrupt != nil || !errors.Is(requestContext.Err(), context.Canceled) || response.Code == http.StatusOK {
		t.Fatalf("admin request did not stop after durable reservation: %d %s", response.Code, response.Body)
	}
}

func topologyControlFixture(t *testing.T) (*Node, *topologyControlKV, mesh.TopologyPlan, authority.Record) {
	t.Helper()
	ctx := context.Background()
	kv := &topologyControlKV{Memory: authoritykv.NewMemory(), published: make(chan mesh.Topology, 1)}
	store, err := authority.New(kv, geometryControlNamespace)
	if err != nil {
		t.Fatal(err)
	}
	source := mesh.Member{Node: "west", Cell: "west", Incarnation: "west-1", Endpoint: "http://localhost:8081"}
	target := mesh.Member{Node: "east", Cell: "east", Incarnation: "east-1", Endpoint: "http://localhost:8082"}
	for _, member := range []mesh.Member{source, target} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -5}, Max: foundation.Vec2{X: 10, Y: 5}}
	assignments := []mesh.Assignment{{Node: source.Node, Cell: source.Cell, Bounds: bounds}}
	initial, err := store.EnsureTopology(ctx, bounds, assignments)
	if err != nil {
		t.Fatal(err)
	}
	n := &Node{store: store, member: source, config: mesh.Config{
		Bounds: bounds, Assignments: assignments, Standby: []mesh.Standby{{Node: target.Node, Cell: target.Cell}},
		AdminToken: "control-admin", ClientToken: "control-client",
	}}
	record, err := store.Create(ctx, n.identity(), entity.Spec{Kind: "mover", Position: foundation.Vec2{X: 2}})
	if err != nil {
		t.Fatal(err)
	}
	plan := mesh.TopologyPlan{ID: "durable-split", ExpectedVersion: initial.Version, Staged: true, Assignments: []mesh.Assignment{
		{Node: source.Node, Cell: source.Cell, Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
		{Node: target.Node, Cell: target.Cell, Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
	}}
	return n, kv, plan, record
}

type topologyControlKV struct {
	*authoritykv.Memory
	interrupt context.CancelFunc
	published chan mesh.Topology
}

func (kv *topologyControlKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	ok, _, err := kv.TransactRevision(ctx, checks, writes)
	return ok, err
}

func (kv *topologyControlKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, revision, err := kv.Memory.TransactRevision(ctx, checks, writes)
	if err != nil || !ok {
		return ok, revision, err
	}
	for _, write := range writes {
		if !strings.HasSuffix(write.Key, "/topology") {
			continue
		}
		var topology mesh.Topology
		if err := json.Unmarshal(write.Data, &topology); err != nil {
			continue
		}
		if topology.Version == 1 && kv.interrupt != nil {
			interrupt := kv.interrupt
			kv.interrupt = nil
			interrupt()
		}
		if topology.Version > 1 {
			select {
			case kv.published <- topology:
			default:
			}
		}
	}
	return ok, revision, nil
}
