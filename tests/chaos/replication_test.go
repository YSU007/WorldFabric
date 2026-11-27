package chaos_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/internal/meshnode"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestMeshReplicaWireFaults(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -20, Y: -10}, Max: foundation.Vec2{X: 20, Y: 10}}
	config := mesh.Config{
		World: "wire-faults", Space: "test", Bounds: bounds,
		Assignments: []mesh.Assignment{
			{Cell: "west", Node: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: 10}}},
			{Cell: "east", Node: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: -10}, Max: bounds.Max}},
		},
		Secret: "local-test-internal", ClientToken: "local-test-client",
		ChunkSize: 4, IndexSize: 2, TickInterval: time.Second,
		EventLimit: 32, HistoryLimit: 16, CacheLimit: 8, CacheMaxAge: time.Nanosecond,
	}
	directory, err := meshdir.New(config.Assignments, config.Secret)
	if err != nil {
		t.Fatal(err)
	}
	control := httptest.NewServer(directory)
	defer control.Close()
	wire := new(replicaWire)
	west, _ := startWireNode(t, ctx, config, "west", control.URL, nil)
	east, endpoint := startWireNode(t, ctx, config, "east", control.URL, wire)

	auth, err := east.Spawn(ctx, entity.Spec{
		Kind: "unit", Position: foundation.Vec2{X: 5},
		Components: map[string]entity.Component{
			"banner": {Public: true, Data: []byte("red")},
			"hidden": {Data: []byte("authority-only")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	read := func(x float64, want foundation.Version) entity.View {
		t.Helper()
		views, err := west.Query(ctx, bounds)
		if err != nil || len(views) != 1 || views[0].ID != auth.Entity ||
			views[0].Position != (foundation.Vec2{X: x}) || (want != 0 && views[0].Version != want) {
			t.Fatalf("expected one latest ghost at %g (version %d): views=%+v error=%v", x, want, views, err)
		}
		view := views[0]
		if string(view.Components["banner"]) != "red" || len(view.Components) != 1 {
			t.Fatalf("public replication fields: %+v", view.Components)
		}
		return view
	}
	move := func(x float64) {
		t.Helper()
		if err := west.Apply(ctx, entity.Command{
			Target: auth.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: x},
		}); err != nil {
			t.Fatal(err)
		}
	}
	requireInvalid := func(label string, frame mesh.ReplicaFrame) {
		t.Helper()
		wire.inject(func(w http.ResponseWriter, _ *http.Request) { mesh.WriteJSON(w, http.StatusOK, frame) })
		views, err := west.Query(ctx, bounds)
		if wire.next.Load() != nil || len(views) != 0 || !errors.Is(err, meshreplica.ErrInvalidFrame) {
			t.Fatalf("%s: expected injected frame to be discarded, views=%+v error=%v", label, views, err)
		}
	}

	original := read(5, 0)
	snapshot := wire.last(t)
	if !snapshot.Reset {
		t.Fatal("first query must establish a snapshot")
	}
	move(6)
	read(6, original.Version+1)
	delta := wire.last(t)
	if delta.Reset || delta.Base != snapshot.Sequence || delta.Sequence <= delta.Base {
		t.Fatalf("move did not generate a delta: %+v", delta)
	}
	requireInvalid("duplicate delta", delta)
	read(6, original.Version+1)
	if !wire.last(t).Reset {
		t.Fatal("invalid baseline must trigger a full resync")
	}

	move(7)
	read(7, original.Version+2)
	requireInvalid("reordered earlier snapshot", snapshot)
	read(7, original.Version+2)
	if !wire.last(t).Reset {
		t.Fatal("stale snapshot must trigger a full resync")
	}

	move(8)
	dropped := make(chan error, 1)
	wire.inject(func(w http.ResponseWriter, _ *http.Request) {
		connection, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			err = connection.Close()
		}
		dropped <- err
	})
	if views, err := west.Query(ctx, bounds); len(views) != 0 || !errors.Is(err, meshnode.ErrPeerUnavailable) {
		t.Fatalf("dropped reply returned state: views=%+v error=%v", views, err)
	}
	select {
	case err := <-dropped:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("wire did not drop the reply")
	}
	read(8, original.Version+3)

	move(9)
	releaseDelay := make(chan struct{})
	defer close(releaseDelay)
	delayStarted := make(chan struct{})
	wire.inject(func(_ http.ResponseWriter, request *http.Request) {
		close(delayStarted)
		select {
		case <-request.Context().Done():
		case <-releaseDelay:
		}
	})
	deadline, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	views, err := west.Query(deadline, bounds)
	stop()
	select {
	case <-delayStarted:
	default:
		t.Fatal("wire did not delay a replica request")
	}
	if len(views) != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("delayed reply exceeded a caller deadline: views=%+v error=%v", views, err)
	}
	read(9, original.Version+4)

	stale := auth
	stale.Incarnation = "previous-instance"
	err = mesh.Call(ctx, mesh.NewHTTPClient(), endpoint, "/internal/v1/apply", config.Secret, mesh.RoutedCommand{
		Authority: stale,
		Command: entity.Command{
			Target: auth.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 10},
		},
	}, nil)
	var response *mesh.HTTPError
	if !errors.As(err, &response) || response.Status != http.StatusConflict {
		t.Fatalf("stale authority write was not fenced: %v", err)
	}
	read(9, original.Version+4)
	real, err := east.Query(ctx, bounds)
	if err != nil || len(real) != 1 || real[0].ID != auth.Entity || real[0].Position.X != 9 ||
		real[0].Version != original.Version+4 {
		t.Fatalf("replication faults affected real state: %+v, %v", real, err)
	}
}

const replicaPath = "/internal/v1/replica"

type replicaWire struct {
	next  atomic.Pointer[http.HandlerFunc]
	frame atomic.Pointer[mesh.ReplicaFrame]
}

func (p *replicaWire) inject(fault http.HandlerFunc) {
	p.next.Store(&fault)
}

func (p *replicaWire) last(t *testing.T) mesh.ReplicaFrame {
	t.Helper()
	frame := p.frame.Load()
	if frame == nil {
		t.Fatal("node did not send a replica frame over loopback")
	}
	return *frame
}

func (p *replicaWire) wrap(upstream http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path != replicaPath {
			upstream.ServeHTTP(w, request)
			return
		}
		if fault := p.next.Swap(nil); fault != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(request.Body, mesh.MaxBody))
			(*fault)(w, request)
			return
		}
		recorder := httptest.NewRecorder()
		upstream.ServeHTTP(recorder, request)
		if recorder.Code == http.StatusOK {
			var frame mesh.ReplicaFrame
			if json.Unmarshal(recorder.Body.Bytes(), &frame) == nil {
				p.frame.Store(&frame)
			}
		}
		for key, values := range recorder.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(recorder.Code)
		_, _ = w.Write(recorder.Body.Bytes())
	})
}

func startWireNode(t *testing.T, ctx context.Context, config mesh.Config, id foundation.NodeID,
	directory string, wire *replicaWire,
) (*meshnode.Node, string) {
	t.Helper()
	server := httptest.NewUnstartedServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	endpoint := "http://" + server.Listener.Addr().String()
	node, err := meshnode.New(ctx, config, id, endpoint, directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := node.Handler()
	if wire != nil {
		handler = wire.wrap(handler)
	}
	server.Config.Handler = handler
	server.Start()
	return node, endpoint
}
