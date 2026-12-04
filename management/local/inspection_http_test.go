package local_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

type heldSpatialMove struct {
	*spatial.Grid
	entered chan struct{}
	release chan struct{}
}

func (index *heldSpatialMove) Move(id foundation.EntityID, pos foundation.Vec2) error {
	close(index.entered)
	<-index.release
	return index.Grid.Move(id, pos)
}

func TestManagementInspectionHonorsDeadlineDuringRuntimeWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 16, Y: 16}}
	w, err := world.New(world.Config{ID: "timed", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "cell", Bounds: bounds, ChunkSize: 4, IndexSize: 2,
		TickInterval: time.Second, EventLimit: 8,
		IndexFactory: func(foundation.Bounds) (spatial.Index, error) {
			grid, err := spatial.NewGrid(2)
			return &heldSpatialMove{Grid: grid, entered: entered, release: release}, err
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("space")
	id, err := s.Spawn(ctx, entity.Spec{Kind: "held", Position: foundation.Vec2{X: 1, Y: 2}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(w, "timeout-test")
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(v1.Handler(backend))
	defer service.Close()
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	client, err := v1.NewClient(service.URL, service.Client())
	if err != nil {
		t.Fatal(err)
	}
	write := make(chan error, 1)
	go func() {
		write <- s.Apply(ctx, entity.Command{Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: 5, Y: 2}})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("Runtime did not begin its real write")
	}
	q := v1.Query{World: "timed", Space: "space", Bounds: bounds, Limit: 1}
	aborted, stop := context.WithCancel(ctx)
	cancelled := make(chan error, 1)
	go func() {
		_, err := client.Snapshot(aborted, q)
		cancelled <- err
	}()
	stop()
	if err := <-cancelled; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled inspection returned %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		service.URL+v1.Prefix+"/snapshot?world=timed&space=space&bounds=0,0,16,16", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := service.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("management read during held write returned %d", resp.StatusCode)
	}
	select {
	case err := <-write:
		t.Fatalf("inspection released or interrupted the Runtime write: %v", err)
	default:
	}
	unblock()
	if err := <-write; err != nil {
		t.Fatal(err)
	}
	view, err := client.Snapshot(ctx, q)
	if err != nil || len(view.Entities) != 1 || view.Entities[0].ID != id || view.Entities[0].Position.X != 5 {
		t.Fatalf("Runtime did not publish the actual write after the timeout: %+v, %v", view, err)
	}
	for _, suffix := range []string{
		"world=timed&world=other&space=space&bounds=0,0,16,16",
		"world=timed&space=space&space=other&bounds=0,0,16,16",
		"world=timed&space=space",
		"world=timed&space=space&bounds=0,0,16,16&worker=west&worker=east",
		"world=timed&space=space&bounds=0,0,16,16&limit=513",
	} {
		resp, err := service.Client().Get(service.URL + v1.Prefix + "/snapshot?" + suffix)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("invalid query %q returned %d", suffix, resp.StatusCode)
		}
	}
}

func TestStandardManagementQueryRejectsUnboundedCandidateWork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 128, Y: 128}}
	w, err := world.New(world.Config{ID: "dense", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "cell", Bounds: bounds, ChunkSize: 4, IndexSize: 2,
		TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("space")
	for i := range 8_300 {
		position := foundation.Vec2{X: float64(i%100) + 0.25, Y: float64(i/100) + 0.25}
		if _, err := s.Spawn(ctx, entity.Spec{Kind: "indexed", Position: position}); err != nil {
			t.Fatal(err)
		}
	}
	backend, err := local.New(w, "bounds-test")
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(v1.Handler(backend))
	defer service.Close()
	client, err := v1.NewClient(service.URL, service.Client())
	if err != nil {
		t.Fatal(err)
	}
	query := v1.Query{World: "dense", Space: "space", Bounds: bounds, Kind: "no-match", Limit: 1}
	if _, err := client.Snapshot(ctx, query); !errors.Is(err, v1.ErrBudget) {
		t.Fatalf("sparse filters bypassed the standard query work budget: %v", err)
	}
	query.Bounds.Max, query.Kind = foundation.Vec2{X: 1, Y: 1}, "indexed"
	view, err := client.Snapshot(ctx, query)
	if err != nil || len(view.Entities) != 1 || view.Entities[0].ID != 1 || view.Next != 0 ||
		view.TotalEntities == nil || *view.TotalEntities != 8_300 {
		t.Fatalf("bounded query lost its exact selection or scoped population count: %+v %v", view, err)
	}
}
