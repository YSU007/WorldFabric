package integration_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestPeriodicDebugObserverReportsTimeoutAndRealRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	gate := populationTickGate{make(chan struct{}), make(chan struct{})}
	var release sync.Once
	unblock := func() { release.Do(func() { close(gate.release) }) }
	defer unblock()
	kernel, err := world.New(world.Config{ID: "periodic-diagnostics", Spaces: []world.SpaceConfig{{
		ID: "busy", Cell: "active", Bounds: foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -16},
			Max: foundation.Vec2{X: 16, Y: 16}}, ChunkSize: 4, IndexSize: 2, TickInterval: time.Second,
		EventLimit: 8, DebugObserverLimit: 6, MotionConstraint: gate,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("busy")
	member, err := space.Spawn(ctx, entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: 3}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.NewWithDebugObserverControl(ctx, kernel, local.ProfileOptions{})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	scope := v1.ControlScope{InstanceID: backend.InstanceID(), WorldID: kernel.ID(), SpaceID: space.ID()}
	position := foundation.Vec2{}
	settings := v1.DebugObserverConfiguration{Shape: "circle", Radius: 1, MaxEntities: 8, Enabled: true, UpdateIntervalMS: 250}
	created, err := backend.ManageDebugObserver(ctx, scope, v1.DebugObserverCommand{
		Action: v1.ObserverCreate, RequestID: "status-experiment", Position: &position, Configuration: &settings,
	})
	if err != nil || created.Observer == nil || len(created.Observer.Membership) != 1 ||
		created.Observer.Membership[0] != fmt.Sprint(member) || created.Observer.Sampling == nil ||
		created.Observer.Sampling.Status != v1.DebugSamplingScheduled {
		t.Fatalf("real periodic observer was not initialized: %+v %v", created.Observer, err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := space.Step(ctx)
		done <- err
	}()
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("actual simulation did not acquire the step lock")
	}
	query := v1.DebugObserverQuery{World: scope.WorldID, Space: scope.SpaceID, Observer: created.ID}
	await := func(want string) *v1.DebugObserver {
		t.Helper()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for {
			result, err := client.DebugObservers(ctx, query)
			if err != nil {
				t.Fatalf("read retained actual Debug Observer: %v", err)
			}
			if current := result.Observer; current != nil && current.Sampling != nil && current.Sampling.Status == want {
				return current
			}
			select {
			case <-ctx.Done():
				t.Fatalf("periodic Runtime never published %s: %+v", want, result.Observer)
			case <-ticker.C:
			}
		}
	}
	timedOut := await(v1.DebugSamplingTimedOut)
	if !timedOut.SampledAt.Equal(created.Observer.SampledAt) || timedOut.Revision != 1 ||
		len(timedOut.Membership) != 1 || timedOut.Membership[0] != fmt.Sprint(member) ||
		!timedOut.Sampling.LastAttemptAt.After(timedOut.SampledAt) {
		t.Fatalf("timed out attempt replaced the real prior result: %+v", timedOut)
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	recovered := await(v1.DebugSamplingSucceeded)
	if !recovered.SampledAt.After(timedOut.Sampling.LastAttemptAt) || recovered.Revision != 1 ||
		len(recovered.Membership) != 0 {
		t.Fatalf("successful Runtime sample did not reconcile the moved member: %+v", recovered)
	}
}
