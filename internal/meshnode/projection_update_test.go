package meshnode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
)

func TestSingleProjectionUpdatePreservesConcurrentSnapshots(t *testing.T) {
	n, template := projectionFixture(t)
	n.config.SingleProjectionUpdate = true
	first, other := template, projectionSeed(template, 2, 2)
	if err := n.install(first, other); err != nil {
		t.Fatal(err)
	}
	previous := n.projection.Load()
	request := projectionRange(100)
	const changes = 32
	start := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(2)
	for range 2 {
		go func() {
			defer readers.Done()
			<-start
			for range changes {
				current := n.projection.Load()
				if len(current.replicas) != 2 || current.replicas[0].View.ID != 1 || current.replicas[1].View.ID != 2 ||
					!reflect.DeepEqual(current.replicas[1], previous.replicas[1]) {
					t.Errorf("partial local publication: %+v", current.replicas)
					return
				}
				frame, err := n.feed.Frame(request)
				if err != nil || !frame.Reset || len(frame.Changes) != 2 || frame.Changes[0].Replica == nil ||
					uint64(frame.Changes[0].Replica.View.Version) != frame.Sequence {
					t.Errorf("partial Feed publication: %+v, %v", frame, err)
					return
				}
			}
		}()
	}
	close(start)
	for i := 0; i < changes; i++ {
		first.Revision++
		first.State.ViewVersion++
		first.State.Version++
		first.State.Position.X++
		if err := n.install(first); err != nil {
			t.Error(err)
			break
		}
	}
	readers.Wait()
	latest := n.projection.Load()
	if latest.replicas[0].View.Version != first.State.ViewVersion || previous.replicas[0].View.Version != template.State.ViewVersion ||
		&latest.replicas[0] == &previous.replicas[0] || n.known[first.Authority.Entity].revision != first.Revision {
		t.Fatal("replacement mutated or detached the wrong public snapshot")
	}
}

func TestSingleProjectionUpdateFallbackAndRejection(t *testing.T) {
	n, template := projectionFixture(t)
	n.config.SingleProjectionUpdate = true
	first, other := template, projectionSeed(template, 2, 2)
	if err := n.install(first, other); err != nil {
		t.Fatal(err)
	}
	work := authority.WorkSnapshot{Records: []authority.Record{first, other}, Indexed: []foundation.EntityID{1, 2}, Revision: 9}
	if err := n.installWork(work); err != nil {
		t.Fatal(err)
	}
	prior := n.projection.Load()
	request := projectionRange(100)
	before, err := n.feed.Frame(request)
	if err != nil {
		t.Fatal(err)
	}
	next := first
	next.Revision, next.State.ViewVersion, next.State.Version = 3, 2, 2
	wrongID, badEpoch := next, next
	wrongID.State.ID, badEpoch.Authority.Epoch = 3, 0
	if err := n.install(wrongID); !errors.Is(err, entity.ErrInvalid) {
		t.Fatalf("mismatched public ID = %v", err)
	}
	if err := n.install(badEpoch); !errors.Is(err, meshreplica.ErrInvalidFeed) {
		t.Fatalf("Feed rejection = %v", err)
	}
	if frame, err := n.feed.Frame(request); err != nil || !reflect.DeepEqual(frame, before) || n.projection.Load() != prior ||
		n.known[first.Authority.Entity].revision != first.Revision || n.scopeRevision != work.Revision {
		t.Fatalf("invalid row changed Feed or local revisions: %+v, %v", frame, err)
	}
	// A lower canonical revision than the current work horizon is eligible
	// when updating an already known entity. Its prior revision is decisive.
	if err := n.install(next); err != nil {
		t.Fatal(err)
	}
	if err := n.install(first); err != nil || n.known[1].revision != next.Revision {
		t.Fatalf("old row advanced the known record: %v", err)
	}
	if err := n.feed.Publish([]ghost.Replica{n.projection.Load().replicas[1]}); err != nil {
		t.Fatal(err)
	}
	next.Revision++
	next.State.ViewVersion++
	next.State.Version++
	if err := n.install(next); err != nil {
		t.Fatalf("missing Feed baseline did not fall back: %v", err)
	}
	if restored, err := n.feed.Frame(request); err != nil || len(restored.Changes) != 2 ||
		restored.Changes[0].Replica == nil || restored.Changes[0].Replica.View.Version != next.State.ViewVersion {
		t.Fatalf("full fallback did not restore complete Feed: %+v, %v", restored, err)
	}
	prior = n.projection.Load()
	newer := slices.Clone(prior.replicas)
	newer[0].View.Version += 2
	if err := n.feed.Publish(newer); err != nil {
		t.Fatal(err)
	}
	before, err = n.feed.Frame(request)
	if err != nil {
		t.Fatal(err)
	}
	stalePublic := next
	stalePublic.Revision++
	stalePublic.State.ViewVersion++
	stalePublic.State.Version++
	if err := n.install(stalePublic); !errors.Is(err, meshreplica.ErrInvalidFeed) {
		t.Fatalf("newer Feed rejected fallback with %v", err)
	}
	if frame, err := n.feed.Frame(request); err != nil || !reflect.DeepEqual(frame, before) || n.projection.Load() != prior ||
		n.known[1].revision != next.Revision || n.scopeRevision != work.Revision {
		t.Fatalf("rejected fallback changed Feed, local projection or horizons: %+v, %v", frame, err)
	}
	if err := n.installWork(authority.WorkSnapshot{Revision: 10}); err != nil {
		t.Fatal(err)
	}
	if n.scopeRevision != 10 || len(n.localSelectedReplicas(request)) != 0 {
		t.Fatal("scoped omission was bypassed by the scalar candidate")
	}
}

func TestSingleProjectionUpdateDurablePlanKeepsTimerAndReceipt(t *testing.T) {
	ctx := context.Background()
	n := newTickFixture(t, authoritykv.NewMemory())
	n.config.SingleProjectionUpdate = true
	n.config.SimulationMode, n.config.EventLimit = simulation.EventDriven, 4
	start, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "troop"})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.install(start); err != nil {
		t.Fatal(err)
	}
	command := entity.Command{Target: start.Authority.Entity, Kind: entity.SetComponent, Key: "route",
		Component: entity.Component{Public: true, Data: []byte("moving")}}
	arrive := command
	arrive.Component.Data = []byte("arrived")
	due := time.Now().Add(time.Hour).UTC()
	plan := simulation.Plan{ID: "dispatch", Group: "march", Command: command,
		Timers: []simulation.TimedCommand{{At: due, Command: arrive}}}
	for range 2 {
		if err := n.SubmitPlan(ctx, plan); err != nil {
			t.Fatal(err)
		}
	}
	current := readTickMover(t, n, start.Authority.Entity)
	request := projectionRange(100)
	request.Generation, request.After = n.member.Incarnation, 1
	frame, err := n.feed.Frame(request)
	if current.State.Version != start.State.Version+1 || len(current.Timers) != 1 || !current.Timers[0].At.Equal(due) ||
		err != nil || frame.Reset || frame.Sequence != 2 || len(frame.Changes) != 1 || frame.Changes[0].Replica == nil ||
		string(frame.Changes[0].Replica.View.Components["route"]) != "moving" {
		t.Fatalf("durable plan did not publish its state once with the original timer: row=%+v, frame=%+v, err=%v", current, frame, err)
	}
}

func BenchmarkInstallExistingProjectionUpdate(b *testing.B) {
	for _, count := range []int{1375, 13750} {
		for _, incremental := range []bool{false, true} {
			b.Run(fmt.Sprintf("%d/incremental=%t", count, incremental), func(b *testing.B) {
				n, template := projectionFixture(b)
				n.config.SingleProjectionUpdate = incremental
				template.State.Kind = "troop"
				route := bytes.Repeat([]byte{1}, 192)
				template.State.Components = map[string]entity.Component{
					"route": {Public: true, Data: route}, "name": {Public: true, Data: []byte("north troop")},
				}
				initial := make([]authority.Record, count)
				for i := range initial {
					initial[i] = projectionSeed(template, foundation.EntityID(i+1), int64(i+1))
				}
				if err := n.install(initial...); err != nil {
					b.Fatal(err)
				}
				current := initial[count/2]
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					current.Revision++
					current.State.Version++
					current.State.ViewVersion++
					route[0]++
					if err := n.install(current); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				if local := n.projection.Load().replicas; len(local) != count || local[count/2].View.Version != current.State.ViewVersion ||
					!bytes.Equal(local[count/2].View.Components["route"], route) {
					b.Fatal("latest route projection drifted")
				}
				request := projectionRange(float64(count + 1))
				request.Generation, request.After = n.member.Incarnation, uint64(b.N)
				frame, err := n.feed.Frame(request)
				if err != nil || frame.Reset || frame.Sequence != uint64(b.N)+1 || len(frame.Changes) != 1 ||
					frame.Changes[0].Replica == nil || frame.Changes[0].Replica.View.Version != current.State.ViewVersion {
					b.Fatalf("Feed did not retain the last route update: %+v, %v", frame, err)
				}
			})
		}
	}
}
