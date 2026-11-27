package meshnode

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

type observedTickReads struct {
	authoritykv.Store
	readRecord func(context.Context) error
}

func (kv *observedTickReads) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if kv.readRecord != nil && strings.Contains(key, "/records/") {
		if err := kv.readRecord(ctx); err != nil {
			return authoritykv.Value{}, false, err
		}
	}
	return kv.Store.Get(ctx, key)
}

func TestDurableTickJobConcurrency(t *testing.T) {
	for _, tc := range []struct {
		configured int
		expected   int32
	}{
		{configured: 0, expected: defaultDurableTickParallelism},
		{configured: 1, expected: 1},
		{configured: 8, expected: 8},
	} {
		t.Run(fmt.Sprint(tc.configured), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &observedTickReads{Store: authoritykv.NewMemory()}
			n := newTickFixture(t, kv)
			n.config.DurableTickParallelism = tc.configured
			records, jobs := make([]authority.Record, 12), make([]int, 12)
			for i := range records {
				row, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "probe"})
				if err != nil {
					t.Fatal(err)
				}
				records[i], jobs[i] = row, i
			}
			admitted, release := make(chan struct{}, len(jobs)), make(chan struct{})
			var active, peak, calls atomic.Int32
			kv.readRecord = func(ctx context.Context) error {
				calls.Add(1)
				now := active.Add(1)
				defer active.Add(-1)
				for previous := peak.Load(); previous < now; previous = peak.Load() {
					if peak.CompareAndSwap(previous, now) {
						break
					}
				}
				admitted <- struct{}{}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			done := make(chan error, 1)
			go func() {
				_, err := n.runTickJobs(ctx, records, jobs, time.Now(), tickCombined)
				done <- err
			}()
			for range tc.expected {
				select {
				case <-admitted:
				case <-ctx.Done():
					t.Fatal("configured workers did not enter")
				}
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if calls.Load() != int32(len(jobs)) || peak.Load() != tc.expected {
				t.Fatalf("reads=%d peak=%d, want %d and %d", calls.Load(), peak.Load(), len(jobs), tc.expected)
			}
		})
	}
}

func TestDurableTickSkipsFutureTimerUntilDue(t *testing.T) {
	ctx := context.Background()
	kv := &observedTickReads{Store: authoritykv.NewMemory()}
	n := newTickFixture(t, kv)
	n.config.SimulationMode = simulation.EventDriven
	city, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "city"})
	if err != nil {
		t.Fatal(err)
	}
	timer := authority.Timer{
		ID: "completion", At: time.Now().Add(time.Hour),
		Command: entity.Command{Target: city.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 5}},
	}
	city, err = n.store.Commit(ctx, n.identity(), city, authority.Update{State: city.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	var entityReads atomic.Int32
	kv.readRecord = func(context.Context) error { entityReads.Add(1); return nil }
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if entityReads.Load() != 0 || n.known[city.Authority.Entity].revision != city.Revision {
		t.Fatalf("expected a projection without a slow-path read, read %d records", entityReads.Load())
	}
	if counts := n.load.entities.Load(); counts == nil || counts.Pending != 1 {
		t.Fatalf("pending timer is missing from load metrics: %+v", counts)
	}

	// Move the deadline across the tick cutoff without depending on wall-clock waits.
	timer.At = time.Now().Add(-time.Second)
	if _, err := n.store.Commit(ctx, n.identity(), city, authority.Update{State: city.State, Timers: []authority.Timer{timer}}); err != nil {
		t.Fatal(err)
	}
	entityReads.Store(0)
	if err := n.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if entityReads.Load() == 0 {
		t.Fatal("due timer did not enter the slow path")
	}
	finished := readTickMover(t, n, city.Authority.Entity)
	receipt, err := operationKey("fire:", timer.ID, timer.Command)
	if err != nil {
		t.Fatal(err)
	}
	found, err := n.store.LookupReceipt(ctx, city.Authority.Entity, *receipt)
	if err != nil || !found || len(finished.Timers) != 0 || finished.State.Position.X != 5 {
		t.Fatalf("due timer state %+v receipt %t error %v", finished, found, err)
	}
}

func TestDurableTickJobSkipsEarlierEpochAfterReturn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	source := fixture.nodes[0]
	original := fixture.before[0]
	cutoff := time.Now()
	for step := range 2 {
		if err := fixture.tick(ctx, step); err != nil {
			t.Fatal(err)
		}
		fixture.verifyAndReverse(t, ctx, step)
	}
	returned := fixture.before[0]
	if !source.owns(returned) || returned.Authority.Epoch != original.Authority.Epoch+2 {
		t.Fatal("entity did not return with a new authority epoch")
	}
	next, err := source.runTickJob(ctx, original, cutoff, tickCombined)
	if err != nil {
		t.Fatal(err)
	}
	current, err := source.store.Get(ctx, returned.Authority.Entity)
	if err != nil {
		t.Fatal(err)
	}
	if current.Revision != returned.Revision || next.Revision != returned.Revision || next.Authority != returned.Authority ||
		next.State.Version != returned.State.Version || next.State.Position != returned.State.Position {
		t.Fatal("the delayed tick applied a new step after the entity returned")
	}
}
