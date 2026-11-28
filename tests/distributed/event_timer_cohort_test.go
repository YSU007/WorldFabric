package distributed_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGDueTimerCohort(t *testing.T) {
	for _, withheld := range []bool{false, true} {
		t.Run(fmt.Sprintf("withheld_commit_%t", withheld), func(t *testing.T) {
			testNativeSLGDueTimerCohort(t, withheld)
		})
	}
}

func testNativeSLGDueTimerCohort(t *testing.T, withheld bool) {
	t.Helper()
	var gate *timerHandoffGate
	var meshConfig mesh.Config
	c := startAuthorityClusterWithWestStore(t, func(endpoint string) string {
		if !withheld {
			return endpoint
		}
		gate = startTimerHandoffGate(t, endpoint, meshConfig)
		return gate.sourceStore
	}, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.TickInterval = 50 * time.Millisecond
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.EventWorkMarkerDelta, config.EventWorkMarkerWatch = true, true
		config.EventTimerWorkCache, config.EventSettledWorkCache = true, true
		config.EventDeadlineWorkIndex = true
		config.DurableEventTimerTransfer, config.DurableEventTimerCohorts = true, true
		meshConfig = *config
	})
	addresses := authorityAddresses(t, 2)
	westOps, eastOps := "http://"+addresses[0], "http://"+addresses[1]
	c.westProcess.stop()
	c.eastProcess.stop()
	westStore, eastStore := c.store, c.store
	if gate != nil {
		westStore, eastStore = gate.sourceStore, gate.targetStore
	}
	c.westProcess = c.startWorkerAtStore("cohort-west-with-metrics", "west", westStore, "-ops-listen", addresses[0])
	c.eastProcess = c.startWorkerAtStore("cohort-east-with-metrics", "east", eastStore, "-ops-listen", addresses[1])

	const count = 4
	store := geometryAuthorityStore(c)
	cutoff := time.Now().UTC().Add(3 * time.Second)
	before := make([]authority.Record, 0, count)
	keys := make(map[foundation.EntityID]authority.CommandKey)
	for i := range count {
		id := c.spawn(c.west, "mover", -2).Entity
		row := failoverRecord(t, c.ctx, store, id)
		command := entity.Command{Target: id, Kind: entity.MoveAndSetComponent, Key: "arrival",
			Vector: foundation.Vec2{X: 2, Y: float64(i + 1)}, Component: entity.Component{Public: true, Data: []byte{byte(i)}}}
		timer := authority.Timer{ID: fmt.Sprintf("trip-%d", i), At: cutoff, Group: "trip", Command: command}
		key, err := timer.FiringKey()
		if err != nil {
			t.Fatal(err)
		}
		keys[id] = key
		actor := mesh.Identity{Node: row.Authority.Node, Incarnation: row.Authority.Incarnation}
		scheduled, err := store.Commit(c.ctx, actor, row, authority.Update{State: row.State, Timers: []authority.Timer{timer}})
		if err != nil {
			t.Fatal(err)
		}
		before = append(before, scheduled)
	}
	var revision int64
	if withheld {
		id := before[0].Authority.Entity
		gate.match.Store(&timerHandoffMatch{entity: id, operation: keys[id].ID, width: count})
		ctx, cancel := context.WithTimeout(c.ctx, 12*time.Second)
		defer cancel()
		select {
		case result := <-gate.committed:
			revision = result.revision
			if err := c.westProcess.command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			<-c.westProcess.done
		case <-ctx.Done():
			t.Fatal("never observed a source commit containing the whole cohort")
		}
		c.westProcess = c.startWorker("cohort-west-replacement", "west")
	} else {
		waitFor(t, c.ctx, "four due timers settle in one cohort and target publishes", func(ctx context.Context) error {
			batched, err := nativeMotionStat(ctx, c.client, westOps, "dwe_world_handoff_batched_entities_total")
			if err != nil || batched != count {
				return fmt.Errorf("batch participants: %d %v", batched, err)
			}
			const metric = `dwe_http_requests_total{method="POST",route="/internal/v5/activate-timer-cohort",status="2xx"}`
			requests, err := nativeMotionStat(ctx, c.client, eastOps, metric)
			if err != nil || requests != 1 {
				return fmt.Errorf("target activation requests: %d %v", requests, err)
			}
			return nil
		})
	}
	for _, row := range before {
		current := failoverRecord(t, c.ctx, store, row.Authority.Entity)
		if revision == 0 {
			revision = current.Revision
		}
		if current.Revision != revision || current.Migration == nil || current.Migration.Stage != authority.Committed ||
			current.Authority.Node != "east" || current.Authority.Epoch != row.Authority.Epoch+1 ||
			current.Fencing == row.Fencing || current.State.Position != row.Timers[0].Command.Vector || len(current.Timers) != 0 {
			t.Fatalf("cohort settlement does not share the canonical cut %d: %+v", revision, current)
		}
		assertTimerHandoffWriterFenced(t, c.ctx, store, row)
	}
	receipts := make(map[foundation.EntityID]authority.JournalEntry)
	if _, err := store.ReplayJournalFrom(c.ctx, authority.JournalCursor{}, func(entry authority.JournalEntry) error {
		key, observed := keys[entry.Entity]
		if !observed || entry.ID != key.ID {
			return nil
		}
		if _, duplicated := receipts[entry.Entity]; duplicated || entry.Digest != key.Digest ||
			entry.Owner != "east" || entry.Revision != revision || entry.Outcome != authority.Applied {
			return fmt.Errorf("wrong original receipt: %+v", entry)
		}
		receipts[entry.Entity] = entry
		return nil
	}); err != nil || len(receipts) != count {
		t.Fatalf("shared-revision journal recovered %d entries: %v", len(receipts), err)
	}
	for _, row := range before {
		entry, ok := receipts[row.Authority.Entity]
		if !ok || !reflect.DeepEqual(entry.Effect, &row.Timers[0].Command) {
			t.Fatalf("receipt did not preserve entity %d timer effect: %+v", row.Authority.Entity, entry)
		}
	}
	t.Logf("canonical revision %d committed all %d due operations, each with original effect and receipt", revision, len(receipts))
}
