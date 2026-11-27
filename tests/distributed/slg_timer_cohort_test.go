package distributed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

const slgCohortPoll = 25 * time.Millisecond

type slgCohortMember struct {
	destination foundation.Vec2
	planned     authority.Record
	action      string
}

type slgCohortArrival struct {
	record     authority.Record
	observedAt time.Time
}

type slgCohortObservation struct {
	arrivals map[foundation.EntityID]slgCohortArrival
	err      error
}

// A batch with one absolute deadline must remain durable while its authority
// is down and retire each timer exactly once when the same Cell recovers.
func TestSLGOverdueCohortRecoversAfterWorkerRestart(t *testing.T) {
	const count = 64
	const actor = "north"
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.DurableTickParallelism = 8
	})
	_, store := failoverStore(t, c.config, []string{c.store})
	runtime, err := profilemesh.New(c.config, []string{c.east, c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = c.config.Bounds, c.config.ChunkSize
	var departure time.Time
	// The Profile creates equal deadlines while Worker time remains real.
	config.Now = func() time.Time { return departure }
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	spawned := make([]authority.Record, 0, count)
	spawnStarted := time.Now()
	for i := range count {
		start := foundation.Vec2{X: 4 + 2*float64(i%8), Y: -8 + 2*float64(i/8)}
		id, err := game.AddTroop(c.ctx, actor, fmt.Sprintf("cohort-%02d", i), start, 25)
		if err != nil {
			t.Fatalf("spawn cohort member %d: %v", i, err)
		}
		r := slgRecord(t, c.ctx, store, id)
		if r.Authority.Node != "east" || r.Authority.Cell != "east" || r.State.Position != start {
			t.Fatalf("unexpected initial placement for troop %d", id)
		}
		spawned = append(spawned, r)
	}

	// Size the admission lead from this fixture's real setup I/O. The floor
	// also covers process scheduling jitter for a relatively fast store.
	admissionLead := max(3*time.Second, 4*time.Since(spawnStarted))
	departure = time.Now().UTC().Add(admissionLead)
	expectedDeadline := departure.Add(time.Second)
	var deadline time.Time
	cohort := make(map[foundation.EntityID]slgCohortMember, count)
	for _, initial := range spawned {
		id := initial.Authority.Entity
		destination := initial.State.Position
		destination.X += 4
		err := game.March(c.ctx, actor, slg.MarchRequest{
			ID: "cohort-order", Troop: id, Waypoints: []foundation.Vec2{destination}, Speed: 4,
		})
		if err != nil {
			t.Fatalf("plan cohort troop %d: %v", id, err)
		}
		planned := slgRecord(t, c.ctx, store, id)
		var route struct {
			Status       slg.MarchStatus `json:"status"`
			Version      uint64          `json:"version"`
			LastActionID string          `json:"last_action_id"`
		}
		if err := json.Unmarshal(planned.State.Components[slg.RouteKey].Data, &route); err != nil {
			t.Fatalf("read troop %d's stored route: %v", id, err)
		}
		if planned.Authority != initial.Authority || planned.State.Position != initial.State.Position ||
			planned.State.Version != initial.State.Version+1 || planned.State.ViewVersion != initial.State.ViewVersion+1 ||
			route.Status != slg.Marching || route.Version != 1 || route.LastActionID == "" ||
			len(planned.Timers) != 1 || !planned.Timers[0].At.Equal(expectedDeadline) || planned.Timers[0].Command.Vector != destination {
			t.Fatalf("troop %d does not have exactly one durable plan for the shared deadline", id)
		}
		if deadline.IsZero() {
			deadline = planned.Timers[0].At // Measure against the persisted deadline.
		}
		cohort[id] = slgCohortMember{destination: destination, planned: planned, action: route.LastActionID}
	}

	c.eastProcess.stop()
	killedAt := time.Now()
	if !killedAt.Before(deadline) {
		t.Fatal("the authority was not stopped before the shared deadline")
	}
	waitForTime(t, c.ctx, deadline.Add(c.config.TickInterval))
	verifySLGWorkerReady(t, c.ctx, c.client, c.west)
	overdue, err := store.List(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if time.Now().Before(deadline) {
		t.Fatal("wall clock moved behind the stored deadline before the backlog observation")
	}
	stoppedCount := 0
	for _, r := range overdue {
		member, found := cohort[r.Authority.Entity]
		if !found {
			continue
		}
		stoppedCount++
		if r.Revision != member.planned.Revision || len(r.Timers) != 1 || r.Timers[0].ID != member.planned.Timers[0].ID ||
			!r.Timers[0].At.Equal(deadline) {
			t.Fatalf("a foreign authority changed overdue troop %d while east was stopped", r.Authority.Entity)
		}
	}
	if stoppedCount != count {
		t.Fatalf("found %d of %d overdue timers", stoppedCount, count)
	}

	recovery, cancel := context.WithTimeout(c.ctx, 12*time.Second)
	defer cancel()
	restartedAt := time.Now()
	result := make(chan slgCohortObservation, 1)
	go func() { result <- observeSLGCohort(recovery, store, cohort) }()
	east := c.startWorker("east-slg-cohort", "east")
	verifySLGWorkerReady(t, recovery, c.client, c.east)
	readyAt := time.Now()
	observation := <-result
	if observation.err != nil {
		t.Fatal(observation.err)
	}
	if len(observation.arrivals) != count {
		t.Fatalf("confirmed %d of %d durable arrivals", len(observation.arrivals), count)
	}

	// Read after convergence so business views and journal queries do not
	// impose extra storage requests on the recovery measurement.
	for id, arrival := range observation.arrivals {
		state, err := game.Troop(c.ctx, actor, id)
		if err != nil || state.Status != slg.Arrived || state.ID != id || state.Version != 1 ||
			state.Units != 25 || !state.ArrivalAt.Equal(deadline) || state.Position != cohort[id].destination ||
			state.StoredPosition != state.Position || state.ViewVersion != arrival.record.State.ViewVersion {
			t.Fatalf("troop %d does not expose the durable arrival: state=%+v err=%v", id, state, err)
		}
	}
	cursor := verifySLGCohortReceipts(t, c.ctx, store, cohort, observation.arrivals)

	// Recover the same owners again to prove that their empty timer queues
	// and settled state remain durable across another incarnation.
	east.stop()
	c.startWorker("east-slg-cohort-final", "east")
	waitFor(t, c.ctx, "reopened owner does not replay settled SLG tasks", func(ctx context.Context) error {
		records, err := store.List(ctx)
		if err != nil {
			return err
		}
		if len(records) != count {
			return fmt.Errorf("reloaded %d of %d troop records", len(records), count)
		}
		for _, record := range records {
			old := observation.arrivals[record.Authority.Entity].record
			if record.Authority.Incarnation == old.Authority.Incarnation {
				return fmt.Errorf("troop %d has not been reopened", record.Authority.Entity)
			}
			if record.Authority.Epoch != old.Authority.Epoch+1 || record.Authority.Node != "east" ||
				len(record.Timers) != 0 || !reflect.DeepEqual(record.State, old.State) {
				return fmt.Errorf("troop %d changed settled state or acquired unexpected authority", record.Authority.Entity)
			}
		}
		return nil
	})
	if end, err := store.ReplayJournal(c.ctx, cursor, func(entry authority.JournalEntry) error {
		return fmt.Errorf("extra journal entry for troop %d", entry.Entity)
	}); err != nil || end != cursor {
		t.Fatalf("reopened authority settled a task again: cursor=%d err=%v", end, err)
	}
	logSLGCohort(t, deadline, killedAt, restartedAt, readyAt, stoppedCount, observation.arrivals)
}

func verifySLGWorkerReady(t *testing.T, ctx context.Context, client *http.Client, endpoint string) {
	t.Helper()
	waitFor(t, ctx, "SLG Worker readiness at "+endpoint, func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/readyz", nil)
		if err != nil {
			return err
		}
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return fmt.Errorf("status %s", res.Status)
		}
		return nil
	})
}

func observeSLGCohort(ctx context.Context, store *authority.Store, cohort map[foundation.EntityID]slgCohortMember) slgCohortObservation {
	arrivals := make(map[foundation.EntityID]slgCohortArrival, len(cohort))
	ticker := time.NewTicker(slgCohortPoll)
	defer ticker.Stop()
	for {
		records, err := store.List(ctx)
		now := time.Now()
		if err != nil {
			return slgCohortObservation{arrivals: arrivals, err: err}
		}
		for _, r := range records {
			id := r.Authority.Entity
			member, found := cohort[id]
			if !found || len(r.Timers) != 0 {
				continue
			}
			if r.Deleted || r.Authority.Node != "east" || r.Authority.Cell != "east" ||
				r.Authority.Epoch != member.planned.Authority.Epoch+1 ||
				r.Authority.Incarnation == member.planned.Authority.Incarnation || r.Fencing == member.planned.Fencing ||
				r.State.Position != member.destination || r.State.Version != member.planned.State.Version+1 ||
				r.State.ViewVersion != member.planned.State.ViewVersion+1 {
				return slgCohortObservation{err: fmt.Errorf("troop %d settled with invalid state, owner, or epoch", id)}
			}
			if _, seen := arrivals[id]; !seen {
				arrivals[id] = slgCohortArrival{record: r, observedAt: now}
			}
		}
		if len(arrivals) == len(cohort) {
			return slgCohortObservation{arrivals: arrivals}
		}
		select {
		case <-ctx.Done():
			return slgCohortObservation{err: fmt.Errorf("observed %d of %d tasks before timeout: %w", len(arrivals), len(cohort), ctx.Err())}
		case <-ticker.C:
		}
	}
}

func verifySLGCohortReceipts(t *testing.T, ctx context.Context, store *authority.Store,
	cohort map[foundation.EntityID]slgCohortMember, arrivals map[foundation.EntityID]slgCohortArrival,
) int64 {
	t.Helper()
	tallies := make(map[foundation.EntityID]int, len(cohort))
	cursor, err := store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		id := entry.Entity
		member, found := cohort[id]
		if !found {
			return fmt.Errorf("unexpected receipt for troop %d", id)
		}
		planned, arrived := member.planned, arrivals[id].record
		timer := planned.Timers[0]
		var expected authority.Record
		switch tallies[id] {
		case 0:
			expected = planned
			if entry.ID != "plan:"+member.action || entry.Effect == nil {
				return fmt.Errorf("troop %d is missing the plan receipt", id)
			}
		case 1:
			expected = arrived
			if entry.ID != "fire-plan:"+timer.Group+":"+timer.ID || !reflect.DeepEqual(entry.Effect, &timer.Command) {
				return fmt.Errorf("troop %d is missing the committed terminal effect", id)
			}
		default:
			return fmt.Errorf("duplicate receipt for troop %d", id)
		}
		if entry.Outcome != authority.Applied || entry.Owner != expected.Authority.Node || entry.Epoch != expected.Authority.Epoch ||
			entry.Version != expected.State.Version || entry.ViewVersion != expected.State.ViewVersion || entry.Revision != expected.Revision {
			return fmt.Errorf("troop %d's receipt does not match its durable record", id)
		}
		tallies[id]++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for id := range cohort {
		if tallies[id] != 2 {
			t.Fatalf("troop %d has %d receipts, want one plan and one arrival", id, tallies[id])
		}
	}
	return cursor
}

func logSLGCohort(t *testing.T, deadline, killedAt, restartedAt, readyAt time.Time, overdue int,
	arrivals map[foundation.EntityID]slgCohortArrival,
) {
	t.Helper()
	lags := make([]time.Duration, 0, len(arrivals))
	for _, arrival := range arrivals {
		lags = append(lags, arrival.observedAt.Sub(deadline))
	}
	slices.Sort(lags)
	rank := func(percent int) time.Duration { return lags[(len(lags)*percent+99)/100-1] }
	witness := struct {
		Deadline                 time.Time       `json:"deadline"`
		OwnerStoppedAt           time.Time       `json:"owner_stopped_at"`
		RestartRequestedAt       time.Time       `json:"restart_requested_at"`
		ReadyObservedAt          time.Time       `json:"ready_observed_at"`
		Overdue                  int             `json:"overdue_when_owner_stopped"`
		Observed                 int             `json:"observed_after_restart"`
		StoppedBeforeDeadlineNS  time.Duration   `json:"stopped_before_deadline_ns"`
		RestartAfterDeadlineNS   time.Duration   `json:"restart_after_deadline_ns"`
		ReadyAfterRestartNS      time.Duration   `json:"ready_after_restart_ns"`
		FirstAfterRestartNS      time.Duration   `json:"first_observed_after_restart_ns"`
		LastAfterRestartNS       time.Duration   `json:"last_observed_after_restart_ns"`
		P50NS                    time.Duration   `json:"deadline_to_observation_p50_ns"`
		P95NS                    time.Duration   `json:"deadline_to_observation_p95_ns"`
		P99NS                    time.Duration   `json:"deadline_to_observation_p99_ns"`
		ObservationPollNS        time.Duration   `json:"observation_poll_ns"`
		DeadlineToObservationsNS []time.Duration `json:"deadline_to_observations_ns"`
	}{
		Deadline: deadline, OwnerStoppedAt: killedAt, RestartRequestedAt: restartedAt, ReadyObservedAt: readyAt,
		Overdue: overdue, Observed: len(arrivals), StoppedBeforeDeadlineNS: deadline.Sub(killedAt),
		RestartAfterDeadlineNS: restartedAt.Sub(deadline), ReadyAfterRestartNS: readyAt.Sub(restartedAt),
		FirstAfterRestartNS: lags[0] - restartedAt.Sub(deadline), LastAfterRestartNS: lags[len(lags)-1] - restartedAt.Sub(deadline),
		P50NS: rank(50), P95NS: rank(95), P99NS: rank(99),
		ObservationPollNS: slgCohortPoll, DeadlineToObservationsNS: lags,
	}
	raw, err := json.Marshal(witness)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("SLG cohort witness %s", raw)
}
