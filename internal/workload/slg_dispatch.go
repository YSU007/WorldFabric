package workload

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/profiles/slg"
)

const maxSLGPhaseRounds = 256

// SLGPhaseRound exposes the actual phase timing and accounting of an opted-in
// round. A nil phase was never started. Timings refer to the Bot's clock.
type SLGPhaseRound struct {
	Round         int       `json:"round"`
	StartedUnixNS int64     `json:"started_unix_ns"`
	ElapsedNS     int64     `json:"elapsed_ns"`
	Launch        *SLGPhase `json:"launch,omitempty"`
	Poll          *SLGPhase `json:"poll,omitempty"`
	Cameras       *SLGPhase `json:"cameras,omitempty"`
}

// SLGPhase counts actual requests or projections. OverdueObserved counts
// linearizable reads that still reported Marching after the stored deadline.
type SLGPhase struct {
	StartedUnixNS   int64 `json:"started_unix_ns"`
	ElapsedNS       int64 `json:"elapsed_ns"`
	Planned         int   `json:"planned"`
	Attempts        int   `json:"attempts"`
	Confirmed       int   `json:"confirmed"`
	Errors          int   `json:"errors"`
	Arrivals        int   `json:"arrivals,omitempty"`
	OverdueObserved int   `json:"overdue_observed,omitempty"`
}

type slgTroopOffer struct {
	index       int
	destination foundation.Vec2
}

type slgTroopOutcome struct {
	attempted bool
	elapsed   time.Duration
	err       error
	arrived   bool
	overdue   bool
	position  foundation.Vec2
}

func (s *slgScenario) planDispatchRound(ctx context.Context, round int) ([]slgTroopOffer, []slg.CameraRequest) {
	launch := make([]slgTroopOffer, 0, len(s.troops))
	for i, troop := range s.troops {
		if ctx.Err() != nil {
			return nil, nil
		}
		// Draw a destination for every troop, even when it is already
		// marching. The same seed produces the same camera plans and
		// destinations independently of completion order and eligibility.
		destination := s.target(troop.position, round)
		if !troop.marching {
			launch = append(launch, slgTroopOffer{index: i, destination: destination})
		}
	}
	cameras := make([]slg.CameraRequest, s.config.Observers)
	for i := range cameras {
		if ctx.Err() != nil {
			return nil, nil
		}
		cameras[i] = s.cameraRequest(round, i)
	}
	return launch, cameras
}

func (s *slgScenario) dispatchRound(ctx context.Context, round int) {
	started := time.Now()
	evidence := SLGPhaseRound{Round: round, StartedUnixNS: started.UnixNano()}
	defer func() {
		evidence.ElapsedNS = int64(time.Since(started))
		if len(s.report.SLGPhaseRounds) < maxSLGPhaseRounds {
			s.report.SLGPhaseRounds = append(s.report.SLGPhaseRounds, evidence)
		} else {
			s.report.SLGPhaseRoundsOmitted++
		}
	}()
	launch, cameras := s.planDispatchRound(ctx, round)
	if ctx.Err() != nil {
		return
	}
	requestID := intent("march", round)
	evidence.Launch = s.dispatchTroops(ctx, started, "march", launch, func(troop troop, offer slgTroopOffer) slgTroopOutcome {
		req := slg.MarchRequest{ID: requestID, Troop: troop.id, Waypoints: []foundation.Vec2{offer.destination}, Speed: 32}
		return slgTroopOutcome{err: s.game.March(ctx, troop.owner, req)}
	}, func(troop *troop, _ slgTroopOutcome) {
		troop.marching = true
		s.report.MarchesPending++
	})
	if ctx.Err() != nil {
		return
	}

	poll := launch[:0]
	for i, troop := range s.troops {
		if troop.marching {
			poll = append(poll, slgTroopOffer{index: i})
		}
	}
	evidence.Poll = s.dispatchTroops(ctx, started, "arrival_poll", poll, func(troop troop, _ slgTroopOffer) slgTroopOutcome {
		started := time.Now()
		state, err := s.game.Troop(ctx, troop.owner, troop.id)
		return slgTroopOutcome{
			err: err, arrived: state.Status == slg.Arrived, position: state.StoredPosition,
			overdue: state.Status == slg.Marching && !state.ArrivalAt.IsZero() && !state.ArrivalAt.After(started),
		}
	}, func(troop *troop, outcome slgTroopOutcome) {
		if outcome.arrived {
			troop.position = outcome.position
			troop.marching = false
			s.report.Arrivals++
			s.report.MarchesPending--
		}
	})
	if ctx.Err() != nil {
		return
	}

	planned := len(cameras)
	if s.config.BatchAOI && planned != 0 {
		planned++
	}
	cameraStart := time.Now()
	beforeAttempts, beforeErrors := s.cameraTotals()
	s.observeCameras(ctx, round, cameras)
	attempts, errors := s.cameraTotals()
	attempts, errors = attempts-beforeAttempts, errors-beforeErrors
	evidence.Cameras = &SLGPhase{
		StartedUnixNS: started.Add(cameraStart.Sub(started)).UnixNano(), ElapsedNS: int64(time.Since(cameraStart)),
		Planned: planned, Attempts: attempts, Errors: errors, Confirmed: attempts - errors,
	}
}

func (s *slgScenario) dispatchTroops(ctx context.Context, roundStart time.Time, name string, offers []slgTroopOffer,
	invoke func(troop, slgTroopOffer) slgTroopOutcome, confirm func(*troop, slgTroopOutcome),
) *SLGPhase {
	started := time.Now()
	phase := &SLGPhase{StartedUnixNS: roundStart.Add(started.Sub(roundStart)).UnixNano(), Planned: len(offers)}
	results := make([]slgTroopOutcome, len(offers))
	workers := min(s.config.SLGTroopParallelism, len(offers))
	if workers != 0 {
		runParallelOperations(ctx, len(offers), workers, func(i int) {
			if ctx.Err() != nil {
				return
			}
			started := time.Now()
			offer := offers[i]
			outcome := invoke(s.troops[offer.index], offer)
			outcome.attempted = true
			outcome.elapsed = time.Since(started)
			results[i] = outcome
		})
	}
	// Only the Bot thread changes troop flags and aggregates reports.
	for i, outcome := range results {
		if !outcome.attempted {
			continue
		}
		phase.Attempts++
		s.work.record(name, outcome.elapsed, outcome.err)
		if outcome.err != nil {
			phase.Errors++
			continue
		}
		phase.Confirmed++
		if outcome.arrived {
			phase.Arrivals++
		}
		if outcome.overdue {
			phase.OverdueObserved++
		}
		confirm(&s.troops[offers[i].index], outcome)
	}
	phase.ElapsedNS = int64(time.Since(started))
	return phase
}

func (s *slgScenario) cameraTotals() (attempts, errors int) {
	for _, kind := range [...]string{"camera_snapshot", "camera_lod0", "camera_lod1", "camera_lod2"} {
		if series := s.work.series[kind]; series != nil {
			attempts += len(series.times)
			errors += int(series.errors)
		}
	}
	return attempts, errors
}
