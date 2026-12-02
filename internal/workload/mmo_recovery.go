package workload

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/mmo"
)

// Keep each retry wave bounded without waiting an extra quarter second after a
// newly promoted authority can accept the original input.
const mmoReplayDelay = 100 * time.Millisecond

// replayMMOInputs finishes the first offer before replaying its unavailable
// inputs. Callers reuse the same operation ID and velocity so a lost reply can
// be reconciled by the current authority's durable receipt.
func replayMMOInputs(ctx context.Context, results []mmoOperation, workers int, started []time.Time,
	apply func(context.Context, int) mmoOperation,
) (int, int) {
	var pending []int
	for index, result := range results {
		if result.attempted && errors.Is(result.err, profile.ErrUnavailable) {
			pending = append(pending, index)
		}
	}
	var replayed atomic.Int64
	recovered := 0
	for len(pending) != 0 && waitUntil(ctx, time.Now().Add(mmoReplayDelay)) {
		runParallelOperations(ctx, len(pending), min(workers, len(pending)), func(i int) {
			index := pending[i]
			outcome := apply(ctx, index)
			outcome.elapsed = time.Since(started[index])
			outcome.attempted = true
			results[index] = outcome
			replayed.Add(1)
		})
		remaining := pending[:0]
		for _, index := range pending {
			switch {
			case results[index].err == nil:
				recovered++
			case errors.Is(results[index].err, profile.ErrUnavailable):
				remaining = append(remaining, index)
			}
		}
		pending = remaining
	}
	for _, index := range pending {
		results[index].elapsed = time.Since(started[index])
	}
	return int(replayed.Load()), recovered
}

func (s *mmoScenario) openObservationFrame(ctx context.Context) (*mmo.ObservationFrame, error) {
	frame, err := s.game.OpenObservationFrame(ctx)
	recovery := s.report.MMORoundRecovery
	if recovery == nil {
		return frame, err
	}
	for errors.Is(err, profile.ErrUnavailable) && waitUntil(ctx, time.Now().Add(mmoReplayDelay)) {
		recovery.FrameReplays++
		frame, err = s.game.OpenObservationFrame(ctx)
		if err == nil {
			recovery.FramesRecovered++
		}
	}
	return frame, err
}
