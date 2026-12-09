package studio

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/scenario"
)

func (s *Server) verifyLiveWorld(w http.ResponseWriter, r *http.Request) {
	if !s.allowLiveWorldMutation(w, r) {
		return
	}
	var input struct {
		Entity foundation.EntityID `json:"entity,string"`
	}
	if !decode(w, r, &input) {
		return
	}
	if !s.observerWrites.Allow(time.Now(), 12) {
		v1.WriteError(w, v1.ErrRateLimited)
		return
	}
	s.liveWorld.mu.Lock()
	run := s.liveWorld.run
	if run == nil || run.state.ID != r.PathValue("id") || run.source == nil || run.state.State != "running" {
		s.liveWorld.mu.Unlock()
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	if s.liveWorld.verifying {
		s.liveWorld.mu.Unlock()
		v1.WriteError(w, v1.ErrRateLimited)
		return
	}
	s.liveWorld.verifying = true
	source, joined := run.source, run.state.PlayersJoined+run.state.GatewaySessions
	s.liveWorld.mu.Unlock()
	defer func() {
		s.liveWorld.mu.Lock()
		s.liveWorld.verifying = false
		s.liveWorld.mu.Unlock()
	}()
	ctx, finish := context.WithTimeout(r.Context(), 6*time.Second)
	defer finish()
	caps, err := source.Capabilities(ctx)
	if err != nil || len(caps.Spaces) != 1 {
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	report := verifyLivePopulation(ctx, source, caps, joined, input.Entity)
	write(w, s.history.add(testRun{Scenario: &report}), nil)
}

func verifyLivePopulation(ctx context.Context, source *Cluster, caps v1.Capabilities, joined int,
	player foundation.EntityID,
) scenario.Report {
	const id = "live-world-observation"
	world, space := caps.WorldID, caps.Spaces[0].ID
	evidence := scenario.RuntimeEvidence{WorldID: world, SpaceID: space, EntityID: player}
	steps := []scenario.Step{
		{ID: "players", Name: "Committed Player count matches successful MMO admissions", Kind: scenario.AssertionStep,
			Execute: func(ctx context.Context) error {
				query := v1.TileQuery{World: world, Space: space, Committed: true, Width: 1, Height: 1, Kind: mmo.KindPlayer}
				page, err := source.SpatialTiles(ctx, query)
				if err != nil {
					return err
				}
				evidence.Measurements = append(evidence.Measurements, scenario.Measurement{Name: "world.players",
					Value: strconv.FormatUint(page.LogicalCount, 10), Unit: "players", Source: "runtime.committed-tiles"})
				if page.Coverage != v1.TileCoverageComplete || page.LogicalCount != uint64(joined) {
					return fmt.Errorf("committed Player count %d, coverage %s, admitted %d", page.LogicalCount, page.Coverage, joined)
				}
				return nil
			}},
	}
	if player != 0 {
		steps = append(steps, scenario.Step{ID: "movement", Name: "Selected Player changes position with the same logical ID", Kind: scenario.AssertionStep,
			Execute: func(ctx context.Context) error {
				first, err := source.Entity(ctx, world, space, player)
				if err != nil {
					return err
				}
				if first.Kind != mmo.KindPlayer {
					return errors.New("selected entity is not an MMO Player")
				}
				clock := time.NewTicker(200 * time.Millisecond)
				defer clock.Stop()
				for {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-clock.C:
						next, err := source.Entity(ctx, world, space, player)
						if err == nil && next.ID == first.ID && next.Epoch >= first.Epoch && next.Position != first.Position {
							evidence.Measurements = append(evidence.Measurements, scenario.Measurement{Name: "player.epoch",
								Value: strconv.FormatUint(uint64(next.Epoch), 10), Unit: "epoch", Source: "runtime.player-inspection"})
							return nil
						}
					}
				}
			}})
	}
	registry, err := scenario.NewRegistry(scenario.Entry{
		Definition: scenario.Definition{
			SchemaVersion: scenario.Version, ID: id, Name: "Verify running Live World", RuntimeMode: caps.Mode, Profile: caps.Profile,
			Timeout: 5 * time.Second,
		},
		NewExecution: func() scenario.Execution {
			return scenario.Execution{Steps: steps, InstanceID: func() string { return caps.InstanceID },
				Evidence: func() *scenario.RuntimeEvidence { return &evidence }}
		},
	})
	if err != nil {
		return scenario.Report{Version: scenario.Version, Scenario: id, Status: scenario.Failed,
			StartedAt: time.Now().UTC(), FinishedAt: time.Now().UTC(), Assertions: []scenario.Assertion{
				{Name: "register live verification", Details: err.Error()},
			}, Steps: []scenario.StepResult{}}
	}
	return registry.Run(ctx, id)
}
