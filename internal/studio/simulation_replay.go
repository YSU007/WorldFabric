package studio

import (
	"context"
	"net/http"
	"time"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/recording"
)

func (s *Server) simulationReplay(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	select {
	case s.tests <- struct{}{}:
		defer func() { <-s.tests }()
	default:
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	if r.PathValue("action") == "record" {
		input := struct {
			Seed int64 `json:"seed,string"`
		}{Seed: 1}
		if !decode(w, r, &input) {
			return
		}
		archive, err := recording.RecordSimulation(ctx, recording.PlanCrossing(input.Seed))
		write(w, archive, err)
		return
	}
	input := http.MaxBytesReader(w, r.Body, recording.MaxSimulationArchive)
	var result any
	var err error
	switch r.PathValue("action") {
	case "execute":
		var plan recording.SimulationPlan
		plan, err = recording.ReadSimulationPlan(input)
		if err == nil {
			result, err = recording.ExecuteSimulationInputs(ctx, plan)
		}
	case "verify":
		var archive recording.SimulationArchive
		archive, err = recording.ReadSimulation(input)
		if err == nil {
			result, err = recording.VerifySimulation(ctx, archive)
		}
	default:
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	if err != nil {
		if ctx.Err() != nil {
			v1.WriteError(w, ctx.Err())
		} else {
			v1.WriteError(w, v1.ErrBadQuery)
		}
		return
	}
	write(w, result, nil)
}
