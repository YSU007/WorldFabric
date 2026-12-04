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
	if r.PathValue("action") != "verify" {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	archive, err := recording.ReadSimulation(http.MaxBytesReader(w, r.Body, recording.MaxSimulationArchive))
	if err != nil {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	result, err := recording.VerifySimulation(ctx, archive)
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
