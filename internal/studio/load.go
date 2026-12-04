package studio

import (
	"context"
	"net/http"
	"strings"
	"time"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/load"
)

type loadResult struct {
	Run    benchmarkIdentity `json:"run"`
	Report load.Report       `json:"report"`
	CSV    string            `json:"csv"`
	Error  string            `json:"error,omitempty"`
}

func (s *Server) runLoad(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	config := load.DefaultConfig()
	if !decode(w, r, &config) {
		return
	}
	if err := config.Validate(); err != nil {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	select {
	case s.tests <- struct{}{}:
		defer func() { <-s.tests }()
	default:
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(92 * time.Second)); err != nil {
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 88*time.Second)
	defer cancel()
	stop := context.AfterFunc(s.root, cancel)
	defer stop()
	tracker := &load.Tracker{}
	run := s.loadArchive.begin(config, tracker.Current)
	report, err := load.RunTracked(ctx, config, startLoadStream, tracker)
	result := loadResult{Run: run.benchmarkIdentity, Report: report}
	if err != nil {
		result.Error = err.Error()
	}
	var csv strings.Builder
	if csvErr := report.WriteCSV(&csv); csvErr != nil {
		result.Error = csvErr.Error()
		s.loadArchive.finish(run, result, csvErr)
		v1.WriteError(w, csvErr)
		return
	}
	result.CSV = csv.String()
	s.loadArchive.finish(run, result, err)
	write(w, result, nil)
}
