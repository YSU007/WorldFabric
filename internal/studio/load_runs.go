package studio

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/load"
)

const maxLoadHistory = 12

type benchmarkIdentity struct {
	ID        string    `json:"id"`
	StartedAt time.Time `json:"startedAt"`
}

type benchmarkSummary[C any] struct {
	benchmarkIdentity
	Config     C          `json:"config"`
	State      string     `json:"state"`
	FinishedAt *time.Time `json:"finishedAt,omitempty"`
}

type benchmarkActivity[C, P any] struct {
	benchmarkSummary[C]
	progress func() P
}

type archivedBenchmark[C, R any] struct {
	benchmarkSummary[C]
	result R
}

type benchmarkStatus[C, P any] struct {
	Active  *activeBenchmark[C, P] `json:"active,omitempty"`
	History []benchmarkSummary[C]  `json:"history"`
}

type activeBenchmark[C, P any] struct {
	benchmarkSummary[C]
	Progress P `json:"progress"`
}

type benchmarkArchive[C, P, R any] struct {
	mu     sync.Mutex
	next   uint64
	active *benchmarkActivity[C, P]
	recent []archivedBenchmark[C, R]
}

type loadArchive = benchmarkArchive[load.Config, load.Progress, loadResult]
type loadStatus = benchmarkStatus[load.Config, load.Progress]

// begin runs after the shared Sandbox execution slot has been admitted.
func (a *benchmarkArchive[C, P, R]) begin(config C, progress func() P) *benchmarkActivity[C, P] {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.next++
	run := &benchmarkActivity[C, P]{progress: progress, benchmarkSummary: benchmarkSummary[C]{
		benchmarkIdentity: benchmarkIdentity{ID: strconv.FormatUint(a.next, 10), StartedAt: time.Now().UTC()},
		Config:            config, State: "running",
	}}
	a.active = run
	return run
}

func (a *benchmarkArchive[C, P, R]) finish(run *benchmarkActivity[C, P], result R, err error) {
	summary := run.benchmarkSummary
	summary.State = "passed"
	switch {
	case errors.Is(err, context.Canceled):
		summary.State = "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		summary.State = "timed_out"
	case err != nil:
		summary.State = "failed"
	}
	finished := time.Now().UTC()
	summary.FinishedAt = &finished

	a.mu.Lock()
	defer a.mu.Unlock()
	a.active = nil
	if len(a.recent) == maxLoadHistory {
		a.recent = a.recent[:maxLoadHistory-1]
	}
	a.recent = append(a.recent, archivedBenchmark[C, R]{})
	copy(a.recent[1:], a.recent[:len(a.recent)-1])
	a.recent[0] = archivedBenchmark[C, R]{benchmarkSummary: summary, result: result}
}

func (a *benchmarkArchive[C, P, R]) status(w http.ResponseWriter) {
	a.mu.Lock()
	status := benchmarkStatus[C, P]{History: make([]benchmarkSummary[C], 0, len(a.recent))}
	if running := a.active; running != nil {
		status.Active = &activeBenchmark[C, P]{benchmarkSummary: running.benchmarkSummary, Progress: running.progress()}
	}
	for _, run := range a.recent {
		status.History = append(status.History, run.benchmarkSummary)
	}
	a.mu.Unlock()
	w.Header().Set("Cache-Control", "no-store")
	write(w, status, nil)
}

func (a *benchmarkArchive[C, P, R]) historyItem(w http.ResponseWriter, id string) {
	a.mu.Lock()
	index := slices.IndexFunc(a.recent, func(run archivedBenchmark[C, R]) bool { return run.ID == id })
	if index < 0 {
		a.mu.Unlock()
		v1.WriteError(w, v1.ErrNotFound)
		return
	}
	result := a.recent[index].result
	a.mu.Unlock()
	w.Header().Set("Cache-Control", "no-store")
	write(w, result, nil)
}

func (s *Server) loadStatus(w http.ResponseWriter, _ *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	s.loadArchive.status(w)
}

func (s *Server) loadHistoryItem(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	s.loadArchive.historyItem(w, r.PathValue("id"))
}
