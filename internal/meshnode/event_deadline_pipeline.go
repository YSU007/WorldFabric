package meshnode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/telemetry"
)

type eventDeadlinePipeline struct {
	windowLimit int64
	jobSlots    chan struct{}

	mu       sync.Mutex
	inflight map[foundation.EntityID]struct{}
	warned   time.Time

	activeWindows, activeJobs                 atomic.Int64
	pulses, windowBackpressure                atomic.Uint64
	completed, failed, coalesced, unavailable atomic.Uint64
	acceptedJobs, duplicateRows               atomic.Uint64
	suppressedBeforeRead                      atomic.Uint64
	startedJobs, finishedJobs                 atomic.Uint64
	jobWait                                   durationHistogram
}

func newEventDeadlinePipeline(windows, jobs int) *eventDeadlinePipeline {
	return &eventDeadlinePipeline{
		windowLimit: int64(windows), jobSlots: make(chan struct{}, jobs),
		inflight: make(map[foundation.EntityID]struct{}),
	}
}

func (p *eventDeadlinePipeline) startWindow() bool {
	p.pulses.Add(1)
	for current := p.activeWindows.Load(); current < p.windowLimit; current = p.activeWindows.Load() {
		if p.activeWindows.CompareAndSwap(current, current+1) {
			return true
		}
	}
	p.windowBackpressure.Add(1)
	return false
}

func (p *eventDeadlinePipeline) startJob(ctx context.Context) error {
	start := time.Now()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.jobSlots <- struct{}{}:
	}
	if err := ctx.Err(); err != nil {
		<-p.jobSlots
		return err
	}
	p.jobWait.observe(time.Since(start))
	p.activeJobs.Add(1)
	p.startedJobs.Add(1)
	return nil
}

func (p *eventDeadlinePipeline) finishJob() {
	p.finishedJobs.Add(1)
	p.activeJobs.Add(-1)
	<-p.jobSlots
}

// snapshotReservations copies the bounded set without holding the scheduler
// mutex during storage reads. Completions may release a reservation after
// this snapshot; those keys remain eligible on a later sample.
func (p *eventDeadlinePipeline) snapshotReservations() map[foundation.EntityID]struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.inflight) == 0 {
		return nil
	}
	return maps.Clone(p.inflight)
}

// reserve removes rows owned by earlier windows, even when a newer read
// no longer needs to run their job. Reservations last through publication.
// Only the serial sampler calls this method, so accepted work follows cutoff order.
func (p *eventDeadlinePipeline) reserve(sample *deadlineTickSample) ([]foundation.EntityID, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	records, jobs := sample.records[:0], sample.jobs[:0]
	ids := make([]foundation.EntityID, 0, len(sample.jobs))
	nextJob, duplicates := 0, sample.reservedRows
	for i, record := range sample.records {
		isJob := nextJob < len(sample.jobs) && sample.jobs[nextJob] == i
		if isJob {
			nextJob++
		}
		id := record.Authority.Entity
		if _, exists := p.inflight[id]; exists {
			duplicates++
			continue
		}
		if isJob {
			p.inflight[id] = struct{}{}
			ids = append(ids, id)
			jobs = append(jobs, len(records))
		}
		records = append(records, record)
	}
	sample.records, sample.jobs = records, jobs
	p.acceptedJobs.Add(uint64(len(ids)))
	p.duplicateRows.Add(uint64(duplicates))
	p.suppressedBeforeRead.Add(uint64(sample.reservedRows))
	return ids, duplicates != 0 && len(ids) == 0
}

func (p *eventDeadlinePipeline) release(ids []foundation.EntityID) {
	if len(ids) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, id := range ids {
		delete(p.inflight, id)
	}
}

func (p *eventDeadlinePipeline) warnDue(now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if now.Sub(p.warned) < time.Second {
		return false
	}
	p.warned = now
	return true
}

func (n *Node) runEventDeadlinePipeline(ctx context.Context) error {
	ticker := time.NewTicker(n.config.TickInterval)
	defer ticker.Stop()
	return n.runEventDeadlinePulses(ctx, ticker.C)
}

// runEventDeadlinePulses has one sampler and admits only a bounded number of
// windows. Each admitted window joins its jobs and validates its own publish
// before its cadence completion is counted. Shutdown joins every window.
func (n *Node) runEventDeadlinePulses(ctx context.Context, pulses <-chan time.Time) error {
	ctx, cancel := context.WithCancel(ctx)
	var windows sync.WaitGroup
	defer func() {
		cancel()
		windows.Wait()
	}()

	p := n.deadlinePipeline
	var sweptObservations time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case due, open := <-pulses:
			if !open {
				return nil
			}
			started := time.Now()
			n.sweepTickObservations(started, &sweptObservations)
			if !p.startWindow() {
				continue
			}
			n.load.movementTick.lag.Store(int64(started.Sub(due)))
			tickCtx, endTick := telemetry.StartWorkerSpan(ctx, "world.tick")
			var reserved map[foundation.EntityID]struct{}
			if n.config.EventDeadlinePipelineSelective {
				reserved = p.snapshotReservations()
			}
			sample, err := n.sampleDeadlineTick(tickCtx, tickCombined, reserved)
			if err != nil {
				endTick(err)
				n.finishEventDeadlineWindow(ctx, started, false, err)
				p.activeWindows.Add(-1)
				continue
			}
			ids, coalesced := p.reserve(&sample)
			windows.Add(1)
			go func() {
				defer windows.Done()
				defer p.activeWindows.Add(-1)
				defer p.release(ids)
				err := n.completeDeadlineTick(tickCtx, tickCombined, sample)
				endTick(err)
				n.finishEventDeadlineWindow(ctx, started, coalesced, err)
			}()
		}
	}
}

func (n *Node) finishEventDeadlineWindow(ctx context.Context, started time.Time, coalesced bool, err error) {
	p := n.deadlinePipeline
	if errors.Is(err, ErrInactiveCell) || errors.Is(err, errFrozenCell) {
		n.loaded.Store(false)
		p.unavailable.Add(1)
		return
	}
	if coalesced && err == nil {
		// Resampling only someone else's outstanding work contributes
		// neither an acknowledged job nor a successful Tick.
		p.coalesced.Add(1)
		return
	}
	n.load.finishCadence(true, false, time.Since(started), err)
	p.completed.Add(1)
	if err != nil {
		p.failed.Add(1)
		if ctx.Err() == nil && p.warnDue(time.Now()) {
			slog.Warn("durable deadline tick deferred", "node", n.member.Node, "error", err)
		}
	}
}

func (p *eventDeadlinePipeline) writeMetrics(out io.Writer) {
	const (
		counts   = "dwe_world_event_deadline_pipeline_total"
		inflight = "dwe_world_event_deadline_pipeline_inflight"
		capacity = "dwe_world_event_deadline_pipeline_capacity"
		jobWait  = "dwe_world_event_deadline_pipeline_job_wait_seconds"
	)
	io.WriteString(out, "# HELP "+counts+" Deadline ticker pulses, window admission outcomes, and work accounting. Job execution includes inventory recovery.\n# TYPE "+counts+" counter\n")
	for _, sample := range []struct {
		kind  string
		value *atomic.Uint64
	}{
		{"pulses", &p.pulses},
		{"window_backpressure", &p.windowBackpressure},
		{"completed", &p.completed},
		{"failed", &p.failed},
		{"coalesced", &p.coalesced},
		{"unavailable", &p.unavailable},
		{"accepted_jobs", &p.acceptedJobs},
		{"duplicate_rows", &p.duplicateRows},
		{"canonical_rows_suppressed", &p.suppressedBeforeRead},
		{"started_jobs", &p.startedJobs},
		{"finished_jobs", &p.finishedJobs},
	} {
		fmt.Fprintf(out, "%s{kind=%q} %d\n", counts, sample.kind, sample.value.Load())
	}
	io.WriteString(out, "# HELP "+inflight+" Current overlapping Tick windows and executing entity jobs.\n# TYPE "+inflight+" gauge\n")
	fmt.Fprintf(out, "%s{kind=\"windows\"} %d\n%s{kind=\"jobs\"} %d\n", inflight, p.activeWindows.Load(), inflight, p.activeJobs.Load())
	io.WriteString(out, "# HELP "+capacity+" Maximum overlapping Tick windows and concurrent entity jobs.\n# TYPE "+capacity+" gauge\n")
	fmt.Fprintf(out, "%s{kind=\"windows\"} %d\n%s{kind=\"jobs\"} %d\n", capacity, p.windowLimit, capacity, cap(p.jobSlots))
	io.WriteString(out, "# HELP "+jobWait+" Wait for a shared entity job slot.\n# TYPE "+jobWait+" histogram\n")
	writeDurationHistogram(out, jobWait, "", "", &p.jobWait)
}
