package workload

import (
	"context"
	"fmt"
	"time"

	"distributed_world_engine/profiles/mmo"
)

type supplierCaptureCounters interface {
	SupplierSnapshots() uint64
	SupplierDeltaStats() (frames, changes, resets, fallbacks uint64)
}

// MMOSupplierCapture records successful whole-world captures and their constituent supplier frames.
type MMOSupplierCapture struct {
	Snapshots uint64                `json:"snapshots"`
	Delta     SupplierDeltaEvidence `json:"delta"`
}

// MMOEstablishedAOI records exactly one attempted setup capture, outside the offered rounds.
type MMOEstablishedAOI struct {
	StartedUnixNS      int64              `json:"started_unix_ns"`
	FinishedUnixNS     int64              `json:"finished_unix_ns"`
	ElapsedNS          int64              `json:"elapsed_ns"`
	ProjectionRevision int64              `json:"projection_revision"`
	Rows               int                `json:"rows"`
	HTTP               HTTPMetrics        `json:"http"`
	Supplier           MMOSupplierCapture `json:"supplier"`
	Error              string             `json:"error,omitempty"`
}

func readSupplierCapture(stats supplierCaptureCounters) MMOSupplierCapture {
	frames, changes, resets, fallbacks := stats.SupplierDeltaStats()
	return MMOSupplierCapture{Snapshots: stats.SupplierSnapshots(),
		Delta: SupplierDeltaEvidence{Frames: frames, Changes: changes, Resets: resets, FallbackSnapshots: fallbacks}}
}

func (a MMOSupplierCapture) subtract(b MMOSupplierCapture) MMOSupplierCapture {
	return MMOSupplierCapture{Snapshots: a.Snapshots - b.Snapshots, Delta: SupplierDeltaEvidence{
		Frames: a.Delta.Frames - b.Delta.Frames, Changes: a.Delta.Changes - b.Delta.Changes,
		Resets: a.Delta.Resets - b.Delta.Resets, FallbackSnapshots: a.Delta.FallbackSnapshots - b.Delta.FallbackSnapshots,
	}}
}

func (s *mmoScenario) establishAOI(ctx context.Context) (err error) {
	evidence := &MMOEstablishedAOI{ProjectionRevision: s.report.MMOSetupProjectionRevision}
	s.report.MMOEstablishedAOI = evidence
	start := time.Now()
	evidence.StartedUnixNS = start.UnixNano()
	stats, available := s.runtime.(supplierCaptureCounters)
	var httpBefore HTTPMetrics
	if s.network != nil {
		httpBefore = s.network.snapshot()
	}
	defer func() {
		end := time.Now()
		elapsed := end.Sub(start)
		evidence.FinishedUnixNS, evidence.ElapsedNS = end.UnixNano(), int64(elapsed)
		if s.network != nil {
			evidence.HTTP = s.network.snapshot().subtract(httpBefore, elapsed)
		}
		if err != nil {
			evidence.Error = err.Error()
		}
		s.setup.record("establish_aoi_frame", elapsed, err)
	}()
	if !available || s.network == nil || evidence.ProjectionRevision <= 0 || s.report.WorldNodes <= 0 {
		return fmt.Errorf("establish MMO AOI: missing network counters or completed projection barrier")
	}
	before := readSupplierCapture(stats)
	frame, err := s.game.OpenObservationFrame(ctx)
	evidence.Supplier = readSupplierCapture(stats).subtract(before)
	if err != nil {
		return fmt.Errorf("establish MMO AOI: %w", err)
	}
	evidence.Rows = frame.Len()
	want := MMOSupplierCapture{Snapshots: 1, Delta: SupplierDeltaEvidence{Resets: uint64(s.report.WorldNodes)}}
	if evidence.Rows != s.config.Entities || evidence.Supplier != want {
		return fmt.Errorf("establish MMO AOI: got %d rows and %+v, expected %d rows and %+v",
			evidence.Rows, evidence.Supplier, s.config.Entities, want)
	}
	return nil
}

func (s *mmoScenario) openMeasuredFrame(ctx context.Context, round int) (*mmo.ObservationFrame, error) {
	if !s.config.MMOEstablishedAOI || round != 0 {
		return s.openObservationFrame(ctx)
	}
	// Setup already required the same Runtime to provide scoped counters.
	stats := s.runtime.(supplierCaptureCounters)
	before := readSupplierCapture(stats)
	frame, err := s.openObservationFrame(ctx)
	delta := readSupplierCapture(stats).subtract(before)
	s.report.MMOFirstFrameSupplier = &delta
	return frame, err
}
