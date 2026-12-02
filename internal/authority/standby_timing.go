package authority

import (
	"log/slog"
	"time"

	"distributed_world_engine/engine/foundation"
)

type standbyTiming struct {
	started                         time.Time
	control, reserve, retarget      time.Duration
	markers, records, stage, commit time.Duration
	publish, window, checkpoint     time.Duration
	markerReads, recordReads        int
	stageAttempts, commitAttempts   int
	acknowledgedPages, preparedRows int
	budgetSplits                    int
}

func (t *standbyTiming) log(source, target foundation.NodeID, err error) {
	if t.reserve == 0 && t.markerReads == 0 && t.retarget == 0 && t.publish == 0 {
		return
	}
	// The row staging measurement includes physical translation and the
	// backend call. Report its local part separately from the commit time.
	slog.Info("standby recovery attempt measured", "source", source, "target", target, "error", err,
		"total_ns", time.Since(t.started).Nanoseconds(), "control_ns", t.control.Nanoseconds(),
		"reserve_ns", t.reserve.Nanoseconds(), "retarget_ns", t.retarget.Nanoseconds(),
		"marker_ns", t.markers.Nanoseconds(), "record_ns", t.records.Nanoseconds(),
		"plan_ns", (t.stage - t.commit).Nanoseconds(), "commit_ns", t.commit.Nanoseconds(),
		"publish_ns", t.publish.Nanoseconds(), "window_ns", t.window.Nanoseconds(), "checkpoint_ns", t.checkpoint.Nanoseconds(),
		"marker_reads", t.markerReads, "record_reads", t.recordReads,
		"stage_attempts", t.stageAttempts, "commit_attempts", t.commitAttempts,
		"acknowledged_pages", t.acknowledgedPages, "prepared_rows", t.preparedRows, "budget_splits", t.budgetSplits)
}
