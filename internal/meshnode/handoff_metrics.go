package meshnode

import (
	"io"
	"time"
)

type handoffBatchStage uint8

const (
	handoffBatchPrepare handoffBatchStage = iota
	handoffBatchFreeze
	handoffBatchReady
	handoffBatchCommit
	handoffBatchActivate
	handoffBatchStageCount
)

var handoffBatchStageNames = [handoffBatchStageCount]string{
	handoffBatchPrepare:  "prepare",
	handoffBatchFreeze:   "freeze_transfer", // Retained for dashboards of earlier workers.
	handoffBatchReady:    "peer_ready",
	handoffBatchCommit:   "commit",
	handoffBatchActivate: "peer_activate",
}

func (c *loadCounters) observeHandoffBatchStage(stage handoffBatchStage, started time.Time, err error) {
	c.handoffBatchStages[stage].observe(time.Since(started), err)
}

func (c *loadCounters) writeHandoffBatchStageMetrics(out io.Writer) {
	writeStageMetrics(out, "dwe_world_handoff_batch_stage_duration_seconds", "dwe_world_handoff_batch_stage_failures_total",
		"source handoff batch", handoffBatchStageNames[:], c.handoffBatchStages[:])
}
