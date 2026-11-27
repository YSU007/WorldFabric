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
	handoffBatchTargetFinalize
	handoffBatchFinalizeWitness
	handoffBatchDirect
	handoffBatchDirectWitness
	handoffBatchStageCount
)

var handoffBatchStageNames = [handoffBatchStageCount]string{
	handoffBatchPrepare:         "prepare",
	handoffBatchFreeze:          "freeze_transfer", // Retained for dashboards of earlier workers.
	handoffBatchReady:           "peer_ready",
	handoffBatchCommit:          "commit",
	handoffBatchActivate:        "peer_activate",
	handoffBatchTargetFinalize:  "peer_finalize",
	handoffBatchFinalizeWitness: "finalize_witness",
	handoffBatchDirect:          "peer_direct_handoff",
	handoffBatchDirectWitness:   "direct_handoff_witness",
}

type handoffPreparePart uint8

const (
	handoffPrepareStripeWait handoffPreparePart = iota
	handoffPrepareAuthorityStore
	handoffPreparePartCount
)

func (c *loadCounters) observeHandoffBatchStage(stage handoffBatchStage, started time.Time, err error) {
	c.handoffBatchStages[stage].observe(time.Since(started), err)
}

func (c *loadCounters) writeHandoffBatchStageMetrics(out io.Writer) {
	writeStageMetrics(out, "dwe_world_handoff_batch_stage_duration_seconds", "dwe_world_handoff_batch_stage_failures_total",
		"source handoff batch", handoffBatchStageNames[:], c.handoffBatchStages[:])
	const metric = "dwe_world_handoff_batch_prepare_duration_seconds"
	io.WriteString(out, "# HELP "+metric+" Source handoff preparation time waiting for entity stripes or calling the authority store while holding them.\n# TYPE "+metric+" histogram\n")
	writeDurationHistogram(out, metric, "part", "stripe_wait", &c.handoffBatchPrepare[handoffPrepareStripeWait])
	writeDurationHistogram(out, metric, "part", "authority_store", &c.handoffBatchPrepare[handoffPrepareAuthorityStore])
}
