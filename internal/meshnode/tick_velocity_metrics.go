package meshnode

import (
	"fmt"
	"io"
	"sync/atomic"
	"time"
)

type tickVelocityAgeMetrics struct {
	rejectedCanceled, rejectedClosed, rejectedFull    atomic.Uint64
	enqueueToClaim, enqueueToAbandon                  durationHistogram
	claimToPublished, claimToError, claimToScalarExit durationHistogram
}

func (r *tickVelocityRequest) observeClaimAge(histogram *durationHistogram, at time.Time) {
	histogram.observe(at.Sub(r.ageAt))
	r.ageAt = at
}

// The first result available to the waiting handler ends its observation.
// A canceled handler may leave an active reservation and the store write can
// still finish. That later write updates the existing outcome counters.
func (r *tickVelocityRequest) observeResultAge(histogram *durationHistogram) {
	if !r.ageAt.IsZero() {
		histogram.observe(time.Since(r.ageAt))
		r.ageAt = time.Time{}
	}
}

func (m *tickVelocityAgeMetrics) writeMetrics(out io.Writer) {
	const rejection = "dwe_world_motion_tick_velocity_admission_reject_total"
	io.WriteString(out, "# HELP "+rejection+" Guarded velocity requests rejected at Worker queue admission.\n# TYPE "+rejection+" counter\n")
	fmt.Fprintf(out, "%s{reason=\"canceled\"} %d\n", rejection, m.rejectedCanceled.Load())
	fmt.Fprintf(out, "%s{reason=\"closed\"} %d\n", rejection, m.rejectedClosed.Load())
	fmt.Fprintf(out, "%s{reason=\"full\"} %d\n", rejection, m.rejectedFull.Load())
	const age = "dwe_world_motion_tick_velocity_age_seconds"
	io.WriteString(out, "# HELP "+age+" Worker queue ages through Tick or scalar claims, first local outcomes and confirmed Tick publication. Scalar exit includes errors.\n# TYPE "+age+" histogram\n")
	writeDurationHistogram(out, age, "stage", "enqueue_to_claim", &m.enqueueToClaim)
	writeDurationHistogram(out, age, "stage", "enqueue_to_abandon", &m.enqueueToAbandon)
	writeDurationHistogram(out, age, "stage", "claim_to_published", &m.claimToPublished)
	writeDurationHistogram(out, age, "stage", "claim_to_error", &m.claimToError)
	writeDurationHistogram(out, age, "stage", "claim_to_scalar_exit", &m.claimToScalarExit)
}
