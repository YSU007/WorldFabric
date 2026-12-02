package meshnode

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestTickVelocityAgeRecordsFirstLocalResult(t *testing.T) {
	q := newTickVelocityQueue(tickVelocityLimit)
	ctx := context.Background()
	cancelable, cancel := context.WithCancel(ctx)
	defer cancel()
	confirmed := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(1, "confirmed"))
	inFlight := queueTickVelocity(t, q, cancelable, queuedTickVelocityInput(2, "cancel-after-claim"))
	confirmed.ageAt = time.Now().Add(-2 * time.Second)
	rows := []authority.Record{{Authority: mesh.Authority{Entity: 1}}, {Authority: mesh.Authority{Entity: 2}}}
	dispatched, fallback := q.claim(rows, nil)
	if len(dispatched) != 2 || len(fallback) != 0 {
		t.Fatal("both requests must be claimed by the Tick")
	}
	q.complete(confirmed, rows[0].Authority, nil)
	inFlight.ageAt = time.Now().Add(-2 * time.Second)
	cancel()
	if reply := q.wait(inFlight, time.Time{}); !errors.Is(reply.err, authoritykv.ErrResultUnknown) {
		t.Fatalf("active cancellation = %v", reply.err)
	}
	q.complete(inFlight, rows[1].Authority, nil) // A late result still updates authoritative outcome counts.
	if q.applied.Load() != 2 {
		t.Fatal("late confirmation was not counted")
	}

	expired := queueTickVelocity(t, q, ctx, queuedTickVelocityInput(3, "expiry"))
	if !q.claimExpired(expired) {
		t.Fatal("waiting request could not transition to the scalar path")
	}
	q.finishFallback(expired)
	for i := range tickVelocityBacklog {
		queueTickVelocity(t, q, ctx, queuedTickVelocityInput(foundation.EntityID(4+i), "pending"))
	}
	if _, err := q.enqueue(ctx, queuedTickVelocityInput(70, "full")); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("full admission = %v", err)
	}
	q.close()
	if _, err := q.enqueue(ctx, queuedTickVelocityInput(70, "closed")); !errors.Is(err, authoritykv.ErrUnavailable) {
		t.Fatalf("closed admission = %v", err)
	}
	if _, err := q.enqueue(cancelable, queuedTickVelocityInput(70, "canceled")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission = %v", err)
	}

	var output strings.Builder
	q.writeMetrics(&output)
	for _, want := range []string{
		`dwe_world_motion_tick_velocity_admission_reject_total{reason="full"} 1`,
		`dwe_world_motion_tick_velocity_admission_reject_total{reason="closed"} 1`,
		`dwe_world_motion_tick_velocity_admission_reject_total{reason="canceled"} 1`,
		`dwe_world_motion_tick_velocity_age_seconds_count{stage="enqueue_to_claim"} 3`,
		`dwe_world_motion_tick_velocity_age_seconds_count{stage="enqueue_to_abandon"} 64`,
		`dwe_world_motion_tick_velocity_age_seconds_count{stage="claim_to_published"} 1`,
		`dwe_world_motion_tick_velocity_age_seconds_count{stage="claim_to_scalar_exit"} 1`,
		`dwe_world_motion_tick_velocity_age_seconds_count{stage="claim_to_error"} 1`,
		`dwe_world_motion_tick_velocity_age_seconds_bucket{stage="claim_to_error",le="1"} 0`,
		`dwe_world_motion_tick_velocity_age_seconds_bucket{stage="claim_to_error",le="+Inf"} 1`,
	} {
		if !strings.Contains(output.String(), want+"\n") {
			t.Errorf("missing metric %s", want)
		}
	}
	if q.age.enqueueToClaim.nanos.Load() < uint64(2*time.Second) {
		t.Fatal("waiting age did not reach the claim observation")
	}
}
