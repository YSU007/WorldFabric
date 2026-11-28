package meshnode

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
)

const (
	maxMotionVelocityProofs = 512
	maxMotionVelocityBytes  = 2 << 20
	motionVelocityProofTTL  = 250 * time.Millisecond
)

// Mutations of a generation hold Node.motionMu exclusively. Concurrent
// requests remove proofs under a shared Node.motionMu and the cache mutex.
type motionVelocityProofs struct {
	mu      sync.Mutex
	rows    map[foundation.EntityID]authority.MotionVelocityProof
	bytes   int
	expires time.Time
}

func (c *motionVelocityProofs) clear() {
	c.rows = nil
	c.bytes = 0
	c.expires = time.Time{}
}

func (c *motionVelocityProofs) remember(id foundation.EntityID, proof authority.MotionVelocityProof) {
	size := proof.ByteSize()
	if len(c.rows) >= maxMotionVelocityProofs || size > maxMotionVelocityBytes-c.bytes {
		return
	}
	if c.rows == nil {
		c.rows = make(map[foundation.EntityID]authority.MotionVelocityProof)
		c.expires = time.Now().Add(motionVelocityProofTTL)
	}
	if old, exists := c.rows[id]; exists {
		c.bytes -= old.ByteSize()
	}
	c.rows[id] = proof
	c.bytes += size
}

func (c *motionVelocityProofs) take(id foundation.EntityID, now time.Time) (authority.MotionVelocityProof, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rows == nil {
		return authority.MotionVelocityProof{}, false
	}
	if !now.Before(c.expires) {
		c.clear()
		return authority.MotionVelocityProof{}, false
	}
	proof, found := c.rows[id]
	if found {
		delete(c.rows, id)
		c.bytes -= proof.ByteSize()
	}
	return proof, found
}

type motionVelocityCounters struct {
	hit             atomic.Uint64
	noProof         atomic.Uint64
	inapplicable    atomic.Uint64
	compareFallback atomic.Uint64
	unknown         atomic.Uint64
	lockHeld        durationHistogram
}

func (c *motionVelocityCounters) writeMetrics(out io.Writer, enabled bool) {
	const duration = "dwe_world_guarded_velocity_lock_held_seconds"
	fmt.Fprintf(out, "# HELP %s Time holding the local authority stripe and motion read lock for guarded velocity writes.\n# TYPE %s histogram\n", duration, duration)
	writeDurationHistogram(out, duration, "path", "command", &c.lockHeld)
	if !enabled {
		return
	}
	const outcome = "dwe_world_motion_ack_velocity_total"
	fmt.Fprintf(out, "# HELP %s Local guarded velocity proof outcomes.\n# TYPE %s counter\n", outcome, outcome)
	for _, result := range []struct {
		name string
		n    *atomic.Uint64
	}{
		{"hit", &c.hit}, {"no_proof", &c.noProof}, {"inapplicable", &c.inapplicable},
		{"compare_fallback", &c.compareFallback}, {"unknown", &c.unknown},
	} {
		fmt.Fprintf(out, "%s{outcome=%q} %d\n", outcome, result.name, result.n.Load())
	}
}
