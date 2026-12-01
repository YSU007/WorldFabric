package authority

import (
	"math"
	"sync"

	"distributed_world_engine/engine/foundation"
)

const (
	relativeMotionMemoSlots  = 16_384
	relativeMotionMemoShards = 64
)

type relativeMotionProof struct {
	id                   foundation.EntityID
	epoch                foundation.Epoch
	baseRevision         int64
	fence                [16]byte
	version, viewVersion foundation.Version
	origin, velocity     [2]uint64
}

type relativeMotionPrefix struct {
	proof    relativeMotionProof
	position foundation.Vec2
	steps    uint8
}

type relativeMotionMemoStats struct {
	rows, hits, iterations uint64
}

type relativeMotionMemoShard struct {
	mu    sync.Mutex
	slots [relativeMotionMemoSlots / relativeMotionMemoShards]relativeMotionPrefix
	stats relativeMotionMemoStats
}

// relativeMotionMemo keeps only derived coordinates in a fixed arena. Each
// memo belongs to exactly one immutable V5 layout and its pinned bounds.
type relativeMotionMemo struct {
	bounds foundation.Bounds
	shards [relativeMotionMemoShards]relativeMotionMemoShard
}

func (m *relativeMotionMemo) resolve(base *Record, entry compactMotionEntry) (foundation.Vec2, error) {
	proof := relativeMotionProof{
		id: entry.id, epoch: base.Authority.Epoch, baseRevision: base.Revision, fence: entry.fence,
		version: base.State.Version, viewVersion: base.State.ViewVersion,
		origin:   exactVectorBits(base.State.Position),
		velocity: exactVectorBits(base.State.Velocity),
	}
	index := uint64(entry.id) % relativeMotionMemoSlots
	shard := &m.shards[index%relativeMotionMemoShards]
	slot := &shard.slots[index/relativeMotionMemoShards]
	shard.mu.Lock()
	defer shard.mu.Unlock()

	position, steps := base.State.Position, uint8(0)
	exact := slot.proof == proof
	if exact && slot.steps <= entry.steps {
		position, steps = slot.position, slot.steps
	}
	remaining := entry.steps - steps
	position, err := replayRelativeMotion(entry.id, position, base.State.Velocity, m.bounds, remaining)
	if err != nil {
		return foundation.Vec2{}, err
	}
	if !exact || slot.steps < entry.steps {
		*slot = relativeMotionPrefix{proof: proof, position: position, steps: entry.steps}
	}
	shard.stats.rows++
	if steps != 0 {
		shard.stats.hits++
	}
	shard.stats.iterations += uint64(remaining)
	return position, nil
}

func exactVectorBits(v foundation.Vec2) [2]uint64 {
	return [2]uint64{math.Float64bits(v.X), math.Float64bits(v.Y)}
}

func (m *relativeMotionMemo) stats() relativeMotionMemoStats {
	var stats relativeMotionMemoStats
	if m == nil {
		return stats
	}
	for i := range m.shards {
		shard := &m.shards[i]
		shard.mu.Lock()
		stats.rows += shard.stats.rows
		stats.hits += shard.stats.hits
		stats.iterations += shard.stats.iterations
		shard.mu.Unlock()
	}
	return stats
}
