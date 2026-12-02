package meshnode

import (
	"runtime"
	runtimemetrics "runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
)

type loadCounters struct {
	movementTick           cadenceCounters
	eventPoll              cadenceCounters
	hybridCoalesced        uint64
	cadenceMu              sync.Mutex // logical lane counters and shared pass count are sampled together
	tickCatchupRetained    atomic.Uint64
	tickCatchupSkipped     atomic.Uint64
	standbyEarlyFences     atomic.Uint64
	tickStages             [tickStageCount]tickStageMetrics
	motionLockWait         [motionLockPathCount]durationHistogram
	motionPrelock          [prelockPhaseCount]durationHistogram
	motionBatches          motionBatchCounters
	motionVelocity         motionVelocityCounters
	workTickSample         workTickSampleMetrics
	deadlineIndex          deadlineIndexMetrics
	timerTargetFinalize    timerTargetFinalizeMetrics
	timerTopologyHint      timerTopologyHintMetrics
	eventProjection        eventProjectionMetrics
	replicaResetSelection  replicaSelectionCounters
	replicaLocalSelection  replicaSelectionCounters
	anchoredPlanWrites     atomic.Uint64
	anchoredPlanReplays    atomic.Uint64
	anchoredPlanFallbacks  atomic.Uint64
	anchoredPlanErrors     atomic.Uint64
	localReal              atomic.Int64
	handoffs               atomic.Uint64
	handoffFailures        atomic.Uint64
	handoffNanos           atomic.Int64
	handoffBatches         atomic.Uint64
	batchedHandoffs        atomic.Uint64
	handoffBatchRecoveries atomic.Uint64
	handoffBatchStages     [handoffBatchStageCount]tickStageMetrics
	handoffBatchPrepare    [handoffPreparePartCount]durationHistogram

	inflight   atomic.Int64
	aoiPairs   atomic.Int64
	wireBytes  atomic.Uint64
	crossCalls atomic.Uint64
	peerCalls  sync.Map // foundation.CellID to *atomic.Uint64
	entities   atomic.Pointer[entityCosts]

	mu       sync.Mutex
	previous loadSample
}

type cadenceCounts struct {
	attempts uint64
	failures uint64
}

type cadenceCounters struct {
	cadenceCounts
	length atomic.Int64
	lag    atomic.Int64
}

func (c *cadenceCounters) finish(elapsed time.Duration, err error) {
	c.length.Store(int64(elapsed))
	c.attempts++
	if err != nil {
		c.failures++
	}
}

func (c *loadCounters) finishCadence(motion, events bool, elapsed time.Duration, err error) {
	c.cadenceMu.Lock()
	defer c.cadenceMu.Unlock()
	if motion {
		c.movementTick.finish(elapsed, err)
	}
	if events {
		c.eventPoll.finish(elapsed, err)
	}
	if motion && events {
		c.hybridCoalesced++
	}
}

func (c *loadCounters) cadenceSnapshot() (motion, events cadenceCounts, coalesced uint64) {
	c.cadenceMu.Lock()
	defer c.cadenceMu.Unlock()
	return c.movementTick.cadenceCounts, c.eventPoll.cadenceCounts, c.hybridCoalesced
}

type spatialCost struct {
	Position foundation.Vec2
	Cost     float64
}

type entityCosts struct {
	Real         int
	Active       int
	Pending      int
	Histogram    []spatialCost
	MailboxDepth int

	topologyRevision int64
	sampledAt        time.Time
}

type loadSample struct {
	recorded time.Time
	wire     uint64
	calls    uint64
	pause    uint64
	cpu      float64
	peers    map[foundation.CellID]uint64
}

type loadReport struct {
	Cell            foundation.CellID
	TickDuration    time.Duration
	TickLag         time.Duration
	GCPause         time.Duration
	CPU             float64
	MemoryBytes     uint64
	Entities        entityCosts
	Ghosts          int
	Observers       int
	AOIPairs        int
	BytesPerSec     float64
	CrossRPCPerSec  float64
	HasRates        bool
	NeighborTraffic map[foundation.CellID]float64
}

func (c *loadCounters) noteCross(peer foundation.CellID) {
	c.crossCalls.Add(1)
	if peer == "" {
		return
	}
	counter, ok := c.peerCalls.Load(peer)
	if !ok {
		counter, _ = c.peerCalls.LoadOrStore(peer, new(atomic.Uint64))
	}
	counter.(*atomic.Uint64).Add(1)
}

func (n *Node) collectCosts(records []authority.Record, topologyRevision int64) {
	costs := &entityCosts{topologyRevision: topologyRevision}
	const maxSamples = 128
	stride := max(1, (len(records)+maxSamples-1)/maxSamples)
	for _, record := range records {
		if !n.owns(record) || record.Deleted {
			continue
		}
		costs.Real++
		pending := len(record.Timers)
		costs.Pending += pending
		cost := 1 + float64(pending)
		if record.State.Velocity != (foundation.Vec2{}) {
			cost++
			costs.Active++
		}
		if record.Migration != nil && unfinished(record.Migration.Stage) {
			costs.MailboxDepth++
		}
		if (costs.Real-1)%stride == 0 {
			costs.Histogram = append(costs.Histogram, spatialCost{Position: record.State.Position, Cost: cost})
		}
	}
	// Retain the monotonic clock for measuring age in this process. The
	// receiver of the V4 response checks the serialized wall time separately.
	costs.sampledAt = time.Now()
	n.load.entities.Store(costs)
}

func (n *Node) loadReport() loadReport {
	c := &n.load
	result := loadReport{
		Cell: n.member.Cell, TickDuration: time.Duration(c.movementTick.length.Load()), TickLag: time.Duration(c.movementTick.lag.Load()),
		Observers: int(c.inflight.Load()), AOIPairs: int(c.aoiPairs.Load()),
	}
	if costs := c.entities.Load(); costs != nil {
		result.Entities = *costs
	}
	result.Ghosts = n.cache.ReplicaCount()
	c.mu.Lock()
	defer c.mu.Unlock()
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	result.MemoryBytes = memory.HeapInuse
	samples := []runtimemetrics.Sample{{Name: "/cpu/classes/user:cpu-seconds"}}
	runtimemetrics.Read(samples)
	var cpu float64
	if samples[0].Value.Kind() == runtimemetrics.KindFloat64 {
		cpu = samples[0].Value.Float64()
	}
	next := loadSample{recorded: time.Now(), calls: c.crossCalls.Load(), wire: c.wireBytes.Load(),
		pause: memory.PauseTotalNs, cpu: cpu, peers: make(map[foundation.CellID]uint64)}
	c.peerCalls.Range(func(key, counter any) bool {
		next.peers[key.(foundation.CellID)] = counter.(*atomic.Uint64).Load()
		return true
	})

	previous := c.previous
	// Keep one rolling interval; frequent health requests must not erase rates.
	if previous.recorded.IsZero() || next.recorded.Sub(previous.recorded) >= 100*time.Millisecond {
		c.previous = next
	}
	interval := next.recorded.Sub(previous.recorded)
	if !previous.recorded.IsZero() && interval > 0 {
		seconds := interval.Seconds()
		result.GCPause = time.Duration(next.pause - previous.pause)
		result.CPU = max(0, (next.cpu-previous.cpu)/seconds)
		result.BytesPerSec = float64(next.wire-previous.wire) / seconds
		result.CrossRPCPerSec = float64(next.calls-previous.calls) / seconds
		result.HasRates = true
		result.NeighborTraffic = make(map[foundation.CellID]float64, len(next.peers))
		for cell, total := range next.peers {
			if cell != n.member.Cell {
				result.NeighborTraffic[cell] = float64(total-previous.peers[cell]) / seconds
			}
		}
	}
	return result
}
