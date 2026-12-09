package meshnode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

const (
	maxBoundaryNeighbors  = 8
	boundaryGhostParallel = 2
	boundaryGhostRefresh  = 500 * time.Millisecond
	boundaryRefreshBudget = 400 * time.Millisecond
	boundaryPeerBudget    = 95 * time.Millisecond
)

type boundaryGhosts struct {
	cache   *meshreplica.ObservationCache
	current atomic.Pointer[boundaryGhostSnapshot]
	closed  atomic.Bool
	hits    atomic.Uint64
	failed  atomic.Uint64
	traffic boundaryGhostTraffic
}

type boundaryGhostTraffic struct {
	mu               sync.Mutex
	bytes, responses uint64
}

func (t *boundaryGhostTraffic) received(bytes int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.bytes += uint64(bytes)
	t.responses++
}

func (t *boundaryGhostTraffic) sample() (bytes, responses uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.bytes, t.responses
}

type boundaryGhostSnapshot struct {
	strips    map[foundation.CellID]boundaryGhostHold
	sampledAt time.Time
	revision  int64
	bands     []boundaryBand
}

type boundaryBand struct {
	cell   foundation.CellID
	node   foundation.NodeID
	bounds foundation.Bounds
}

type boundaryGhostHold struct {
	band       boundaryBand
	source     meshreplica.RegionSource
	observer   string
	rows       int
	eventViews []boundaryGhostEventView
}

// A slot preserves a bounded observer identity across topology changes.
// Releasing a slot drops its supplier scope before admitting another one.
type boundaryGhostSlot struct {
	observer string
	serial   uint64
	band     boundaryBand
	source   meshreplica.RegionSource
}

func newBoundaryGhosts(maxAge time.Duration, release func(meshreplica.RegionSource, string)) *boundaryGhosts {
	return &boundaryGhosts{cache: meshreplica.NewObservationCache(
		maxBoundaryNeighbors, maxBoundaryNeighbors, min(maxAge, 2*boundaryGhostRefresh), release,
	)}
}

func (b *boundaryGhosts) close() {
	b.closed.Store(true)
	b.current.Store(nil)
	b.cache.Close()
}

func (n *Node) runBoundaryGhosts(ctx context.Context) {
	defer n.boundaryGhosts.current.Store(nil)
	ticker := time.NewTicker(boundaryGhostRefresh)
	defer ticker.Stop()
	var slots [maxBoundaryNeighbors]boundaryGhostSlot
	for round := uint64(0); ctx.Err() == nil && !n.boundaryGhosts.closed.Load(); round++ {
		n.refreshBoundaryGhosts(ctx, &slots, round)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (n *Node) refreshBoundaryGhosts(ctx context.Context, slots *[maxBoundaryNeighbors]boundaryGhostSlot, round uint64) {
	b := n.boundaryGhosts
	ctx, cancel := context.WithTimeout(ctx, boundaryRefreshBudget)
	defer cancel()
	top, err := n.currentTopology(ctx)
	if err != nil {
		n.publishBoundaryGhosts(nil)
		b.failed.Add(1)
		return
	}
	var bands []boundaryBand
	if local, err := n.activeAssignment(top); err == nil {
		bands = boundaryBands(top, local, n.config.BoundaryGhostMargin)
	}
	// Make capacity available before any new pull. The exact revision also
	// invalidates holds when staged geometry first freezes a cell.
	for i := range slots {
		if i >= len(bands) || slots[i].band != bands[i] || slots[i].source.Revision != top.revision {
			slots[i].release(n)
		}
	}
	var available [maxBoundaryNeighbors]boundaryGhostHold
	var workers sync.WaitGroup
	for lane := range min(boundaryGhostParallel, len(bands)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for offset := lane; offset < len(bands) && ctx.Err() == nil; offset += boundaryGhostParallel {
				// A slow pair cannot always occupy the earliest slots in
				// the bounded pass when the cluster is degraded.
				i := (int(round%uint64(len(bands))) + offset) % len(bands)
				hold, err := n.pullBoundaryGhost(ctx, top, bands[i], &slots[i])
				if err != nil {
					b.failed.Add(1)
					continue
				}
				available[i] = hold
			}
		}()
	}
	workers.Wait()
	next := &boundaryGhostSnapshot{
		strips: make(map[foundation.CellID]boundaryGhostHold, len(bands)), revision: top.revision, bands: bands,
	}
	if n.topology.Load() == top && !b.closed.Load() {
		for _, hold := range available {
			if hold.observer != "" {
				next.strips[hold.band.cell] = hold
			}
		}
	}
	next.sampledAt = time.Now().UTC()
	n.publishBoundaryGhosts(next)
	if b.closed.Load() {
		b.current.Store(nil)
	}
}

func (n *Node) pullBoundaryGhost(ctx context.Context, top *meshTopology, band boundaryBand, slot *boundaryGhostSlot) (boundaryGhostHold, error) {
	ctx, cancel := context.WithTimeout(ctx, boundaryPeerBudget)
	defer cancel()
	// Read only the selected member. No global member list or request-path
	// membership mutex is part of this background work.
	peer, err := n.store.Member(ctx, band.node)
	if err != nil {
		if errors.Is(err, authority.ErrNoMember) {
			slot.release(n)
		}
		return boundaryGhostHold{}, err
	}
	if peer.Cell != band.cell {
		slot.release(n)
		return boundaryGhostHold{}, ErrStaleAuthority
	}
	source := replicaRegionSource(top, peer, true)
	if slot.source != source {
		slot.release(n)
		slot.band, slot.source = band, source
	}
	if slot.observer == "" {
		slot.observer, err = randomID()
		if err != nil {
			return boundaryGhostHold{}, err
		}
	}
	attempt, err := n.boundaryGhosts.cache.Begin(slot.operation(n))
	if err != nil {
		return boundaryGhostHold{}, err
	}
	defer attempt.Abort()
	replicas, err := attempt.PullSelected(ctx, source, mesh.ReplicaRequest{Bounds: band.bounds},
		func(ctx context.Context, leaseID string, until int64, req mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
			if leaseID == "" || until == 0 || n.topology.Load() != top {
				return mesh.ReplicaFrame{}, meshreplica.ErrObservationStale
			}
			req.TopologyVersion = source.Version
			frame, size, err := n.requestLeasedReplicaFrame(ctx, peer, source, leaseID, until, req)
			if err != nil {
				return mesh.ReplicaFrame{}, err
			}
			n.boundaryGhosts.traffic.received(size)
			return checkReplicaSource(peer, frame)
		})
	if err != nil {
		if errors.Is(err, meshreplica.ErrObservationStale) || errors.Is(err, ErrStaleAuthority) {
			slot.release(n)
		}
		return boundaryGhostHold{}, err
	}
	err = attempt.Commit(ctx, func(candidate meshreplica.RegionSource) bool {
		return candidate == source && n.topology.Load() == top && !n.boundaryGhosts.closed.Load()
	})
	if err != nil {
		return boundaryGhostHold{}, err
	}
	hold := boundaryGhostHold{band: band, source: source, observer: slot.observer, rows: len(replicas)}
	if n.lifecycleJournal() != nil {
		hold.eventViews = boundaryGhostEventViews(replicas)
	}
	return hold, nil
}

func (s *boundaryGhostSlot) operation(n *Node) mesh.ObserverOperation {
	s.serial++
	return mesh.ObserverOperation{
		World: n.config.World, Space: n.config.Space, ID: s.observer, Serial: s.serial,
		ValidUntilUnixMS: time.Now().Add(meshreplica.SupplierRequestLife).UnixMilli(),
	}
}

func (s *boundaryGhostSlot) release(n *Node) {
	if s.observer != "" && s.source.Key != "" {
		_ = n.boundaryGhosts.cache.Release(context.Background(), s.operation(n))
	}
	s.band, s.source = boundaryBand{}, meshreplica.RegionSource{}
}

func boundaryBands(top *meshTopology, local mesh.Assignment, margin float64) []boundaryBand {
	expanded := foundation.Bounds{
		Min: foundation.Vec2{X: local.Bounds.Min.X - margin, Y: local.Bounds.Min.Y - margin},
		Max: foundation.Vec2{X: local.Bounds.Max.X + margin, Y: local.Bounds.Max.Y + margin},
	}
	// Clipping against a finite world keeps even very large finite
	// margins representable after Float64 addition.
	expanded = clipBoundaryBounds(expanded, top.value.Bounds)
	var bands []boundaryBand
	for _, id := range top.partition.Intersect(nil, expanded) {
		if id == local.Cell {
			continue
		}
		if _, frozen := top.frozen[id]; frozen {
			continue
		}
		peer := top.byCell[id]
		bands = append(bands, boundaryBand{cell: id, node: peer.Node, bounds: clipBoundaryBounds(expanded, peer.Bounds)})
		if len(bands) == maxBoundaryNeighbors {
			break
		}
	}
	return bands
}

func clipBoundaryBounds(a, b foundation.Bounds) foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: max(a.Min.X, b.Min.X), Y: max(a.Min.Y, b.Min.Y)},
		Max: foundation.Vec2{X: min(a.Max.X, b.Max.X), Y: min(a.Max.Y, b.Max.Y)},
	}
}

func (b *boundaryGhosts) read(peer mesh.Member, cellBounds foundation.Bounds, source meshreplica.RegionSource, want mesh.ReplicaRequest) ([]ghost.Replica, bool) {
	if want.GlobalKind != "" || len(want.Regions) != 0 || want.ChunkCoverage != nil || b.closed.Load() {
		return nil, false
	}
	snapshot := b.current.Load()
	if snapshot == nil {
		return nil, false
	}
	hold, found := snapshot.strips[peer.Cell]
	if !found || hold.source != source || hold.band.node != peer.Node {
		return nil, false
	}
	// The caller already identified this exact supplier from the witnessed
	// topology. Any uncovered part takes the usual complete regional query.
	return b.cache.FreshRectangle(hold.observer, source, hold.band.bounds,
		clipBoundaryBounds(want.Bounds, cellBounds))
}

func (s *boundaryGhostSnapshot) counts() (strips, replicas int) {
	if s != nil {
		strips = len(s.strips)
		for _, hold := range s.strips {
			replicas += hold.rows
		}
	}
	return strips, replicas
}

func (b *boundaryGhosts) writeMetrics(out io.Writer) {
	strips, replicas := b.current.Load().counts()
	gauge := func(name, help string, value int) {
		fmt.Fprintf(out, "# HELP %[1]s %[2]s\n# TYPE %[1]s gauge\n%[1]s %[3]d\n", name, help, value)
	}
	gauge("dwe_world_boundary_ghost_strips", "Admitted remote strips from the last completed boundary refresh.", strips)
	gauge("dwe_world_boundary_ghost_replicas", "Public Ghost rows admitted in the last completed boundary refresh.", replicas)
	bytes, responses := b.traffic.sample()
	fmt.Fprintf(out, "# HELP dwe_world_boundary_ghost_payload_bytes_total Received application body bytes from decoded boundary supplier replies.\n# TYPE dwe_world_boundary_ghost_payload_bytes_total counter\ndwe_world_boundary_ghost_payload_bytes_total %d\n", bytes)
	fmt.Fprintf(out, "# HELP dwe_world_boundary_ghost_payload_responses_total Decoded replies to Worker-owned boundary supplier reads.\n# TYPE dwe_world_boundary_ghost_payload_responses_total counter\ndwe_world_boundary_ghost_payload_responses_total %d\n", responses)
	fmt.Fprintf(out, "# HELP dwe_world_boundary_ghost_aoi_hits_total Remote contributions served from a fresh Worker-owned strip.\n# TYPE dwe_world_boundary_ghost_aoi_hits_total counter\ndwe_world_boundary_ghost_aoi_hits_total %d\n", b.hits.Load())
	fmt.Fprintf(out, "# HELP dwe_world_boundary_ghost_refresh_failures_total Boundary discovery or supplier refresh failures.\n# TYPE dwe_world_boundary_ghost_refresh_failures_total counter\ndwe_world_boundary_ghost_refresh_failures_total %d\n", b.failed.Load())
}
