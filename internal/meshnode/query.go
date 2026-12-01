package meshnode

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) Query(ctx context.Context, bounds foundation.Bounds) ([]entity.View, error) {
	return n.querySelected(ctx, mesh.ReplicaRequest{Bounds: bounds})
}

func (n *Node) querySelected(ctx context.Context, selection mesh.ReplicaRequest) ([]entity.View, error) {
	return n.queryRegions(ctx, selection, nil)
}

func (n *Node) queryRegions(ctx context.Context, selection mesh.ReplicaRequest, observed *meshreplica.Observation) ([]entity.View, error) {
	return n.queryRegionsWithFanout(ctx, selection, observed, false)
}

func (n *Node) queryRegionsWithFanout(ctx context.Context, selection mesh.ReplicaRequest, observed *meshreplica.Observation, fullPage bool) ([]entity.View, error) {
	n.load.inflight.Add(1)
	defer n.load.inflight.Add(-1)
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if !selection.ValidSelection() {
		return nil, interest.ErrRegion
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return nil, err
	}
	fanout := fullPage && n.config.StickyFullQueryPeerFanout && n.store != nil &&
		top.value.StickyOwnership && observed == nil && selection.Bounds == top.value.Bounds &&
		selection.GlobalKind == "" && len(selection.Regions) == 0 && selection.ChunkCoverage == nil
	bounds := selection.Bounds
	if selection.GlobalKind != "" {
		// A route may still be anchored at any authoritative Cell.
		bounds = top.value.Bounds
	}
	candidates := top.partition.Intersect(nil, bounds)
	if top.value.StickyOwnership && len(candidates) != 0 {
		// Physical coverage cannot identify the authority supplier. Every
		// assigned worker filters its published replicas by the same selection.
		candidates = make([]foundation.CellID, 0, len(top.value.Assignments))
		for _, assignment := range top.value.Assignments {
			candidates = append(candidates, assignment.Cell)
		}
	} else if selection.GlobalKind == "" && len(selection.Regions) != 0 {
		candidates = slices.DeleteFunc(candidates, func(id foundation.CellID) bool {
			cell := top.byCell[id].Bounds
			for _, region := range selection.Regions {
				if region.Max.X >= cell.Min.X && region.Min.X < cell.Max.X &&
					region.Max.Y >= cell.Min.Y && region.Min.Y < cell.Max.Y {
					return false
				}
			}
			return true
		})
	}
	region, err := interest.Rectangle(bounds)
	if err != nil {
		return nil, err
	}
	for _, cell := range candidates {
		if _, frozen := top.frozen[cell]; frozen {
			return nil, errFrozenCell
		}
	}
	leaseSupplier := false
	if observed != nil {
		_, err := n.activeAssignment(top)
		leaseSupplier = err == nil
	}
	var members map[foundation.NodeID]mesh.Member
	byID := make(map[foundation.EntityID]ghost.Replica)
	merge := func(replica ghost.Replica) {
		current, exists := byID[replica.View.ID]
		if !exists || replica.Epoch > current.Epoch ||
			(replica.Epoch == current.Epoch && replica.View.Version > current.View.Version) {
			byID[replica.View.ID] = replica
		}
	}
	for i := 0; i < len(candidates); i++ {
		cell := candidates[i]
		owner := top.byCell[cell].Node
		if owner == n.member.Node {
			if n.store != nil {
				if err := n.hydrateTopology(ctx, top); err != nil {
					return nil, err
				}
				for _, replica := range n.localSelectedReplicas(selection) {
					merge(replica)
				}
				continue
			}
			local, err := n.space.Query(region)
			if err != nil {
				return nil, err
			}
			for _, view := range local {
				if selection.Matches(view.Position, view.Kind) {
					merge(ghost.Replica{Owner: cell, Epoch: 1, View: view})
				}
			}
			continue
		}
		if members == nil {
			members, err = n.peers(ctx)
			if err != nil {
				return nil, err
			}
		}
		var first, second []ghost.Replica
		if fanout && i+1 < len(candidates) && top.byCell[candidates[i+1]].Node != n.member.Node {
			// The pair shares an immutable directory and anonymous selection.
			peers := members
			pull := func(ctx context.Context, cell foundation.CellID) ([]ghost.Replica, error) {
				return n.querySupplier(ctx, top, peers, cell, selection, false, nil)
			}
			n.load.fullQuerySupplierPairs.Add(1)
			first, second, err = querySupplierPair(ctx, cell, candidates[i+1], pull)
			i++
		} else {
			first, err = n.querySupplier(ctx, top, members, cell, selection, leaseSupplier, observed)
		}
		if err != nil {
			return nil, err
		}
		for _, group := range [2][]ghost.Replica{first, second} {
			for _, replica := range group {
				merge(replica)
			}
		}
	}
	// A cached peer frame or local projection can outlive the routing
	// snapshot at the start of this request. Do not publish a mixed view.
	if n.store != nil {
		current, err := n.currentTopology(ctx)
		if err != nil {
			return nil, err
		}
		if current.revision != top.revision {
			return nil, ErrTopologyChanging
		}
		if top.value.StickyOwnership {
			if err := n.store.CheckMember(ctx, n.identity()); err != nil {
				return nil, err
			}
		}
	}
	results := make([]entity.View, 0, len(byID))
	for _, replica := range byID {
		results = append(results, replica.View)
	}
	slices.SortFunc(results, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	n.load.aoiPairs.Store(int64(len(results)))
	return results, nil
}

const fullQueryPeerFanout = 2

// The first candidate's error takes precedence even if the second supplier
// finishes first. Cancellation drains the owned goroutine before returning.
func querySupplierPair(ctx context.Context, first, second foundation.CellID,
	pull func(context.Context, foundation.CellID) ([]ghost.Replica, error),
) ([]ghost.Replica, []ghost.Replica, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		replicas []ghost.Replica
		err      error
	}
	tail := make(chan result, 1)
	go func() {
		replicas, err := pull(ctx, second)
		tail <- result{replicas, err}
	}()
	replicas, err := pull(ctx, first)
	if err != nil {
		cancel()
		<-tail
		return nil, nil, err
	}
	last := <-tail
	return replicas, last.replicas, last.err
}

func (n *Node) querySupplier(ctx context.Context, top *meshTopology, members map[foundation.NodeID]mesh.Member,
	cell foundation.CellID, selection mesh.ReplicaRequest, leaseSupplier bool, observed *meshreplica.Observation,
) ([]ghost.Replica, error) {
	peer, ok := members[top.byCell[cell].Node]
	if !ok || peer.Cell != cell {
		return nil, fmt.Errorf("%w: cell %s", ErrPeerUnavailable, cell)
	}
	regionSource := replicaRegionSource(top, peer, leaseSupplier)
	if leaseSupplier && n.boundaryGhosts != nil {
		if strip, ok := n.boundaryGhosts.read(peer, top.byCell[cell].Bounds, regionSource, selection); ok {
			n.boundaryGhosts.hits.Add(1)
			return strip, nil
		}
	}
	fetch := func(ctx context.Context, leaseID string, validUntil int64, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		request.TopologyVersion = top.value.Version
		var frame mesh.ReplicaFrame
		var err error
		if leaseID == "" {
			frame, err = n.remoteReplicaFrame(ctx, peer, request)
		} else {
			frame, err = n.remoteLeasedReplicaFrame(ctx, peer, regionSource, leaseID, validUntil, request)
		}
		if err != nil {
			return mesh.ReplicaFrame{}, err
		}
		return checkReplicaSource(peer, frame)
	}
	var replicas []ghost.Replica
	var err error
	if observed == nil {
		replicas, err = n.cache.PullSelected(ctx, regionSource.Key, selection, func(ctx context.Context, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
			return fetch(ctx, "", 0, request)
		})
	} else {
		replicas, err = observed.PullSelected(ctx, regionSource, selection, fetch)
	}
	if err != nil {
		if errors.Is(err, meshreplica.ErrObservationLimit) || errors.Is(err, meshreplica.ErrObservationStale) {
			return nil, err
		}
		var status *mesh.HTTPError
		if (selection.GlobalKind != "" || len(selection.Regions) > 0 || selection.ChunkCoverage != nil) && errors.As(err, &status) &&
			status.Status == http.StatusBadRequest && status.Code == "invalid_request" {
			// A legacy peer rejects the optional selector. The profile
			// can repeat the original full observation in legacy mode.
			return nil, &mesh.HTTPError{
				Status: http.StatusNotImplemented, Code: mesh.CandidateUnsupported,
				Message: "an active cell uses the legacy replica protocol",
			}
		}
		return nil, fmt.Errorf("%w: cell %s: %w", ErrPeerUnavailable, cell, err)
	}
	return replicas, nil
}

func replicaRegionSource(top *meshTopology, peer mesh.Member, leased bool) meshreplica.RegionSource {
	key := string(peer.Node) + "\x00" + string(peer.Cell) + "\x00" + peer.Incarnation + "\x00" +
		strconv.FormatUint(top.value.Version, 10) + "\x00" + strconv.FormatInt(top.revision, 10)
	source := meshreplica.RegionSource{
		Key: key, Peer: mesh.Identity{Node: peer.Node, Incarnation: peer.Incarnation},
		Version: top.value.Version, Revision: top.revision,
	}
	if leased {
		source.SupplierEndpoint = peer.Endpoint
	}
	return source
}

func checkReplicaSource(peer mesh.Member, frame mesh.ReplicaFrame) (mesh.ReplicaFrame, error) {
	if frame.Generation != peer.Incarnation {
		return mesh.ReplicaFrame{}, ErrStaleAuthority
	}
	for _, change := range frame.Changes {
		if change.Replica != nil && change.Replica.Owner != peer.Cell {
			return mesh.ReplicaFrame{}, ErrStaleAuthority
		}
	}
	return frame, nil
}

func (n *Node) remoteReplicaFrame(ctx context.Context, peer mesh.Member, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
	var frame mesh.ReplicaFrame
	err := mesh.Call(ctx, n.http, peer.Endpoint, "/internal/v1/replica", n.config.Secret, request, &frame)
	if !mesh.ResponseLimited(err) {
		return frame, err
	}
	return n.remoteReplicaPages(ctx, peer, request, err)
}

func (n *Node) remoteReplicaPages(ctx context.Context, peer mesh.Member, request mesh.ReplicaRequest, responseLimit error) (mesh.ReplicaFrame, error) {
	first := mesh.ReplicaPageRequest{ReplicaRequest: request}
	page, pageErr := mesh.ReadObservation[mesh.ReplicaChange](ctx, n.http, peer.Endpoint, mesh.ReplicaPagePath, n.config.Secret, first)
	if mesh.ObservationUnsupported(pageErr) {
		return mesh.ReplicaFrame{}, responseLimit
	}
	if pageErr != nil {
		return mesh.ReplicaFrame{}, pageErr
	}
	if page.Replica == nil || page.TopologyVersion != request.TopologyVersion {
		return mesh.ReplicaFrame{}, ErrTopologyChanging
	}
	v := page.Replica
	return mesh.ReplicaFrame{Generation: v.Generation, Base: v.Base, Sequence: v.Sequence, Reset: v.Reset, Changes: page.Items}, nil
}

type peerSnapshot struct {
	members map[foundation.NodeID]mesh.Member
	readAt  time.Time
}

func (n *Node) peers(ctx context.Context) (map[foundation.NodeID]mesh.Member, error) {
	n.membersMu.Lock()
	previous := n.members.Load()
	if previous != nil && time.Since(previous.readAt) < n.config.CacheMaxAge {
		n.membersMu.Unlock()
		return previous.members, nil
	}
	var members []mesh.Member
	var err error
	if n.store != nil {
		members, err = n.store.Members(ctx)
	} else {
		members, err = n.directory.Members(ctx)
	}
	if err != nil {
		n.membersMu.Unlock()
		return nil, fmt.Errorf("%w: directory: %w", ErrPeerUnavailable, err)
	}
	next := make(map[foundation.NodeID]mesh.Member, len(members))
	for _, member := range members {
		next[member.Node] = member
	}
	n.members.Store(&peerSnapshot{members: next, readAt: time.Now()})
	n.membersMu.Unlock()
	if n.observed.Load() != nil && (previous == nil || !maps.Equal(previous.members, next)) {
		n.sweepObservations()
	}
	return next, nil
}
