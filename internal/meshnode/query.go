package meshnode

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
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
	} else if selection.GlobalKind == "" && (len(selection.Regions) != 0 || selection.ChunkCoverage != nil) {
		candidates = slices.DeleteFunc(candidates, func(id foundation.CellID) bool {
			return !selectionIntersectsCell(selection, top.byCell[id].Bounds)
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
	for _, cell := range candidates {
		owner := top.byCell[cell].Node
		if owner == n.member.Node {
			if n.store != nil {
				if err := n.hydrateTopology(ctx, top); err != nil {
					return nil, err
				}
				var replicas []ghost.Replica
				var indexed bool
				if n.config.ReplicaSpatialIndex {
					replicas, indexed, err = n.feed.IndexedSelection(selection)
					if err != nil {
						return nil, err
					}
				}
				if !indexed {
					replicas = n.localSelectedReplicas(selection)
				}
				n.load.replicaLocalSelection.record(indexed)
				for _, replica := range replicas {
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
		peer, ok := members[owner]
		if !ok || peer.Cell != cell {
			return nil, fmt.Errorf("%w: cell %s", ErrPeerUnavailable, cell)
		}
		regionSource := replicaRegionSource(top, peer, leaseSupplier)
		if leaseSupplier && n.boundaryGhosts != nil {
			if strip, ok := n.boundaryGhosts.read(peer, top.byCell[cell].Bounds, regionSource, selection); ok {
				for _, replica := range strip {
					merge(replica)
				}
				n.boundaryGhosts.hits.Add(1)
				continue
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
		for _, replica := range replicas {
			merge(replica)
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

// selectionIntersectsCell is called for valid selectors and tiles that
// intersect the selector's envelope. Cell ownership is half-open.
func selectionIntersectsCell(selection mesh.ReplicaRequest, cell foundation.Bounds) bool {
	if selection.ChunkCoverage != nil {
		bounds := foundation.Bounds{
			Min: foundation.Vec2{X: max(selection.Bounds.Min.X, cell.Min.X), Y: max(selection.Bounds.Min.Y, cell.Min.Y)},
			Max: foundation.Vec2{
				X: min(selection.Bounds.Max.X, math.Nextafter(cell.Max.X, cell.Min.X)),
				Y: min(selection.Bounds.Max.Y, math.Nextafter(cell.Max.Y, cell.Min.Y)),
			},
		}
		return selection.ChunkCoverage.Intersects(bounds)
	}
	for _, region := range selection.Regions {
		if region.Max.X >= cell.Min.X && region.Min.X < cell.Max.X &&
			region.Max.Y >= cell.Min.Y && region.Min.Y < cell.Max.Y {
			return true
		}
	}
	return false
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
