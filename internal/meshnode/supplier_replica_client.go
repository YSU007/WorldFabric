package meshnode

import (
	"context"
	"errors"
	"net/http"
	"time"

	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

const supplierReleaseTimeout = 150 * time.Millisecond

type supplierRelease struct {
	source  meshreplica.RegionSource
	leaseID string
}

func (n *Node) supplierLeaseScope(source meshreplica.RegionSource, id string, validUntil int64) mesh.ReplicaLeaseScope {
	return mesh.ReplicaLeaseScope{
		World: n.config.World, Space: n.config.Space, LeaseID: id,
		Requester: n.identity(), Supplier: source.Peer,
		TopologyVersion: source.Version, TopologyRevision: source.Revision,
		ValidUntilUnixMS: validUntil,
	}
}

func (n *Node) remoteLeasedReplicaFrame(ctx context.Context, peer mesh.Member, source meshreplica.RegionSource,
	leaseID string, validUntil int64, request mesh.ReplicaRequest,
) (mesh.ReplicaFrame, int, error) {
	frame, size, err := n.requestLeasedReplicaFrame(ctx, peer, source, leaseID, validUntil, request)
	if mesh.ResponseLimited(err) {
		return n.remoteReplicaPages(ctx, peer, request, err)
	}
	var status *mesh.HTTPError
	if errors.As(err, &status) {
		switch {
		case status.MissingRoute(), status.Status == http.StatusTooManyRequests && status.Code == mesh.ReplicaLeaseLimitCode:
			return n.remoteReplicaFrame(ctx, peer, request)
		}
	}
	return frame, size, err
}

// A Worker-owned boundary strip may only be installed from a real supplier
// hold. Foreground observed queries may explicitly downgrade this request.
func (n *Node) requestLeasedReplicaFrame(ctx context.Context, peer mesh.Member, source meshreplica.RegionSource,
	leaseID string, validUntil int64, request mesh.ReplicaRequest,
) (mesh.ReplicaFrame, int, error) {
	var frame mesh.ReplicaFrame
	leased := mesh.LeasedReplicaRequest{
		ReplicaLeaseScope: n.supplierLeaseScope(source, leaseID, validUntil), Replica: request,
	}
	size, err := mesh.CallLeasedReplica(ctx, n.http, peer.Endpoint, n.config.Secret, leased, &frame)
	var status *mesh.HTTPError
	if errors.As(err, &status) && status.Status == http.StatusConflict && status.Code == mesh.ReplicaLeaseStaleCode {
		return mesh.ReplicaFrame{}, 0, meshreplica.ErrObservationStale
	}
	return frame, size, err
}

func (n *Node) enqueueSupplierRelease(source meshreplica.RegionSource, leaseID string) {
	// A full queue leaves the supplier's expiration to release the hold.
	select {
	case n.supplierReleases <- supplierRelease{source: source, leaseID: leaseID}:
	default:
	}
}

func (n *Node) runSupplierReleases(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case release := <-n.supplierReleases:
			n.sendSupplierRelease(ctx, release)
		}
	}
}

func (n *Node) flushSupplierReleases(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 2*supplierReleaseTimeout)
	defer cancel()
	for ctx.Err() == nil {
		select {
		case release := <-n.supplierReleases:
			n.sendSupplierRelease(ctx, release)
		default:
			return
		}
	}
}

func (n *Node) sendSupplierRelease(ctx context.Context, release supplierRelease) {
	ctx, cancel := context.WithTimeout(ctx, supplierReleaseTimeout)
	defer cancel()
	validUntil := time.Now().Add(meshreplica.SupplierRequestLife).UnixMilli()
	scope := n.supplierLeaseScope(release.source, release.leaseID, validUntil)
	_ = mesh.Call(ctx, n.http, release.source.SupplierEndpoint, mesh.ReleaseReplicaLeasePath, n.config.Secret, scope, nil)
}
