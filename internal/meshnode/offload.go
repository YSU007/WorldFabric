package meshnode

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) offloadHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.AuthorityOffloadPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.AuthorityOffloadRequest
		if readRequest(w, r, n.config.AdminToken, &request) {
			result, err := n.OffloadAuthority(r.Context(), request)
			writeResult(w, result, err)
		}
	})
	mux.HandleFunc("POST "+mesh.AuthorityOffloadReadyPath, func(w http.ResponseWriter, r *http.Request) {
		var notice mesh.MigrationNotice
		if readRequest(w, r, n.config.Secret, &notice) {
			writeResult(w, mesh.Empty{}, n.acceptMigrationReady(r.Context(), notice, true))
		}
	})
	mux.HandleFunc("POST "+mesh.RoutedAuthorityOffloadPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.RoutedAuthorityOffloadRequest
		if readRequest(w, r, n.config.Secret, &request) {
			result, err := n.offloadLocal(r.Context(), request)
			writeResult(w, result, err)
		}
	})
}

// SupportsAuthorityOffload reports whether the Runtime can execute an explicit Sticky authority transfer.
func (n *Node) SupportsAuthorityOffload() bool {
	return n.store != nil && n.config.DurableStickyOwnership
}

// OffloadAuthority explicitly moves one sticky entity's authority to an
// assigned Worker. Routing and terminal replay do not depend on its position.
func (n *Node) OffloadAuthority(ctx context.Context, request mesh.AuthorityOffloadRequest) (mesh.AuthorityOffloadResult, error) {
	return n.offloadAuthority(ctx, request, 0)
}

func (n *Node) offloadAuthority(ctx context.Context, request mesh.AuthorityOffloadRequest, balanceRevision int64) (mesh.AuthorityOffloadResult, error) {
	if err := n.validateOffload(request, balanceRevision); err != nil {
		return mesh.AuthorityOffloadResult{}, err
	}
	if result, terminal, err := n.offloadOutcome(ctx, request); terminal || err != nil {
		return result, err
	}
	current, err := n.store.GetActive(ctx, request.Entity)
	if err != nil {
		return n.finishOffload(ctx, request, err)
	}
	if current.Deleted {
		return n.finishOffload(ctx, request, entity.ErrNotFound)
	}
	if current.Authority.Epoch != request.SourceEpoch {
		return n.finishOffload(ctx, request, ErrStaleAuthority)
	}

	routed := mesh.RoutedAuthorityOffloadRequest{Authority: current.Authority, Fencing: current.Fencing, BalanceRevision: balanceRevision, Request: request}
	if n.owns(current) {
		return n.offloadLocal(ctx, routed)
	}
	client := *n.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var result mesh.AuthorityOffloadResult
	err = mesh.Call(ctx, &client, current.Authority.Endpoint, mesh.RoutedAuthorityOffloadPath, n.config.Secret, routed, &result)
	if err != nil {
		var status *mesh.HTTPError
		if errors.As(err, &status) && status.MissingRoute() {
			return n.finishOffload(ctx, request, &mesh.HTTPError{Status: http.StatusNotImplemented,
				Code: "authority_offload_unsupported", Message: "current authority does not serve explicit offload"})
		}
		return n.finishOffload(ctx, request, peerCommandError(err))
	}
	if result.AuthorityOffloadRequest != request ||
		(result.Stage != mesh.OffloadCommitted && result.Stage != mesh.OffloadAborted) {
		return n.finishOffload(ctx, request, ErrPeerUnavailable)
	}
	return result, nil
}

func (n *Node) validateOffload(request mesh.AuthorityOffloadRequest, balanceRevision int64) error {
	switch {
	case n.store == nil:
		return ErrPersistentMode
	case !n.config.DurableStickyOwnership:
		return authority.ErrStickyOffloadRequired
	case !authority.ValidStickyBalanceMigrationID(n.config.DurableStickyBalance, balanceRevision, request.Entity, request.MigrationID):
		return entity.ErrInvalid
	case request.Entity == 0, request.SourceEpoch == 0, request.TargetNode == "", request.TargetCell == "",
		len(request.TargetNode) > 256, len(request.TargetCell) > 256, len(request.MigrationID) == 0,
		len(request.MigrationID) > 96, !utf8.ValidString(request.MigrationID), strings.TrimSpace(request.MigrationID) != request.MigrationID:
		return entity.ErrInvalid
	default:
		return nil
	}
}

func (n *Node) offloadOutcome(ctx context.Context, request mesh.AuthorityOffloadRequest) (mesh.AuthorityOffloadResult, bool, error) {
	status, err := n.store.InspectMigration(ctx, request.Entity, authority.OffloadMigrationID(request.MigrationID))
	if errors.Is(err, authority.ErrNotFound) {
		return mesh.AuthorityOffloadResult{}, false, nil
	}
	if err != nil {
		return mesh.AuthorityOffloadResult{}, false, err
	}
	m := status.Metadata
	if m == nil || m.SourceEpoch != request.SourceEpoch ||
		m.Target.Node != request.TargetNode || m.TargetCell != request.TargetCell {
		return mesh.AuthorityOffloadResult{}, false, authority.ErrOperationConflict
	}
	if status.Evidence != authority.MigrationEvidenceTerminal {
		return mesh.AuthorityOffloadResult{}, false, nil
	}
	return mesh.AuthorityOffloadResult{
		AuthorityOffloadRequest: request, Stage: mesh.AuthorityOffloadStage(m.Stage),
		Source: m.Source, SourceCell: m.SourceCell, Target: m.Target, TargetEpoch: m.TargetEpoch,
		GeometryVersion: m.GeometryVersion, Revision: status.Revision,
	}, true, nil
}

func (n *Node) finishOffload(ctx context.Context, request mesh.AuthorityOffloadRequest, attemptErr error) (mesh.AuthorityOffloadResult, error) {
	if result, terminal, err := n.offloadOutcome(ctx, request); terminal || err != nil {
		return result, err
	}
	if attemptErr == nil {
		attemptErr = authoritykv.ErrResultUnknown
	}
	return mesh.AuthorityOffloadResult{}, attemptErr
}

func (n *Node) offloadLocal(ctx context.Context, routed mesh.RoutedAuthorityOffloadRequest) (mesh.AuthorityOffloadResult, error) {
	request := routed.Request
	if err := n.validateOffload(request, routed.BalanceRevision); err != nil {
		return mesh.AuthorityOffloadResult{}, err
	}
	if routed.Authority.Entity != request.Entity || routed.Authority.Epoch != request.SourceEpoch {
		return mesh.AuthorityOffloadResult{}, entity.ErrInvalid
	}
	unlock := n.lockAuthorityWrite(request.Entity, false)
	defer unlock()
	if result, terminal, err := n.offloadOutcome(ctx, request); terminal || err != nil {
		return result, err
	}
	if !n.routedAuthority(routed.Authority, routed.Fencing) {
		return n.finishOffload(ctx, request, ErrStaleAuthority)
	}

	record, err := n.prepareOffload(ctx, routed)
	if err != nil {
		return n.finishOffload(ctx, request, err)
	}
	next, err := n.driveMigration(ctx, record)
	if next.Authority.Entity == request.Entity {
		// The source drops its old public projection once ownership moves.
		err = errors.Join(err, n.install(next))
	}
	return n.finishOffload(ctx, request, err)
}

func (n *Node) prepareOffload(ctx context.Context, routed mesh.RoutedAuthorityOffloadRequest) (authority.Record, error) {
	// Keep the sampled entity revision stable against this Worker's motion
	// batch until Begin freezes it. Peer handshakes use only the stripe.
	n.motionMu.RLock()
	defer n.unlockMotionReader()
	request := routed.Request
	current, err := n.store.GetActive(ctx, request.Entity)
	if err != nil {
		return authority.Record{}, err
	}
	if current.Deleted {
		return authority.Record{}, entity.ErrNotFound
	}
	if current.Authority != routed.Authority || current.Fencing != routed.Fencing || !n.owns(current) {
		return authority.Record{}, ErrStaleAuthority
	}
	if move := current.Migration; move != nil && unfinished(move.Stage) {
		if move.ID != authority.OffloadMigrationID(request.MigrationID) {
			return authority.Record{}, authority.ErrFrozen
		}
		if move.SourceEpoch != request.SourceEpoch ||
			move.Target.Node != request.TargetNode || move.TargetCell != request.TargetCell {
			return authority.Record{}, authority.ErrOperationConflict
		}
		return current, nil
	}

	topology, err := n.currentTopology(ctx)
	if err != nil {
		return authority.Record{}, err
	}
	assigned, found := topology.byNode[request.TargetNode]
	if !found || assigned.Cell != request.TargetCell || assigned.Node == current.Authority.Node {
		return authority.Record{}, entity.ErrInvalid
	}
	target, err := n.targetMember(ctx, request.TargetNode, "")
	if err != nil {
		return authority.Record{}, err
	}
	move := authority.Migration{
		ID: authority.OffloadMigrationID(request.MigrationID), TargetCell: assigned.Cell,
		Target:      mesh.Identity{Node: target.Node, Incarnation: target.Incarnation},
		Destination: current.State, GeometryVersion: topology.value.EffectiveGeometryVersion(),
	}
	if routed.BalanceRevision != 0 {
		return n.store.BeginStickyBalanceOffload(ctx, n.identity(), current, move, routed.BalanceRevision)
	}
	return n.store.Begin(ctx, n.identity(), current, move)
}
