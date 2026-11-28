package meshnode

import (
	"context"
	"errors"
	"net/http"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) conditionedHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.ConditionedSourcePath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.EntityRequest
		if !readRequest(w, r, n.config.Secret, &request) {
			return
		}
		if n.store == nil {
			writeResult(w, mesh.Empty{}, ErrPersistentMode)
			return
		}
		view, anchor, err := n.store.ObserveCommandSource(r.Context(), request.ID)
		if errors.Is(err, authority.ErrConditionedReadUnsupported) {
			mesh.WriteError(w, http.StatusNotImplemented, mesh.ConditionedUnsupportedCode, err.Error())
			return
		}
		writeResult(w, mesh.ConditionedSource{View: view, Anchor: anchor}, err)
	})
	mux.HandleFunc("POST "+mesh.ConditionedApplyPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.ConditionedRequest
		if readRequest(w, r, n.config.Secret, &request) {
			err := n.applyConditioned(r.Context(), request)
			writeResult(w, mesh.ConditionedSettlement{Settled: err == nil}, err)
		}
	})
	mux.HandleFunc("POST "+mesh.RoutedConditionedApplyPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.RoutedConditionedRequest
		if readRequest(w, r, n.config.Secret, &request) {
			err := n.applyConditionedLocal(r.Context(), request)
			writeResult(w, mesh.ConditionedSettlement{Settled: err == nil}, err)
		}
	})
}

func (n *Node) applyConditioned(ctx context.Context, request mesh.ConditionedRequest) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	key, err := authority.ConditionedKey(request.ID, request.Condition)
	if err != nil {
		return err
	}
	target := request.Condition.Command.Target
	if replayed, err := n.store.LookupReceipt(ctx, target, key); replayed || err != nil {
		return err
	}
	record, err := n.store.GetActive(ctx, target)
	if err != nil {
		return err
	}
	if record.Deleted {
		return entity.ErrNotFound
	}
	routed := mesh.RoutedConditionedRequest{Authority: record.Authority, Fencing: record.Fencing, Request: request}
	if n.owns(record) {
		return n.applyConditionedLocal(ctx, routed)
	}
	n.load.noteCross(record.Authority.Cell)
	client := *n.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var result mesh.ConditionedSettlement
	err = mesh.Call(ctx, &client, record.Authority.Endpoint, mesh.RoutedConditionedApplyPath, n.config.Secret, routed, &result)
	if err != nil {
		var status *mesh.HTTPError
		if errors.As(err, &status) && status.MissingRoute() {
			return &mesh.HTTPError{Status: http.StatusNotImplemented, Code: mesh.ConditionedUnsupportedCode,
				Message: "current authority does not serve conditioned settlement"}
		}
		return peerCommandError(err)
	}
	if !result.Settled {
		return ErrPeerUnavailable
	}
	return nil
}

func (n *Node) applyConditionedLocal(ctx context.Context, routed mesh.RoutedConditionedRequest) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	request := routed.Request
	target := request.Condition.Command.Target
	if target != routed.Authority.Entity {
		return entity.ErrInvalid
	}
	if !n.routedAuthority(routed.Authority, routed.Fencing) {
		return ErrStaleAuthority
	}
	unlock := n.lockAuthorityWrite(target, true)
	defer unlock()
	expected := authority.Record{Authority: routed.Authority, Fencing: routed.Fencing}
	next, replayed, err := n.store.CommitConditioned(ctx, n.identity(), expected, request.ID, request.Condition)
	if err != nil || replayed {
		return err
	}
	return n.install(next)
}
