package meshnode

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) profileHandlers(mux *http.ServeMux) {
	n.conditionedHandlers(mux)
	mux.HandleFunc("POST /internal/v3/discover", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.Empty
		if readRequest(w, r, n.config.Secret, &request) {
			value, err := n.discover(r.Context())
			writeResult(w, value, err)
		}
	})
	mux.HandleFunc("POST "+mesh.ProfileEntityPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.EntityRequest
		if readRequest(w, r, n.config.Secret, &request) {
			value, ownerHint, err := n.systemViewWithOwner(r.Context(), request.ID)
			if err == nil && ownerHint != "" {
				w.Header().Set(mesh.OwnerEndpointHintHeader, ownerHint)
			}
			writeResult(w, value.View, err)
		}
	})
	mux.HandleFunc("POST "+mesh.GuardedVelocityPath, func(w http.ResponseWriter, r *http.Request) {
		n.handleGuardedVelocity(w, r, false)
	})
	mux.HandleFunc("POST "+mesh.RoutedGuardedVelocityPath, func(w http.ResponseWriter, r *http.Request) {
		n.handleGuardedVelocity(w, r, true)
	})
	mux.HandleFunc("POST /internal/v3/system/view", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.EntityRequest
		if readRequest(w, r, n.config.Secret, &request) {
			view, err := n.systemView(r.Context(), request.ID)
			writeResult(w, view, err)
		}
	})
	mux.HandleFunc("POST /internal/v3/system/apply", func(w http.ResponseWriter, r *http.Request) {
		var command entity.Command
		if readRequest(w, r, n.config.Secret, &command) {
			writeResult(w, mesh.Empty{}, n.applySystem(r.Context(), command))
		}
	})
	mux.HandleFunc("POST /internal/v3/system/routed", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.RoutedSystemCommand
		if readRequest(w, r, n.config.Secret, &request) {
			writeResult(w, mesh.Empty{}, n.applySystemLocal(r.Context(), request))
		}
	})
}

func (n *Node) handleGuardedVelocity(w http.ResponseWriter, r *http.Request, routed bool) {
	var request mesh.GuardedVelocityRequest
	if !readRequest(w, r, n.config.Secret, &request) {
		return
	}
	if n.store == nil {
		writeResult(w, mesh.Empty{}, ErrPersistentMode)
		return
	}
	key, err := operationKey(durableCommandPrefix, request.ID, request.Command)
	if err != nil {
		writeResult(w, mesh.Empty{}, err)
		return
	}
	ctx := r.Context()
	telemetry.BindHTTPEntity(ctx, uint64(request.Command.Target))
	journal := n.lifecycleJournal()
	if journal != nil && request.Command.Kind == entity.SetVelocity &&
		request.Command.Validate() == nil && request.Condition.Validate() == nil {
		n.recordCommandIngress(ctx, journal, request.Command.Target, key.ID, runtimeevents.CommandAccepted, nil)
	}
	var current mesh.Authority
	if routed {
		current, err = n.routeGuardedVelocity(ctx, request, *key)
	} else {
		current, err = n.submitTickVelocity(ctx, request, *key)
	}
	if journal != nil && err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) {
		n.recordCommandIngress(ctx, journal, request.Command.Target, key.ID, runtimeevents.CommandRejected, err)
	}
	switch {
	case errors.Is(err, authoritykv.ErrResultUnknown):
		writeResult(w, current, err)
	case errors.Is(err, authority.ErrStaleRoute):
		mesh.WriteError(w, http.StatusConflict, mesh.GuardedVelocityNotOwner, "guarded velocity must use the current authority")
	case errors.Is(err, entity.ErrInvalidPublicUint):
		mesh.WriteError(w, http.StatusConflict, mesh.InvalidPublicUintCode, err.Error())
	case errors.Is(err, entity.ErrZeroPublicUint):
		mesh.WriteError(w, http.StatusConflict, mesh.ZeroPublicUintCode, err.Error())
	default:
		writeResult(w, current, err)
	}
}

func (n *Node) routeGuardedVelocity(ctx context.Context, request mesh.GuardedVelocityRequest, key authority.CommandKey) (mesh.Authority, error) {
	command := request.Command
	if command.Kind != entity.SetVelocity || command.Validate() != nil || request.Condition.Validate() != nil {
		return mesh.Authority{}, entity.ErrInvalid
	}
	current, err := n.store.GetActive(ctx, command.Target)
	if err != nil {
		return mesh.Authority{}, err
	}
	if current.Deleted {
		return mesh.Authority{}, entity.ErrNotFound
	}
	if n.owns(current) {
		return n.submitTickVelocity(ctx, request, key)
	}
	n.load.noteCross(current.Authority.Cell)
	// Send the guarded request once to the canonical owner's local-only path.
	client := *n.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var result mesh.Authority
	err = mesh.Call(ctx, &client, current.Authority.Endpoint, mesh.GuardedVelocityPath, n.config.Secret, request, &result)
	if err != nil {
		return mesh.Authority{}, guardedVelocityPeerError(err)
	}
	if result.Entity != command.Target {
		return mesh.Authority{}, ErrPeerUnavailable
	}
	return result, nil
}

func guardedVelocityPeerError(err error) error {
	var status *mesh.HTTPError
	if errors.As(err, &status) {
		if status.MissingRoute() {
			return &mesh.HTTPError{Status: http.StatusNotImplemented, Code: mesh.GuardedVelocityUnsupported,
				Message: "owner does not serve the guarded velocity endpoint"}
		}
		switch status.Status {
		case http.StatusConflict:
			switch status.Code {
			case mesh.GuardedVelocityNotOwner, "stale_authority", "authority_migrating", "operation_conflict",
				"version_conflict", mesh.InvalidPublicUintCode, mesh.ZeroPublicUintCode:
				return status
			}
		case http.StatusNotFound:
			if status.Code == "entity_not_found" {
				return status
			}
		case http.StatusBadRequest:
			if status.Code == "invalid_input" || status.Code == "invalid_request" {
				return status
			}
		}
	}
	return fmt.Errorf("%w: %w", ErrPeerUnavailable, err)
}

func (n *Node) discover(ctx context.Context) (mesh.Discovery, error) {
	if n.store == nil {
		return mesh.Discovery{}, ErrPersistentMode
	}
	topology, err := n.Topology(ctx)
	if err != nil {
		return mesh.Discovery{}, err
	}
	members, err := n.store.Members(ctx)
	if err != nil {
		return mesh.Discovery{}, err
	}
	// Discovery is a routing contract shared with older read-only clients.
	topology.MotionBarriers = nil
	return mesh.Discovery{Topology: topology, Members: members}, nil
}

func (n *Node) systemView(ctx context.Context, id foundation.EntityID) (mesh.SystemView, error) {
	view, _, err := n.systemViewWithOwner(ctx, id)
	return view, err
}

func (n *Node) systemViewWithOwner(ctx context.Context, id foundation.EntityID) (mesh.SystemView, string, error) {
	if n.store == nil {
		return mesh.SystemView{}, "", ErrPersistentMode
	}
	value, err := n.store.GetActive(ctx, id)
	if err != nil {
		return mesh.SystemView{}, "", err
	}
	if value.Deleted {
		return mesh.SystemView{}, "", entity.ErrNotFound
	}
	view, err := value.State.PublicView()
	if err != nil {
		return mesh.SystemView{}, "", err
	}
	return mesh.SystemView{View: view, Version: value.State.Version}, value.Authority.Endpoint, nil
}

func (n *Node) applySystem(ctx context.Context, command entity.Command) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	if command.Kind != entity.SetVelocity || command.ExpectedVersion == 0 || command.Validate() != nil {
		return entity.ErrInvalid
	}
	current, err := n.store.GetActive(ctx, command.Target)
	if err != nil {
		return err
	}
	if current.Deleted {
		return entity.ErrNotFound
	}
	request := mesh.RoutedSystemCommand{Authority: current.Authority, Fencing: current.Fencing, Command: command}
	if n.owns(current) {
		return n.applySystemLocal(ctx, request)
	}
	n.load.noteCross(current.Authority.Cell)
	if err := mesh.Call(ctx, n.http, current.Authority.Endpoint, "/internal/v3/system/routed", n.config.Secret, request, nil); err != nil {
		return peerCommandError(err)
	}
	return nil
}

func (n *Node) applySystemLocal(ctx context.Context, request mesh.RoutedSystemCommand) error {
	if n.store == nil {
		return ErrPersistentMode
	}
	command := request.Command
	if command.Kind != entity.SetVelocity || command.ExpectedVersion == 0 ||
		command.Validate() != nil || command.Target != request.Authority.Entity {
		return entity.ErrInvalid
	}
	if !n.routedAuthority(request.Authority, request.Fencing) {
		return ErrStaleAuthority
	}
	unlock := n.lockAuthorityWrite(command.Target, true)
	defer unlock()
	current, err := n.store.GetActive(ctx, command.Target)
	if err != nil {
		return err
	}
	if current.Deleted {
		return entity.ErrNotFound
	}
	if !n.owns(current) || current.Authority.Epoch != request.Authority.Epoch || current.Fencing != request.Fencing {
		return ErrStaleAuthority
	}
	next, err := n.applyDurable(ctx, current, command, current.Timers, nil)
	if err != nil {
		return err
	}
	return n.install(next)
}
