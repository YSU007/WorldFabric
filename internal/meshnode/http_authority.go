package meshnode

import (
	"net/http"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

const readyDueTimersPath = "/internal/v2/ready-due-timers"

func (n *Node) authorityHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST /v2/command", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.CommandRequest
		if !readRequest(w, r, n.config.ClientToken, &request) {
			return
		}
		current, err := n.Command(r.Context(), request)
		writeResult(w, current, err)
	})
	mux.HandleFunc("POST /v2/timer", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.TimerRequest
		if readRequest(w, r, n.config.ClientToken, &request) {
			writeResult(w, mesh.Empty{}, n.Timer(r.Context(), request))
		}
	})
	mux.HandleFunc("POST /internal/v2/command", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.RoutedCommandV2
		if !readRequest(w, r, n.config.Secret, &request) {
			return
		}
		if n.store == nil {
			writeResult(w, mesh.Empty{}, ErrPersistentMode)
			return
		}
		if !n.routedAuthority(request.Authority, request.Fencing) {
			writeResult(w, mesh.Empty{}, ErrStaleAuthority)
			return
		}
		expected := authority.Record{Authority: request.Authority, Fencing: request.Fencing}
		current, err := n.commandLocal(r.Context(), expected, request.Request)
		writeResult(w, current, err)
	})
	mux.HandleFunc("POST /internal/v2/timer", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.RoutedTimer
		if !readRequest(w, r, n.config.Secret, &request) {
			return
		}
		if n.store == nil {
			writeResult(w, mesh.Empty{}, ErrPersistentMode)
			return
		}
		if !n.routedAuthority(request.Authority, request.Fencing) {
			writeResult(w, mesh.Empty{}, ErrStaleAuthority)
			return
		}
		expected := authority.Record{Authority: request.Authority, Fencing: request.Fencing}
		writeResult(w, mesh.Empty{}, n.timerLocal(r.Context(), expected, request.Request))
	})
	mux.HandleFunc("POST /internal/v2/ready", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.MigrationNotice
		if readRequest(w, r, n.config.Secret, &request) {
			writeResult(w, mesh.Empty{}, n.acceptReady(r.Context(), request))
		}
	})
	mux.HandleFunc("POST /internal/v2/activate", func(w http.ResponseWriter, r *http.Request) {
		var request mesh.MigrationNotice
		if readRequest(w, r, n.config.Secret, &request) {
			writeResult(w, mesh.Empty{}, n.acceptActivation(r.Context(), request))
		}
	})
	mux.HandleFunc("POST "+activateTimerPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.MigrationNotice
		if readRequest(w, r, n.config.Secret, &request) {
			writeResult(w, mesh.Empty{}, n.acceptTimerActivation(r.Context(), request))
		}
	})
	mux.HandleFunc("POST "+readyBatchPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.MigrationBatchNotice
		if readRequest(w, r, n.config.Secret, &request) {
			writeResult(w, mesh.Empty{}, n.acceptHandoffBatch(r.Context(), request, authority.TargetReady))
		}
	})
	mux.HandleFunc("POST "+readyDueTimersPath, func(w http.ResponseWriter, r *http.Request) {
		if !n.config.DurableEventTimerReadyBatch {
			http.NotFound(w, r)
			return
		}
		var request mesh.MigrationBatchNotice
		if !readRequest(w, r, n.config.Secret, &request) {
			return
		}
		if n.store == nil {
			writeResult(w, mesh.Empty{}, ErrPersistentMode)
			return
		}
		err := n.store.MarkDueTimerHandoffBatchReady(r.Context(), n.identity(), request.Source, batchRefs(request.Moves))
		writeResult(w, mesh.Empty{}, err)
	})
	mux.HandleFunc("POST "+finalizeMotionBatchPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.FinalizeMotionBatchNotice
		if readRequest(w, r, n.config.Secret, &request) {
			writeResult(w, mesh.Empty{}, n.acceptFinalizeMotionBatch(r.Context(), request))
		}
	})
	mux.HandleFunc("POST "+activateBatchPath, func(w http.ResponseWriter, r *http.Request) {
		var request mesh.MigrationBatchNotice
		if readRequest(w, r, n.config.Secret, &request) {
			writeResult(w, mesh.Empty{}, n.acceptHandoffBatch(r.Context(), request, authority.Forwarding))
		}
	})
}

func (n *Node) routedAuthority(a mesh.Authority, fencing string) bool {
	return a.Node == n.member.Node && a.Cell == n.member.Cell && a.Incarnation == n.member.Incarnation &&
		a.Epoch != 0 && fencing != ""
}
