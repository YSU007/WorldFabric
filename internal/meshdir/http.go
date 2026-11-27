package meshdir

import (
	"errors"
	"net/http"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

const (
	healthPath     = "/healthz"
	registerPath   = "/v1/directory/register"
	unregisterPath = "/v1/directory/unregister"
	membersPath    = "/v1/directory/members"
	allocatePath   = "/v1/directory/allocate"
	resolvePath    = "/v1/directory/resolve"
	releasePath    = "/v1/directory/release"
)

type resolveRequest struct {
	Entity foundation.EntityID `json:"entity"`
}

type releaseRequest struct {
	Identity mesh.Identity       `json:"identity"`
	Entity   foundation.EntityID `json:"entity"`
}

func (d *Directory) newRoutes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+healthPath, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST "+registerPath, command(d.register))
	mux.HandleFunc("POST "+unregisterPath, command(d.unregister))
	mux.HandleFunc("POST "+membersPath, func(w http.ResponseWriter, _ *http.Request) {
		mesh.WriteJSON(w, http.StatusOK, d.members())
	})
	mux.HandleFunc("POST "+allocatePath, action(d.allocate))
	mux.HandleFunc("POST "+resolvePath, action(func(in resolveRequest) (mesh.Authority, error) {
		return d.resolve(in.Entity)
	}))
	mux.HandleFunc("POST "+releasePath, command(func(in releaseRequest) error {
		return d.release(in.Identity, in.Entity)
	}))
	return mux
}

func (d *Directory) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != healthPath && !mesh.Authorized(r, d.secret) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		mesh.WriteError(w, http.StatusUnauthorized, "unauthorized", "invalid directory credential")
		return
	}
	d.mu.RLock()
	closed := d.closed
	d.mu.RUnlock()
	if closed {
		mesh.WriteError(w, http.StatusServiceUnavailable, "unavailable", "directory is closed")
		return
	}
	d.routes.ServeHTTP(w, r)
}

func command[T any](run func(T) error) http.HandlerFunc {
	return action(func(in T) (struct{}, error) { return struct{}{}, run(in) })
}

func action[T, R any](run func(T) (R, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var input T
		if err := mesh.Decode(w, r, &input); err != nil {
			mesh.WriteError(w, http.StatusBadRequest, "invalid", "invalid request body")
			return
		}
		output, err := run(input)
		if err == nil {
			mesh.WriteJSON(w, http.StatusOK, output)
			return
		}
		switch {
		case errors.Is(err, ErrInvalid):
			mesh.WriteError(w, http.StatusBadRequest, "invalid", err.Error())
		case errors.Is(err, ErrConflict):
			mesh.WriteError(w, http.StatusConflict, "conflict", err.Error())
		case errors.Is(err, ErrNotFound):
			mesh.WriteError(w, http.StatusNotFound, "not_found", err.Error())
		case errors.Is(err, ErrUnavailable):
			mesh.WriteError(w, http.StatusServiceUnavailable, "unavailable", err.Error())
		default:
			mesh.WriteError(w, http.StatusInternalServerError, "internal", "directory request failed")
		}
	}
}
