package meshnode

import (
	"context"
	"errors"
	"net/http"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func (n *Node) chunkHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.ChunkReadPath, n.readChunk)
	mux.HandleFunc("POST "+mesh.ChunkWritePath, n.writeChunk)
	mux.HandleFunc("POST "+mesh.ChunkSimulationReadPath, n.readChunkSimulation)
	mux.HandleFunc("POST "+mesh.ChunkSimulationWritePath, n.writeChunkSimulation)
}

func (n *Node) readChunk(w http.ResponseWriter, r *http.Request) {
	token := n.config.ClientToken
	if mesh.Authorized(r, n.config.Secret) {
		token = n.config.Secret
	}
	var request mesh.ChunkReadRequest
	if !readRequest(w, r, token, &request) {
		return
	}
	if n.store == nil {
		writeResult(w, mesh.Empty{}, ErrPersistentMode)
		return
	}
	chunk, found, err := n.InspectChunk(r.Context(), request.ID)
	if err != nil {
		writeChunkError(w, err)
		return
	}
	if !found {
		mesh.WriteError(w, http.StatusNotFound, "chunk_not_found", "chunk data is unavailable")
		return
	}
	mesh.WriteJSON(w, http.StatusOK, mesh.ChunkReadResponse(chunk))
}

// InspectChunk reads the confirmed durable map record through the Runtime.
func (n *Node) InspectChunk(ctx context.Context, id world.ChunkID) (world.Chunk, bool, error) {
	if n.store == nil {
		return world.Chunk{}, false, ErrPersistentMode
	}
	return n.chunkCache.read(ctx, n.store, n.config, id)
}

func (n *Node) writeChunk(w http.ResponseWriter, r *http.Request) {
	var request mesh.ChunkWriteRequest
	if !readRequest(w, r, n.config.AdminToken, &request) {
		return
	}
	if n.store == nil {
		writeResult(w, mesh.Empty{}, ErrPersistentMode)
		return
	}
	version, err := n.store.WriteChunk(r.Context(), n.config, request.ID, request.Expected, request.Data)
	writeChunkVersion(w, version, err)
}

func (n *Node) readChunkSimulation(w http.ResponseWriter, r *http.Request) {
	var request mesh.ChunkReadRequest
	if !readRequest(w, r, n.config.Secret, &request) {
		return
	}
	if n.store == nil {
		writeResult(w, mesh.Empty{}, ErrPersistentMode)
		return
	}
	state, err := n.store.ReadChunkSimulation(r.Context(), n.config, n.identity(), request.ID)
	if err != nil {
		writeChunkError(w, err)
		return
	}
	mesh.WriteJSON(w, http.StatusOK, state)
}

func (n *Node) writeChunkSimulation(w http.ResponseWriter, r *http.Request) {
	var request mesh.ChunkSimulationWriteRequest
	if !readRequest(w, r, n.config.Secret, &request) {
		return
	}
	if n.store == nil {
		writeResult(w, mesh.Empty{}, ErrPersistentMode)
		return
	}
	version, err := n.store.WriteChunkSimulation(r.Context(), n.config, n.identity(), request)
	writeChunkVersion(w, version, err)
}

func writeChunkVersion(w http.ResponseWriter, version foundation.Version, err error) {
	if errors.Is(err, world.ErrChunkVersion) {
		mesh.WriteJSON(w, http.StatusConflict, mesh.ChunkWriteConflict{
			Code: "chunk_version_conflict", Message: world.ErrChunkVersion.Error(), Version: version,
		})
		return
	}
	if err != nil {
		writeChunkError(w, err)
		return
	}
	mesh.WriteJSON(w, http.StatusOK, mesh.ChunkWriteResponse{Version: version})
}

func writeChunkError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, world.ErrChunkScope):
		mesh.WriteError(w, http.StatusBadRequest, "invalid_chunk_scope", world.ErrChunkScope.Error())
	case errors.Is(err, world.ErrChunkSize):
		mesh.WriteError(w, http.StatusRequestEntityTooLarge, "chunk_too_large", world.ErrChunkSize.Error())
	case errors.Is(err, authority.ErrChunkSimulationUnassigned):
		mesh.WriteError(w, http.StatusConflict, "chunk_simulation_unassigned", err.Error())
	case errors.Is(err, authority.ErrFrozen):
		mesh.WriteError(w, http.StatusConflict, "chunk_simulation_frozen", "owning cell is frozen during a topology change")
	case errors.Is(err, world.ErrExhausted):
		mesh.WriteError(w, http.StatusConflict, "chunk_version_exhausted", "chunk has no further versions")
	case errors.Is(err, authoritykv.ErrResultUnknown):
		mesh.WriteError(w, http.StatusServiceUnavailable, "chunk_result_unknown", "read the current chunk version to reconcile the uncertain write")
	default:
		writeResult(w, mesh.Empty{}, err)
	}
}
