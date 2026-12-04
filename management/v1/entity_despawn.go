package v1

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/foundation"
)

const (
	EntityDespawnAction = "despawn-entity"
	EntityDespawnPath   = ControlPath + "/entity-despawn"
)

type EntityDespawnTarget struct {
	EntityID        foundation.EntityID `json:"entityId,string"`
	Worker          foundation.NodeID   `json:"workerId"`
	Cell            foundation.CellID   `json:"cellId"`
	ExpectedEpoch   foundation.Epoch    `json:"expectedEpoch,string"`
	ExpectedVersion foundation.Version  `json:"expectedVersion,string"`
}

type EntityDespawnRequest struct {
	EntityDespawnTarget
	RequestID string              `json:"requestId"`
	Confirm   EntityDespawnTarget `json:"confirm"`
}

type EntityDespawnReceipt struct {
	ControlScope
	EntityDespawnTarget
	RequestID string `json:"requestId"`
	Outcome   string `json:"outcome"`
	Revision  int64  `json:"revision,string"`
}

type EntityDespawnBackend interface {
	EntityDespawnEnabled() bool
	EntityDespawn(context.Context, ControlScope, EntityDespawnRequest) (EntityDespawnReceipt, error)
}

func (r EntityDespawnRequest) Validate() error {
	if r.Confirm != r.EntityDespawnTarget || r.EntityID == 0 || r.ExpectedEpoch == 0 || r.ExpectedVersion == 0 ||
		!validOffloadField(r.RequestID, 64) || !validOffloadField(string(r.Worker), 64) || !validOffloadField(string(r.Cell), 64) {
		return ErrBadQuery
	}
	return nil
}

func EntityDespawnHandler(backend EntityDespawnBackend,
	audit func(context.Context, EntityDespawnRequest, EntityDespawnReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.EntityDespawnEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		target, command, err := DecodeEntityDespawnRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.EntityDespawn(r.Context(), target, command)
		if audit != nil {
			audit(r.Context(), command, result, err)
		}
		reply(w, result, err)
	}
}

func DecodeEntityDespawnRequest(w http.ResponseWriter, r *http.Request) (ControlScope, EntityDespawnRequest, error) {
	var command EntityDespawnRequest
	target, err := decodeScopedControl(w, r, &command)
	if err != nil {
		return ControlScope{}, EntityDespawnRequest{}, err
	}
	return target, command, command.Validate()
}

func (c *Client) EntityDespawn(ctx context.Context, target ControlScope, command EntityDespawnRequest) (EntityDespawnReceipt, error) {
	if err := command.Validate(); err != nil {
		return EntityDespawnReceipt{}, err
	}
	var receipt EntityDespawnReceipt
	if err := c.submitControl(ctx, EntityDespawnPath, target, command, &receipt); err != nil {
		return EntityDespawnReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.EntityDespawnTarget != command.EntityDespawnTarget ||
		receipt.RequestID != command.RequestID || receipt.Outcome != "despawned" || receipt.Revision <= 0 {
		return EntityDespawnReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
