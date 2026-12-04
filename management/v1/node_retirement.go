package v1

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/foundation"
)

const (
	NodeRetirementAction = "retire-worker"
	NodeRetirementPath   = ControlPath + "/node-retirement"
)

type NodeRetirementRequest struct {
	WorkerID  foundation.NodeID `json:"workerId"`
	RequestID string            `json:"requestId"`
	Confirm   foundation.NodeID `json:"confirmWorkerId"`
}

type NodeRetirementReceipt struct {
	ControlScope
	NodeAdmissionTarget
	RequestID string `json:"requestId"`
	Outcome   string `json:"outcome"`
}

type NodeRetirementBackend interface {
	NodeRetirementEnabled() bool
	NodeRetirement(context.Context, ControlScope, NodeRetirementRequest) (NodeRetirementReceipt, error)
}

func (r NodeRetirementRequest) Validate() error {
	if r.WorkerID != r.Confirm || !validOffloadField(r.RequestID, 64) || !validOffloadField(string(r.WorkerID), 64) {
		return ErrBadQuery
	}
	return nil
}

func DecodeNodeRetirementRequest(w http.ResponseWriter, r *http.Request) (ControlScope, NodeRetirementRequest, error) {
	var command NodeRetirementRequest
	target, err := decodeScopedControl(w, r, &command)
	if err != nil {
		return ControlScope{}, NodeRetirementRequest{}, err
	}
	return target, command, command.Validate()
}

func NodeRetirementHandler(backend NodeRetirementBackend,
	audit func(context.Context, NodeRetirementRequest, NodeRetirementReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.NodeRetirementEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		target, command, err := DecodeNodeRetirementRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.NodeRetirement(r.Context(), target, command)
		if audit != nil {
			audit(r.Context(), command, result, err)
		}
		reply(w, result, err)
	}
}

func (c *Client) NodeRetirement(ctx context.Context, target ControlScope, command NodeRetirementRequest) (NodeRetirementReceipt, error) {
	if err := command.Validate(); err != nil {
		return NodeRetirementReceipt{}, err
	}
	var receipt NodeRetirementReceipt
	if err := c.submitControl(ctx, NodeRetirementPath, target, command, &receipt); err != nil {
		return NodeRetirementReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.WorkerID != command.WorkerID || receipt.CellID == "" ||
		receipt.RequestID != command.RequestID || receipt.Outcome != "retired" {
		return NodeRetirementReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
