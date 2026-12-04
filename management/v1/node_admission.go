package v1

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/foundation"
)

const (
	NodeAdmissionAction = "admit-worker"
	NodeAdmissionPath   = ControlPath + "/node-admission"
)

type NodeAdmissionTarget struct {
	WorkerID foundation.NodeID `json:"workerId"`
	CellID   foundation.CellID `json:"cellId"`
	Zone     string            `json:"zone,omitempty"`
}

type NodeAdmissionRequest struct {
	NodeAdmissionTarget
	RequestID string              `json:"requestId"`
	Confirm   NodeAdmissionTarget `json:"confirm"`
}

type NodeAdmissionReceipt struct {
	ControlScope
	NodeAdmissionTarget
	RequestID string `json:"requestId"`
	Outcome   string `json:"outcome"`
}

type NodeAdmissionBackend interface {
	NodeAdmissionEnabled() bool
	NodeAdmission(context.Context, ControlScope, NodeAdmissionRequest) (NodeAdmissionReceipt, error)
}

func (r NodeAdmissionRequest) Validate() error {
	if r.NodeAdmissionTarget != r.Confirm || !validOffloadField(r.RequestID, 64) ||
		!validOffloadField(string(r.WorkerID), 64) || !validOffloadField(string(r.CellID), 64) ||
		r.Zone != "" && !validOffloadField(r.Zone, 64) {
		return ErrBadQuery
	}
	return nil
}

func DecodeNodeAdmissionRequest(w http.ResponseWriter, r *http.Request) (ControlScope, NodeAdmissionRequest, error) {
	var command NodeAdmissionRequest
	target, err := decodeScopedControl(w, r, &command)
	if err != nil {
		return ControlScope{}, NodeAdmissionRequest{}, err
	}
	return target, command, command.Validate()
}

func NodeAdmissionHandler(backend NodeAdmissionBackend,
	audit func(context.Context, NodeAdmissionRequest, NodeAdmissionReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.NodeAdmissionEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		target, command, err := DecodeNodeAdmissionRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.NodeAdmission(r.Context(), target, command)
		if audit != nil {
			audit(r.Context(), command, result, err)
		}
		reply(w, result, err)
	}
}

func (c *Client) NodeAdmission(ctx context.Context, target ControlScope, command NodeAdmissionRequest) (NodeAdmissionReceipt, error) {
	if err := command.Validate(); err != nil {
		return NodeAdmissionReceipt{}, err
	}
	var receipt NodeAdmissionReceipt
	if err := c.submitControl(ctx, NodeAdmissionPath, target, command, &receipt); err != nil {
		return NodeAdmissionReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.NodeAdmissionTarget != command.NodeAdmissionTarget ||
		receipt.RequestID != command.RequestID || receipt.Outcome != "admitted" {
		return NodeAdmissionReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
