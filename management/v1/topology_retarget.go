package v1

import (
	"context"
	"net/http"

	"distributed_world_engine/engine/foundation"
)

const (
	TopologyRetargetAction = "retarget-topology"
	TopologyRetargetPath   = ControlPath + "/topology-retarget"
)

type TopologyRetargetTarget struct {
	ChangeID          string            `json:"changeId"`
	FailedWorker      foundation.NodeID `json:"failedWorker"`
	ReplacementWorker foundation.NodeID `json:"replacementWorker"`
}

type TopologyRetargetRequest struct {
	TopologyRetargetTarget
	Confirm TopologyRetargetTarget `json:"confirm"`
}

type TopologyRetargetReceipt struct {
	ControlScope
	TopologyRetargetTarget
	Outcome string `json:"outcome"`
}

type TopologyRetargetBackend interface {
	TopologyRetargetEnabled() bool
	TopologyRetarget(context.Context, ControlScope, TopologyRetargetRequest) (TopologyRetargetReceipt, error)
}

func (r TopologyRetargetRequest) Validate() error {
	if r.TopologyRetargetTarget != r.Confirm || r.FailedWorker == r.ReplacementWorker ||
		!validOffloadField(r.ChangeID, 256) || !validOffloadField(string(r.FailedWorker), 256) ||
		!validOffloadField(string(r.ReplacementWorker), 256) {
		return ErrBadQuery
	}
	return nil
}

func DecodeTopologyRetargetRequest(w http.ResponseWriter, r *http.Request) (ControlScope, TopologyRetargetRequest, error) {
	var command TopologyRetargetRequest
	target, err := decodeScopedControl(w, r, &command)
	if err != nil {
		return ControlScope{}, TopologyRetargetRequest{}, err
	}
	return target, command, command.Validate()
}

func TopologyRetargetHandler(backend TopologyRetargetBackend,
	audit func(context.Context, TopologyRetargetRequest, TopologyRetargetReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.TopologyRetargetEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		target, command, err := DecodeTopologyRetargetRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.TopologyRetarget(r.Context(), target, command)
		if audit != nil {
			audit(r.Context(), command, result, err)
		}
		reply(w, result, err)
	}
}

func (c *Client) TopologyRetarget(ctx context.Context, target ControlScope, command TopologyRetargetRequest) (TopologyRetargetReceipt, error) {
	if err := command.Validate(); err != nil {
		return TopologyRetargetReceipt{}, err
	}
	var receipt TopologyRetargetReceipt
	if err := c.submitControl(ctx, TopologyRetargetPath, target, command, &receipt); err != nil {
		return TopologyRetargetReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.TopologyRetargetTarget != command.TopologyRetargetTarget ||
		receipt.Outcome != "retargeted" {
		return TopologyRetargetReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
