package v1

import (
	"context"
	"math"
	"net/http"

	"distributed_world_engine/engine/foundation"
)

const (
	NodeDrainAction = "drain-worker"
	NodeDrainPath   = ControlPath + "/node-drain"
)

type NodeDrainTarget struct {
	ExpectedVersion uint64            `json:"expectedVersion,string"`
	SourceWorker    foundation.NodeID `json:"sourceWorker"`
	SourceCell      foundation.CellID `json:"sourceCell"`
	TargetWorker    foundation.NodeID `json:"targetWorker"`
	TargetCell      foundation.CellID `json:"targetCell"`
}

type NodeDrainRequest struct {
	NodeDrainTarget
	RequestID string          `json:"requestId"`
	Confirm   NodeDrainTarget `json:"confirm"`
}

type NodeDrainReceipt struct {
	ControlScope
	NodeDrainTarget
	RequestID       string `json:"requestId"`
	ChangeID        string `json:"changeId"`
	Outcome         string `json:"outcome"`
	TopologyVersion uint64 `json:"topologyVersion,string"`
}

type NodeDrainBackend interface {
	NodeDrainEnabled() bool
	NodeDrain(context.Context, ControlScope, NodeDrainRequest) (NodeDrainReceipt, error)
}

func (r NodeDrainRequest) Validate() error {
	if r.NodeDrainTarget != r.Confirm || r.ExpectedVersion == 0 || r.ExpectedVersion == math.MaxUint64 ||
		r.SourceWorker == r.TargetWorker || r.SourceCell == r.TargetCell {
		return ErrBadQuery
	}
	for _, id := range [...]string{r.RequestID, string(r.SourceWorker), string(r.SourceCell), string(r.TargetWorker), string(r.TargetCell)} {
		if !validOffloadField(id, 64) {
			return ErrBadQuery
		}
	}
	return nil
}

func NodeDrainHandler(backend NodeDrainBackend,
	audit func(context.Context, NodeDrainRequest, NodeDrainReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.NodeDrainEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		target, command, err := DecodeNodeDrainRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.NodeDrain(r.Context(), target, command)
		if audit != nil {
			audit(r.Context(), command, result, err)
		}
		reply(w, result, err)
	}
}

func DecodeNodeDrainRequest(w http.ResponseWriter, r *http.Request) (ControlScope, NodeDrainRequest, error) {
	var command NodeDrainRequest
	target, err := decodeScopedControl(w, r, &command)
	if err != nil {
		return ControlScope{}, NodeDrainRequest{}, err
	}
	return target, command, command.Validate()
}

func (c *Client) NodeDrain(ctx context.Context, target ControlScope, command NodeDrainRequest) (NodeDrainReceipt, error) {
	if err := command.Validate(); err != nil {
		return NodeDrainReceipt{}, err
	}
	var receipt NodeDrainReceipt
	if err := c.submitControl(ctx, NodeDrainPath, target, command, &receipt); err != nil {
		return NodeDrainReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.NodeDrainTarget != command.NodeDrainTarget || receipt.RequestID != command.RequestID ||
		receipt.ChangeID == "" || receipt.Outcome != "drained" || receipt.TopologyVersion != command.ExpectedVersion+1 {
		return NodeDrainReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
