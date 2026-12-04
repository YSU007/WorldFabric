package v1

import (
	"context"
	"net/http"
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	TraceCaptureAction     = "start-trace-capture"
	TraceCapturePath       = ControlPath + "/trace-capture"
	MinTraceCaptureSeconds = 5
	MaxTraceCaptureSeconds = 60
)

type TraceCaptureTarget struct {
	Worker          foundation.NodeID `json:"workerId"`
	DurationSeconds int               `json:"durationSeconds"`
}

type TraceCaptureRequest struct {
	TraceCaptureTarget
	RequestID string             `json:"requestId"`
	Confirm   TraceCaptureTarget `json:"confirm"`
}

type TraceCaptureReceipt struct {
	ControlScope
	TraceCaptureTarget
	RequestID string    `json:"requestId"`
	Outcome   string    `json:"outcome"`
	StartedAt time.Time `json:"startedAt"`
	EndsAt    time.Time `json:"endsAt"`
}

type TraceCaptureBackend interface {
	TraceCaptureEnabled() bool
	TraceCapture(context.Context, ControlScope, TraceCaptureRequest) (TraceCaptureReceipt, error)
}

func (r TraceCaptureRequest) Validate() error {
	if r.Confirm != r.TraceCaptureTarget || r.DurationSeconds < MinTraceCaptureSeconds ||
		r.DurationSeconds > MaxTraceCaptureSeconds || !validOffloadField(r.RequestID, 64) ||
		!validOffloadField(string(r.Worker), 64) {
		return ErrBadQuery
	}
	return nil
}

func DecodeTraceCaptureRequest(w http.ResponseWriter, r *http.Request) (ControlScope, TraceCaptureRequest, error) {
	var command TraceCaptureRequest
	target, err := decodeScopedControl(w, r, &command)
	if err != nil {
		return ControlScope{}, TraceCaptureRequest{}, err
	}
	return target, command, command.Validate()
}

func TraceCaptureHandler(backend TraceCaptureBackend,
	audit func(context.Context, TraceCaptureRequest, TraceCaptureReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.TraceCaptureEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		target, request, err := DecodeTraceCaptureRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		receipt, err := backend.TraceCapture(r.Context(), target, request)
		if audit != nil {
			audit(r.Context(), request, receipt, err)
		}
		reply(w, receipt, err)
	}
}

func (c *Client) TraceCapture(ctx context.Context, target ControlScope, request TraceCaptureRequest) (TraceCaptureReceipt, error) {
	if err := request.Validate(); err != nil {
		return TraceCaptureReceipt{}, err
	}
	var receipt TraceCaptureReceipt
	if err := c.submitControl(ctx, TraceCapturePath, target, request, &receipt); err != nil {
		return TraceCaptureReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.TraceCaptureTarget != request.TraceCaptureTarget ||
		receipt.RequestID != request.RequestID || receipt.Outcome != "started" ||
		receipt.StartedAt.IsZero() || receipt.EndsAt.Sub(receipt.StartedAt) != time.Duration(request.DurationSeconds)*time.Second {
		return TraceCaptureReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
