package v1

import (
	"context"
	"encoding/json"
	"net/http"

	"distributed_world_engine/engine/foundation"
)

const (
	RecordingCaptureAction = "capture-observation"
	RecordingCapturePath   = ControlPath + "/recording-capture"
	MaxManagedRecordFrames = 6
	MinManagedRecordMillis = 250
	MaxManagedRecordMillis = 400
)

type RecordingTarget struct {
	Worker         foundation.NodeID `json:"workerId"`
	Bounds         foundation.Bounds `json:"bounds"`
	Frames         int               `json:"frames"`
	IntervalMillis int               `json:"intervalMillis"`
}

type RecordingCaptureRequest struct {
	RecordingTarget
	RequestID string          `json:"requestId"`
	Confirm   RecordingTarget `json:"confirm"`
}

type RecordingCaptureResult struct {
	ControlScope
	RecordingTarget
	RequestID string          `json:"requestId"`
	Archive   json.RawMessage `json:"archive"`
}

func (r RecordingCaptureRequest) Validate() error {
	if r.Confirm != r.RecordingTarget || !validOffloadField(r.RequestID, 64) ||
		!validOffloadField(string(r.Worker), 64) || !r.Bounds.Valid() || r.Frames < 2 ||
		r.Frames > MaxManagedRecordFrames || r.IntervalMillis < MinManagedRecordMillis || r.IntervalMillis > MaxManagedRecordMillis {
		return ErrBadQuery
	}
	return nil
}

func DecodeRecordingCaptureRequest(w http.ResponseWriter, r *http.Request) (ControlScope, RecordingCaptureRequest, error) {
	var request RecordingCaptureRequest
	target, err := decodeScopedControl(w, r, &request)
	if err != nil {
		return ControlScope{}, RecordingCaptureRequest{}, err
	}
	return target, request, request.Validate()
}

func (c *Client) RecordingCapture(ctx context.Context, target ControlScope, request RecordingCaptureRequest) (RecordingCaptureResult, error) {
	if err := request.Validate(); err != nil {
		return RecordingCaptureResult{}, err
	}
	var result RecordingCaptureResult
	if err := c.submitControl(ctx, RecordingCapturePath, target, request, &result); err != nil {
		return RecordingCaptureResult{}, err
	}
	if result.ControlScope != target || result.RecordingTarget != request.RecordingTarget ||
		result.RequestID != request.RequestID || len(result.Archive) == 0 {
		return RecordingCaptureResult{}, ErrUnavailable
	}
	return result, nil
}
