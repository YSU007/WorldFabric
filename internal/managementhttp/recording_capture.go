package managementhttp

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/management/observationarchive"
	v1 "distributed_world_engine/management/v1"
)

func recordingCapture(backend v1.Backend) http.HandlerFunc {
	captureSlot := make(chan struct{}, 1)
	return func(w http.ResponseWriter, r *http.Request) {
		target, command, err := v1.DecodeRecordingCaptureRequest(w, r)
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		if fields, ok := r.Context().Value(mutationAuditKey{}).(*[]any); ok {
			digest := sha256.Sum256([]byte(command.RequestID))
			*fields = append(*fields, "worker", command.Worker, "space", target.SpaceID,
				"frames", command.Frames, "interval_ms", command.IntervalMillis,
				"request_id_sha256", hex.EncodeToString(digest[:]))
		}
		if !admit(captureSlot) {
			v1.WriteError(w, v1.ErrRateLimited)
			return
		}
		defer func() { <-captureSlot }()
		caps, err := backend.Capabilities(r.Context())
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		if caps.InstanceID != target.InstanceID || caps.WorldID != target.WorldID {
			v1.WriteError(w, v1.ErrUnavailable)
			return
		}
		space := slices.IndexFunc(caps.Spaces, func(space v1.Space) bool { return space.ID == target.SpaceID })
		if space < 0 || !caps.Spaces[space].Bounds.Contains(command.Bounds.Min) ||
			!caps.Spaces[space].Bounds.Contains(command.Bounds.Max) {
			v1.WriteError(w, v1.ErrBadQuery)
			return
		}
		query := v1.Query{World: target.WorldID, Space: target.SpaceID, Worker: command.Worker, Bounds: command.Bounds, Limit: 128}
		archive, err := observationarchive.CaptureObservation(r.Context(), backend, query, observationarchive.CaptureOptions{
			InstanceID: target.InstanceID, Frames: command.Frames, Interval: time.Duration(command.IntervalMillis) * time.Millisecond,
		})
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		v1.WriteJSON(w, v1.RecordingCaptureResult{ControlScope: target, RecordingTarget: command.RecordingTarget,
			RequestID: command.RequestID, Archive: archive})
	}
}
