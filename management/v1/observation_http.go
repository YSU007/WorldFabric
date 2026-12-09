package v1

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"time"
)

// serveObservation streams bounded NDJSON frames so management clients can
// consume changes independently from Studio or a WebSocket implementation.
func serveObservation(w http.ResponseWriter, r *http.Request, backend Backend) {
	q, err := ParseQuery(r.URL.Query())
	if err != nil || q.After != 0 {
		WriteError(w, ErrBadQuery)
		return
	}
	streamID, err := newObservationStreamID()
	if err != nil {
		WriteError(w, err)
		return
	}
	ctx := r.Context()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var previous Snapshot
	var sequence, eventSequence uint64
	for {
		queryCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		current, err := backend.Snapshot(queryCtx, q)
		stop()
		if err != nil {
			if sequence == 0 {
				WriteError(w, err)
			}
			// A terminated stream invalidates its baseline. The next query
			// establishes a fresh snapshot with a distinct stream ID.
			return
		}
		if sequence > 0 && previous.InstanceID != current.InstanceID {
			return
		}
		sequence++
		frame := Frame{StreamID: streamID, Sequence: sequence}
		if sequence == 1 || previous.TopologyVersion != current.TopologyVersion {
			frame.Type, frame.Snapshot = "snapshot", &current
		} else {
			delta := Compare(previous, current, streamID, &eventSequence)
			frame.Type, frame.Base, frame.Delta = "delta", sequence-1, &delta
		}
		payload, err := json.Marshal(frame)
		if err != nil || len(payload) > MaxPayload {
			if sequence == 1 {
				WriteError(w, ErrBudget)
			}
			return
		}
		if sequence == 1 {
			w.Header().Set("Content-Type", "application/x-ndjson")
		}
		if err := flushNDJSON(w, payload); err != nil {
			return
		}
		previous = current
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func newObservationStreamID() (string, error) {
	var seed [16]byte
	_, err := rand.Read(seed[:])
	return hex.EncodeToString(seed[:]), err
}
