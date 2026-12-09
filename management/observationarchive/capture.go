package observationarchive

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	v1 "distributed_world_engine/management/v1"
)

type CaptureOptions struct {
	Frames     int
	Interval   time.Duration
	InstanceID string
}

func (o CaptureOptions) Valid() bool {
	return o.Frames >= 2 && o.Frames <= entryLimit && o.Interval >= 250*time.Millisecond &&
		o.Interval <= 10*time.Second && time.Duration(o.Frames-1)*o.Interval < 2*time.Minute
}

// CaptureObservation records a bounded Management Snapshot and derived Delta
// sequence with the same integrity envelope used by Studio.
func CaptureObservation(ctx context.Context, source v1.Backend, query v1.Query, options CaptureOptions) ([]byte, error) {
	if !options.Valid() || !query.Bounds.Valid() || query.After != 0 || query.Limit <= 0 || query.Limit > v1.MaxPage {
		return nil, v1.ErrBadQuery
	}
	caps, err := source.Capabilities(ctx)
	if err != nil {
		return nil, err
	}
	space := slices.IndexFunc(caps.Spaces, func(space v1.Space) bool { return space.ID == query.Space })
	if space < 0 || query.World != caps.WorldID || caps.InstanceID == "" ||
		(options.InstanceID != "" && options.InstanceID != caps.InstanceID) {
		return nil, v1.ErrNotFound
	}
	if client, ok := source.(*v1.Client); ok {
		source = client.WithInstance(caps.InstanceID)
	}
	var seed [16]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return nil, err
	}
	stream := hex.EncodeToString(seed[:])
	started := time.Now()
	archive := observationArchive{Version: "v2", Type: archiveType, InstanceID: caps.InstanceID, WorldID: caps.WorldID,
		Space: caps.Spaces[space], Runtime: caps.EngineVersion, Profile: caps.Profile, ProfileVersion: caps.ProfileVersion,
		StartedAt: started.UTC(), Entries: make([]observationEntry, 0, options.Frames)}
	metadata, err := json.Marshal(archive)
	if err != nil {
		return nil, err
	}
	used := len(metadata)
	var previous v1.Snapshot
	var eventSequence uint64
	for i := range options.Frames {
		if i != 0 {
			timer := time.NewTimer(options.Interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		snapshot, err := source.Snapshot(ctx, query)
		if err != nil {
			return nil, err
		}
		if snapshot.Next != 0 {
			return nil, fmt.Errorf("%w: observation viewport is truncated", v1.ErrBudget)
		}
		if !snapshotScope(snapshot, archive.WorldID, archive.Space, archive.InstanceID) ||
			len(snapshot.Entities) > query.Limit || (i > 0 && snapshot.SampledAt.Before(previous.SampledAt)) {
			return nil, fmt.Errorf("%w: observation scope, topology or time changed during capture", v1.ErrUnavailable)
		}
		at := time.Now()
		frame := v1.Frame{StreamID: stream, Sequence: uint64(i) + 1}
		if i == 0 {
			frame.Type, frame.Snapshot = "snapshot", &snapshot
		} else {
			delta := v1.CompareWithEventLimit(previous, snapshot, stream, &eventSequence, 256)
			frame.Type, frame.Base, frame.Delta = "delta", uint64(i), &delta
		}
		entry := observationEntry{ElapsedMS: int(at.Sub(started).Milliseconds()), ReceivedAt: at.UTC(), Frame: archiveFrame{Frame: frame}}
		wire, err := json.Marshal(entry)
		if err != nil {
			return nil, err
		}
		used += len(wire) + 1
		if used > payloadLimit {
			return nil, fmt.Errorf("%w: observation recording exceeds the size limit", v1.ErrBudget)
		}
		archive.Entries = append(archive.Entries, entry)
		previous = snapshot
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := archive.summary(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(archive)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(data)
	envelope, err := json.Marshal(observationEnvelope{
		Version: "v2", Type: archiveType, Digest: hex.EncodeToString(digest[:]), Algorithm: "SHA-256", Data: string(data),
	})
	if err != nil {
		return nil, err
	}
	if len(envelope) > containerLimit {
		return nil, fmt.Errorf("%w: observation recording exceeds the size limit", v1.ErrBudget)
	}
	return envelope, nil
}
