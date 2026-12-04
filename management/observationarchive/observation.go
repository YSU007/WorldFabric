// Package observationarchive captures and verifies versioned Management observation archives.
package observationarchive

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const (
	archiveType    = "observation-recording"
	payloadLimit   = 4 << 20
	containerLimit = 2*payloadLimit + 2048
	entryLimit     = 240
)

type Summary struct {
	SchemaVersion  string             `json:"schemaVersion"`
	Kind           string             `json:"type"`
	WorldID        foundation.WorldID `json:"worldId"`
	SpaceID        foundation.SpaceID `json:"spaceId"`
	InstanceID     string             `json:"instanceId"`
	Runtime        string             `json:"runtimeVersion,omitempty"`
	Profile        string             `json:"profile,omitempty"`
	ProfileVersion string             `json:"profileVersion,omitempty"`
	StartedAt      time.Time          `json:"startedAt"`
	Integrity      string             `json:"integrity"`
	Snapshots      int                `json:"snapshots"`
	Deltas         int                `json:"deltas"`
	DurationMS     int                `json:"durationMs"`
	NativeEvents   int                `json:"nativeEvents,omitempty"`
	MetricSamples  int                `json:"metricSamples,omitempty"`
	TraceRefs      int                `json:"traceReferences,omitempty"`
}

type observationArchive struct {
	Version        string             `json:"version"`
	Type           string             `json:"type"`
	WorldID        foundation.WorldID `json:"worldId"`
	Space          v1.Space           `json:"space"`
	InstanceID     string             `json:"instanceId"`
	Runtime        string             `json:"runtimeVersion,omitempty"`
	Profile        string             `json:"profile,omitempty"`
	ProfileVersion string             `json:"profileVersion,omitempty"`
	StartedAt      time.Time          `json:"startedAt"`
	Legacy         bool               `json:"legacy,omitempty"`
	Entries        []observationEntry `json:"entries"`
	Telemetry      []struct {
		Kind       string
		ElapsedMS  int
		ReceivedAt time.Time
		Page       *v1.EventPage
		Metrics    []v1.Metric
		Channel    string
	} `json:"telemetry,omitempty"`
}

type observationEntry struct {
	ElapsedMS  int       `json:"elapsedMs"`
	ReceivedAt time.Time `json:"receivedAt"`
	Frame      v1.Frame  `json:"frame"`
}

type observationEnvelope struct {
	Version   string `json:"version"`
	Type      string `json:"type"`
	Digest    string `json:"digest"`
	Algorithm string `json:"algorithm"`
	Data      string `json:"data"`
}

func Inspect(input io.Reader) (Summary, error) {
	body, err := io.ReadAll(io.LimitReader(input, containerLimit+1))
	if err != nil {
		return Summary{}, err
	}
	if len(body) > containerLimit {
		return Summary{}, errors.New("recording file exceeds the size limit")
	}
	var envelope observationEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return Summary{}, fmt.Errorf("invalid observation recording: %w", err)
	}
	if envelope.Type != archiveType {
		return Summary{}, errors.New("unknown recording type")
	}
	if envelope.Version == "v1" {
		return inspectLegacy(body)
	}
	if envelope.Version != "v2" || envelope.Algorithm != "SHA-256" || len(envelope.Data) > payloadLimit {
		return Summary{}, errors.New("unsupported recording envelope or payload size")
	}
	digest := sha256.Sum256([]byte(envelope.Data))
	if envelope.Digest != hex.EncodeToString(digest[:]) {
		return Summary{}, errors.New("recording failed its SHA-256 integrity check")
	}
	var archive observationArchive
	if err := json.Unmarshal([]byte(envelope.Data), &archive); err != nil {
		return Summary{}, fmt.Errorf("invalid observation payload: %w", err)
	}
	return archive.summary()
}

func (a observationArchive) summary() (Summary, error) {
	if a.Version != "v2" || a.Type != archiveType || a.WorldID == "" || a.Space.ID == "" || a.InstanceID == "" ||
		a.StartedAt.IsZero() || !a.Space.Bounds.Valid() || len(a.Entries) == 0 || len(a.Entries) > entryLimit || len(a.Telemetry) > 480 {
		return Summary{}, errors.New("invalid observation recording metadata")
	}
	info := Summary{
		SchemaVersion: a.Version, Kind: a.Type, WorldID: a.WorldID, SpaceID: a.Space.ID, InstanceID: a.InstanceID,
		Runtime: a.Runtime, Profile: a.Profile, ProfileVersion: a.ProfileVersion, StartedAt: a.StartedAt, Integrity: "verified",
	}
	if a.Legacy {
		info.Integrity = "legacy"
	}
	var previous v1.Frame
	seen := map[string]bool{}
	for _, entry := range a.Entries {
		frame := entry.Frame
		if entry.ReceivedAt.IsZero() || entry.ElapsedMS < info.DurationMS || entry.ElapsedMS > 86_400_000 || frame.StreamID == "" {
			return Summary{}, errors.New("invalid observation frame or playback time")
		}
		if frame.StreamID == previous.StreamID &&
			(frame.Sequence <= previous.Sequence || frame.Sequence-previous.Sequence != 1) {
			return Summary{}, errors.New("discontinuous observation frame")
		}
		switch frame.Type {
		case "snapshot":
			if frame.Snapshot == nil || !snapshotScope(*frame.Snapshot, a.WorldID, a.Space, a.InstanceID) ||
				seen[frame.StreamID] && frame.StreamID != previous.StreamID {
				return Summary{}, errors.New("snapshot scope differs from the recording or reuses a closed stream")
			}
			seen[frame.StreamID] = true
			info.Snapshots++
		case "delta":
			if frame.Delta == nil || len(frame.Delta.Moves) != 0 || previous.StreamID != frame.StreamID || previous.Sequence != frame.Base ||
				!validChanges(frame.Delta.Upsert, frame.Delta.Remove) {
				return Summary{}, errors.New("recording contains a missing or disconnected delta")
			}
			info.Deltas++
		default:
			return Summary{}, errors.New("unsupported observation frame")
		}
		info.DurationMS, previous = entry.ElapsedMS, frame
	}
	traces := map[string]bool{}
	var last int
	for _, point := range a.Telemetry {
		if point.ElapsedMS < last || point.ElapsedMS > 86_400_000 || point.ReceivedAt.IsZero() {
			return Summary{}, errors.New("invalid observation telemetry time")
		}
		switch point.Kind {
		case "events":
			if point.Page == nil || point.Page.SourceID == "" || len(point.Page.Events) > v1.MaxEventPage {
				return Summary{}, errors.New("invalid native event page")
			}
			for _, event := range point.Page.Events {
				if event.WorldID != a.WorldID || event.SpaceID != a.Space.ID || event.SourceID != point.Page.SourceID ||
					event.SourceGeneration != point.Page.Next.Generation || event.EventOrigin != v1.NativeRuntimeEvent {
					return Summary{}, errors.New("native event differs from the archived source scope")
				}
				if event.TraceID != "" {
					traces[event.TraceID] = true
				}
				info.NativeEvents++
			}
		case "metrics":
			if len(point.Metrics) > 320 {
				return Summary{}, errors.New("invalid metric sample size")
			}
			info.MetricSamples++
		case "unavailable":
			if point.Channel != "events" && point.Channel != "metrics" {
				return Summary{}, errors.New("unknown observation channel")
			}
		default:
			return Summary{}, errors.New("unknown observation telemetry kind")
		}
		last = point.ElapsedMS
		info.DurationMS = max(info.DurationMS, point.ElapsedMS)
	}
	info.TraceRefs = len(traces)
	return info, nil
}

func snapshotScope(snapshot v1.Snapshot, world foundation.WorldID, space v1.Space, instance string) bool {
	return snapshot.WorldID == world && snapshot.SpaceID == space.ID && snapshot.InstanceID == instance &&
		snapshot.TopologyVersion == space.TopologyVersion && !snapshot.SampledAt.IsZero() &&
		validChanges(snapshot.Entities, nil)
}

func validChanges(upsert []v1.Entity, remove []string) bool {
	if len(upsert) > v1.MaxViewport || len(remove) > v1.MaxViewport {
		return false
	}
	seen := make(map[foundation.EntityID]bool, len(upsert)+len(remove))
	for _, entity := range upsert {
		if entity.ID == 0 || seen[entity.ID] {
			return false
		}
		seen[entity.ID] = true
	}
	for _, value := range remove {
		id, err := strconv.ParseUint(value, 10, 64)
		if err != nil || id == 0 || seen[foundation.EntityID(id)] {
			return false
		}
		seen[foundation.EntityID(id)] = true
	}
	return true
}

func inspectLegacy(body []byte) (Summary, error) {
	if len(body) > payloadLimit {
		return Summary{}, errors.New("legacy recording exceeds the size limit")
	}
	var archive struct {
		Space  v1.Space
		Frames []struct{ Snapshot v1.Snapshot }
	}
	if err := json.Unmarshal(body, &archive); err != nil || archive.Space.ID == "" ||
		len(archive.Frames) == 0 || len(archive.Frames) > 120 {
		return Summary{}, errors.New("invalid legacy observation recording")
	}
	first := archive.Frames[0].Snapshot
	if first.WorldID == "" || first.InstanceID == "" || first.SampledAt.IsZero() {
		return Summary{}, errors.New("legacy recording metadata is incomplete")
	}
	info := Summary{SchemaVersion: "v1", Kind: archiveType, WorldID: first.WorldID, SpaceID: archive.Space.ID,
		InstanceID: first.InstanceID, StartedAt: first.SampledAt, Integrity: "legacy", Snapshots: len(archive.Frames)}
	for _, frame := range archive.Frames {
		if !snapshotScope(frame.Snapshot, first.WorldID, archive.Space, first.InstanceID) {
			return Summary{}, errors.New("legacy snapshot scope differs from the recording")
		}
		info.DurationMS = max(info.DurationMS, int(frame.Snapshot.SampledAt.Sub(first.SampledAt).Milliseconds()))
	}
	return info, nil
}
