// Package observationarchive captures and verifies versioned Management observation archives.
package observationarchive

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

const (
	archiveType    = "observation-recording"
	payloadLimit   = 4 << 20
	containerLimit = 2*payloadLimit + 2048
	entryLimit     = 240
)

type LiveWorldConfig struct {
	MapID          string `json:"mapId"`
	MapName        string `json:"mapName"`
	Scenario       string `json:"scenario"`
	Seed           int64  `json:"seed"`
	Workers        int    `json:"workers"`
	ServerPlayers  int    `json:"serverPlayers"`
	GatewayPlayers int    `json:"gatewayPlayers"`
}

func (c LiveWorldConfig) valid() bool {
	return c.MapID != "" && len(c.MapID) <= 64 && c.MapName != "" && len(c.MapName) <= 128 &&
		c.Scenario != "" && len(c.Scenario) <= 64 && c.Seed >= -(1<<53-1) && c.Seed <= (1<<53-1) &&
		(c.Workers == 2 || c.Workers == 4 || c.Workers == 8) && c.ServerPlayers >= 1 &&
		c.GatewayPlayers >= 0 && c.GatewayPlayers <= 16 && c.ServerPlayers <= 10_000-c.GatewayPlayers
}

type Summary struct {
	SchemaVersion             string             `json:"schemaVersion"`
	Kind                      string             `json:"type"`
	WorldID                   foundation.WorldID `json:"worldId"`
	SpaceID                   foundation.SpaceID `json:"spaceId"`
	InstanceID                string             `json:"instanceId"`
	Runtime                   string             `json:"runtimeVersion,omitempty"`
	Profile                   string             `json:"profile,omitempty"`
	ProfileVersion            string             `json:"profileVersion,omitempty"`
	StartedAt                 time.Time          `json:"startedAt"`
	Integrity                 string             `json:"integrity"`
	Snapshots                 int                `json:"snapshots"`
	Deltas                    int                `json:"deltas"`
	DurationMS                int                `json:"durationMs"`
	NativeEvents              int                `json:"nativeEvents,omitempty"`
	MetricSamples             int                `json:"metricSamples,omitempty"`
	TileSnapshots             int                `json:"tileSnapshots,omitempty"`
	TileDeltas                int                `json:"tileDeltas,omitempty"`
	CameraSamples             int                `json:"cameraSamples,omitempty"`
	ObserverSamples           int                `json:"observerSamples,omitempty"`
	ObserverMembershipSamples int                `json:"observerMembershipSamples,omitempty"`
	PlayerObservations        int                `json:"playerObservations,omitempty"`
	LiveSessionID             string             `json:"liveSessionId,omitempty"`
	LiveWorldConfig           *LiveWorldConfig   `json:"liveWorldConfig,omitempty"`
	TraceRefs                 int                `json:"traceReferences,omitempty"`
}

type observationArchive struct {
	Version         string             `json:"version"`
	Type            string             `json:"type"`
	WorldID         foundation.WorldID `json:"worldId"`
	Space           v1.Space           `json:"space"`
	InstanceID      string             `json:"instanceId"`
	Runtime         string             `json:"runtimeVersion,omitempty"`
	Profile         string             `json:"profile,omitempty"`
	ProfileVersion  string             `json:"profileVersion,omitempty"`
	StartedAt       time.Time          `json:"startedAt"`
	LiveSessionID   string             `json:"liveSessionId,omitempty"`
	LiveWorldConfig *LiveWorldConfig   `json:"liveWorldConfig,omitempty"`
	Legacy          bool               `json:"legacy,omitempty"`
	Entries         []observationEntry `json:"entries"`
	Telemetry       []struct {
		Kind       string
		ElapsedMS  int
		ReceivedAt time.Time
		Page       *v1.EventPage
		Metrics    []v1.Metric
		Channel    string
	} `json:"telemetry,omitempty"`
}

type observationEntry struct {
	ElapsedMS  int               `json:"elapsedMs"`
	ReceivedAt time.Time         `json:"receivedAt"`
	Frame      archiveFrame      `json:"frame"`
	Camera     *recordedCamera   `json:"camera,omitempty"`
	Observer   *recordedObserver `json:"observer,omitempty"`
	Events     []json.RawMessage `json:"events,omitempty"`
}

type recordedPoint struct{ X, Y *float64 }

type recordedObserver struct {
	Kind, Shape           string
	ID, Revision          uint64 `json:",string"`
	SampledAt             time.Time
	Enabled               *bool
	Center                recordedPoint
	Radius, Width, Height float64
	Hysteresis            *float64
	Members               []string
	Source                *v1.ObserverSource `json:"source,omitempty"`
}

func (observer recordedObserver) valid() bool {
	if observer.Source != nil && (observer.Source.ID == "" ||
		len(observer.Source.ID) > 128 || observer.Source.InstanceID == "" || len(observer.Source.InstanceID) > 128) {
		return false
	}
	if (observer.Kind != "debug" && observer.Kind != "player") || observer.ID == 0 || observer.Revision == 0 ||
		observer.SampledAt.IsZero() || observer.Enabled == nil || observer.Hysteresis == nil ||
		*observer.Hysteresis < 0 || observer.Center.X == nil || observer.Center.Y == nil || !observer.validMembers() {
		return false
	}
	var dx, dy float64
	switch observer.Shape {
	case "circle":
		dx, dy = observer.Radius, observer.Radius
	case "rectangle":
		if observer.Kind == "player" {
			return false
		}
		dx, dy = observer.Width/2, observer.Height/2
	default:
		return false
	}
	x, y, margin := *observer.Center.X, *observer.Center.Y, *observer.Hysteresis
	return dx > 0 && dy > 0 && !math.IsInf(x+dx+margin, 0) && !math.IsInf(x-dx-margin, 0) &&
		!math.IsInf(y+dy+margin, 0) && !math.IsInf(y-dy-margin, 0)
}

func (observer recordedObserver) validMembers() bool {
	limit := profile.MaxPlayerObserverMembership
	if observer.Kind == "debug" {
		limit = world.MaxDebugMembership
	}
	if len(observer.Members) > limit || !*observer.Enabled && len(observer.Members) != 0 {
		return false
	}
	var previous uint64
	for _, value := range observer.Members {
		id, err := strconv.ParseUint(value, 10, 64)
		if err != nil || id <= previous || strconv.FormatUint(id, 10) != value {
			return false
		}
		previous = id
	}
	return true
}

type recordedCamera struct {
	Min, Max recordedPoint
}

func (camera recordedCamera) valid() bool {
	if camera.Min.X == nil || camera.Min.Y == nil || camera.Max.X == nil || camera.Max.Y == nil {
		return false
	}
	width, height := *camera.Max.X-*camera.Min.X, *camera.Max.Y-*camera.Min.Y
	return width > 0 && height > 0 && !math.IsInf(width, 0) && !math.IsInf(height, 0) &&
		!math.IsInf(1024/width, 0) && !math.IsInf(1024/height, 0)
}

type archivePlayerView struct {
	Actor, Sequence uint64 `json:",string"`
	SampledAt       time.Time
	Entered, Left   []string
	Visible         []struct {
		ID, Version uint64 `json:",string"`
		Kind        string
		Position    recordedPoint
	}
}

func (view *archivePlayerView) valid() bool {
	if view.Actor == 0 || view.Sequence == 0 || view.SampledAt.IsZero() ||
		len(view.Visible) > 256 || len(view.Entered) > 256 || len(view.Left) > 256 || view.Visible == nil || view.Entered == nil || view.Left == nil {
		return false
	}
	for _, ids := range [][]string{view.Entered, view.Left} {
		seen := make(map[uint64]bool, len(ids))
		for _, token := range ids {
			id, err := strconv.ParseUint(token, 10, 64)
			if err != nil || id == 0 || strconv.FormatUint(id, 10) != token || seen[id] {
				return false
			}
			seen[id] = true
		}
	}
	seen := make(map[uint64]bool, len(view.Visible))
	for _, entry := range view.Visible {
		if entry.ID == 0 || entry.Version == 0 || entry.Position.X == nil || entry.Position.Y == nil || len(entry.Kind) > 64 || seen[entry.ID] {
			return false
		}
		seen[entry.ID] = true
	}
	return true
}

type archiveFrame struct {
	v1.Frame
	Player    *archivePlayerView   `json:"sample,omitempty"`
	Gap       *bool                `json:"gap,omitempty"`
	TileFrame *v1.SpatialTileFrame `json:"tileFrame,omitempty"`
	Window    *struct {
		Level      uint8
		X, Y       uint16
		Width      uint16
		Height     uint16
		Kind       string            `json:"kind,omitempty"`
		Population string            `json:"population,omitempty"`
		Authority  foundation.NodeID `json:"authority,omitempty"`
	} `json:"window,omitempty"`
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
	if envelope.Version != "v2" && envelope.Version != "v3" && envelope.Version != "v4" || envelope.Algorithm != "SHA-256" || len(envelope.Data) > payloadLimit {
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
	if archive.Version != envelope.Version {
		return Summary{}, errors.New("recording envelope and payload versions differ")
	}
	return archive.summary()
}

func (a observationArchive) summary() (Summary, error) {
	if a.Version != "v2" && a.Version != "v3" && a.Version != "v4" || a.Type != archiveType || a.WorldID == "" || a.Space.ID == "" || a.InstanceID == "" ||
		a.StartedAt.IsZero() || !a.Space.Bounds.Valid() || len(a.Entries) == 0 || len(a.Entries) > entryLimit || len(a.Telemetry) > 480 {
		return Summary{}, errors.New("invalid observation recording metadata")
	}
	if a.LiveWorldConfig != nil && (a.Version != "v4" || !a.LiveWorldConfig.valid()) {
		return Summary{}, errors.New("invalid recorded Live World configuration")
	}
	if a.Version == "v4" {
		id, err := hex.DecodeString(a.LiveSessionID)
		if err != nil || len(id) != 16 || hex.EncodeToString(id) != a.LiveSessionID || a.Legacy || len(a.Telemetry) != 0 {
			return Summary{}, errors.New("invalid Live World Player recording scope")
		}
	}
	info := Summary{
		LiveSessionID: a.LiveSessionID, LiveWorldConfig: a.LiveWorldConfig,
		SchemaVersion: a.Version, Kind: a.Type, WorldID: a.WorldID, SpaceID: a.Space.ID, InstanceID: a.InstanceID,
		Runtime: a.Runtime, Profile: a.Profile, ProfileVersion: a.ProfileVersion, StartedAt: a.StartedAt, Integrity: "verified",
	}
	if a.Legacy {
		info.Integrity = "legacy"
	}
	var previous v1.Frame
	var priorTile v1.SpatialTileFrame
	var tilePage v1.SpatialTilePage
	var window v1.TileQuery
	seen := map[string]bool{}
	var observerKind string
	var observerID, recordedPlayer, playerSequence uint64
	var observerSource v1.ObserverSource
	for _, entry := range a.Entries {
		frame := entry.Frame
		if entry.ReceivedAt.IsZero() || entry.ElapsedMS < info.DurationMS || entry.ElapsedMS > 86_400_000 {
			return Summary{}, errors.New("invalid observation frame or playback time")
		}
		if camera := entry.Camera; camera != nil {
			if !camera.valid() {
				return Summary{}, errors.New("invalid recorded camera bounds")
			}
			info.CameraSamples++
		}
		if observer := entry.Observer; observer != nil {
			if !observer.valid() {
				return Summary{}, errors.New("invalid recorded Observer sample")
			}
			var source v1.ObserverSource
			if observer.Source != nil {
				source = *observer.Source
				allowedSources := a.Space.DebugObserverSources
				if observer.Kind == "player" {
					allowedSources = a.Space.PlayerObserverSources
				}
				if !slices.ContainsFunc(allowedSources, func(candidate v1.ObserverSource) bool {
					return candidate.ID == source.ID && candidate.InstanceID == source.InstanceID
				}) {
					return Summary{}, errors.New("recording contains an Observer source outside its Space")
				}
			}
			if observerID != 0 && (observer.Kind != observerKind || observer.ID != observerID || source != observerSource) {
				return Summary{}, errors.New("recording changes its Observer scope")
			}
			observerKind, observerID, observerSource = observer.Kind, observer.ID, source
			info.ObserverSamples++
			if observer.Members != nil {
				info.ObserverMembershipSamples++
			}
		}
		if frame.Type == "player-observation" {
			sample := frame.Player
			if a.Version != "v4" || sample == nil || !sample.valid() || frame.Gap == nil ||
				entry.Observer != nil || len(entry.Events) != 0 || frame.TileFrame != nil || frame.Snapshot != nil || frame.Delta != nil ||
				(recordedPlayer != 0 && (sample.Actor != recordedPlayer || sample.Sequence <= playerSequence ||
					!*frame.Gap && sample.Sequence-playerSequence != 1)) {
				return Summary{}, errors.New("invalid Live World Player observation or sequence")
			}
			recordedPlayer, playerSequence = sample.Actor, sample.Sequence
			info.PlayerObservations++
			info.DurationMS = entry.ElapsedMS
			continue
		}
		if a.Version == "v4" || frame.Player != nil {
			return Summary{}, errors.New("Player recordings contain only actual Player AOI samples")
		}
		if frame.Type == "spatial-tiles" {
			tile := frame.TileFrame
			if a.Version != "v3" || tile == nil || frame.Window == nil {
				return Summary{}, errors.New("invalid versioned aggregate frame")
			}
			point := frame.Window
			query := v1.TileQuery{World: a.WorldID, Space: a.Space.ID, Kind: point.Kind, Population: point.Population, AuthorityNode: point.Authority,
				GroupAuthority: tile.Page.AuthorityCounts != nil, Level: point.Level, X: point.X,
				Y: point.Y, Width: point.Width, Height: point.Height, Committed: tile.Page.Consistency == v1.TileConsistencyCommitted}
			if err := query.Validate(); err != nil {
				return Summary{}, errors.New("invalid recorded tile query")
			}
			if tile.Page.Coverage == v1.TileCoverageWorker && len(tile.Page.Sources) == 1 {
				query.Worker = tile.Page.Sources[0].WorkerID
			}
			if priorTile.StreamID != tile.StreamID {
				if seen[tile.StreamID] {
					return Summary{}, errors.New("recording reuses a closed aggregate stream")
				}
				priorTile, tilePage = v1.SpatialTileFrame{}, v1.SpatialTilePage{}
			} else if window != query {
				return Summary{}, errors.New("aggregate recording changes its active window")
			}
			if tile.Page.TopologyVersion != a.Space.TopologyVersion || tile.Page.WorldBounds != a.Space.Bounds {
				return Summary{}, errors.New("recorded aggregate scope differs from the archive")
			}
			next, ok := v1.ApplySpatialTileFrame(query, a.InstanceID, priorTile, tilePage, *tile)
			if !ok {
				return Summary{}, errors.New("invalid or discontinuous aggregate recording")
			}
			seen[tile.StreamID] = true
			priorTile, tilePage, window = *tile, next, query
			previous, info.DurationMS = v1.Frame{}, entry.ElapsedMS
			if tile.Type == "snapshot" {
				info.TileSnapshots++
			} else {
				info.TileDeltas++
			}
			continue
		}
		if frame.StreamID == "" || frame.TileFrame != nil || frame.Window != nil {
			return Summary{}, errors.New("invalid observation stream")
		}
		// Changing presentation closes the previous recorded stream.
		priorTile, tilePage = v1.SpatialTileFrame{}, v1.SpatialTilePage{}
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
		info.DurationMS, previous = entry.ElapsedMS, frame.Frame
	}
	traces := map[string]bool{}
	var last int
	eventScope, eventIDKey, observerLabel := "debug", "observerId", "Debug"
	if observerKind == "player" {
		eventScope, eventIDKey, observerLabel = "player_projection", "observerEntity", "Player"
	}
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
				payload, _ := event.Payload.(map[string]any)
				if observerSource.ID != "" && payload["scope"] == eventScope &&
					(observerKind == "player" || event.SourceID == string(observerSource.ID)) &&
					(event.SourceID != string(observerSource.ID) || event.InstanceID != observerSource.InstanceID ||
						payload[eventIDKey] != strconv.FormatUint(observerID, 10)) {
					return Summary{}, fmt.Errorf("recording mixes %s Observer source instances or IDs", observerLabel)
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
