package profile

import (
	"context"
	"errors"
	"math"
	"regexp"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

// PlayerAOISettings defines the entry radius and the extra exit margin of a
// circular, entity-relative player observer. Zero MaxEntities means unlimited.
type PlayerAOISettings struct {
	Radius      float64 `json:"radius"`
	Hysteresis  float64 `json:"hysteresis"`
	MaxEntities int     `json:"maxEntities"`
}

// PlayerAOIOverride replaces the override as a unit. Omitted fields inherit
// the Profile default. Visibility remains governed by the Profile predicate.
type PlayerAOIOverride struct {
	Radius      *float64 `json:"radius,omitempty"`
	Hysteresis  *float64 `json:"hysteresis,omitempty"`
	MaxEntities *int     `json:"maxEntities,omitempty"`
}

// PlayerAOILimits bounds the effective configuration of an authorized write.
type PlayerAOILimits struct {
	MaxOuterRadius float64 `json:"maxOuterRadius"`
	MaxEntities    int     `json:"maxEntities"`
}

// PlayerObserverSamplingMode describes how the Profile starts an authorized observation.
type PlayerObserverSamplingMode string

const PlayerObserverOnRequest PlayerObserverSamplingMode = "on-request"

// PlayerAOIConfiguration is scoped to a joined player in the hosting Profile.
// Overrides and revisions are ephemeral and end when the player leaves.
type PlayerAOIConfiguration struct {
	Entity           foundation.EntityID        `json:"entityId,string"`
	Revision         uint64                     `json:"revision,string"`
	VisibilityPolicy string                     `json:"visibilityPolicy"`
	SamplingMode     PlayerObserverSamplingMode `json:"samplingMode,omitempty"`
	Defaults         PlayerAOISettings          `json:"defaults"`
	Override         PlayerAOIOverride          `json:"override"`
	Effective        PlayerAOISettings          `json:"effective"`
	Limits           *PlayerAOILimits           `json:"limits,omitempty"`
}

// PlayerObserverInspection reports the current Profile configuration. It does
// not advance a player's observation cursor.
type PlayerObserverInspection interface {
	InspectPlayerObserver(context.Context, foundation.EntityID) (PlayerAOIConfiguration, error)
}

// PlayerObserverControl is for trusted hosts that enforce independent
// authorization. The Profile retains the final policy and revision checks.
type PlayerObserverControl interface {
	PlayerObserverInspection
	PlayerObserverControlEnabled() bool
	ConfigurePlayerObserver(context.Context, foundation.EntityID, uint64, PlayerAOIOverride) (PlayerAOIConfiguration, error)
}

// PlayerObserverConfigurationControl lets an authorized host capture the Profile's
// actual decision in its own source journal. The callback must be non-blocking.
type PlayerObserverConfigurationControl interface {
	PlayerObserverControl
	ConfigurePlayerObserverAndRecord(context.Context, foundation.EntityID, uint64, PlayerAOIOverride, func(PlayerObserverConfigurationEvent)) (PlayerAOIConfiguration, error)
}

// PlayerObserverConfigurationRequest identifies one revision-checked change.
// RequestID is optional. A matching retry can recover the last tagged result
// while that result is still the player's current configuration.
type PlayerObserverConfigurationRequest struct {
	Entity           foundation.EntityID
	ExpectedRevision uint64
	Override         PlayerAOIOverride
	RequestID        string
}

var playerObserverRequestID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

func (r PlayerObserverConfigurationRequest) HasValidRequestID() bool {
	return r.RequestID == "" || len(r.RequestID) <= 64 && playerObserverRequestID.MatchString(r.RequestID)
}

type PlayerObserverConfigurationResult struct {
	Configuration PlayerAOIConfiguration
	Replayed      bool
}

// RetriablePlayerObserverControl is an optional extension for Profile hosts
// that accept explicitly keyed requests through the same authorization path.
type RetriablePlayerObserverControl interface {
	ConfigurePlayerObserverRequest(context.Context, PlayerObserverConfigurationRequest, func(PlayerObserverConfigurationEvent)) (PlayerObserverConfigurationResult, error)
}

var ErrConfigurationRetryUnsupported = errors.New("player observer configuration retries unsupported")

// PlayerObserverEventSource reports whether this Profile publishes native Player Observer history.
type PlayerObserverEventSource interface {
	PlayerObserverEventsEnabled() bool
}

// PlayerObserverConfigurationEvent is one accepted change or one rejection of a
// Runtime configuration decision. Previous is present only for an accepted change.
type PlayerObserverConfigurationEvent struct {
	Entity      foundation.EntityID
	Revision    uint64
	Previous    *PlayerAOIConfiguration
	Current     PlayerAOIConfiguration
	Rejection   string
	OperationID string
	TraceID     string
	SpanID      string
}

// MaxPlayerObserverMembership bounds diagnostic inspection independently of
// the supported visibility policy for an individual Profile.
const MaxPlayerObserverMembership = 1024

// PlayerObservationGeometry captures the actual circular region used for
// membership evaluation. Its center comes from the same observation as the
// reported entry and exit boundaries.
type PlayerObservationGeometry struct {
	Center     foundation.Vec2 `json:"center"`
	Radius     float64         `json:"radius"`
	ExitRadius float64         `json:"exitRadius"`
}

func (g PlayerObservationGeometry) Valid() bool {
	return g.Center.Valid() && g.Radius > 0 && g.ExitRadius >= g.Radius && !math.IsInf(g.ExitRadius, 0)
}

// PlayerObservationExclusions counts candidates rejected at successive stages
// of an actual Profile query. It contains no identifiers or locations.
type PlayerObservationExclusions struct {
	Measured               bool   `json:"-"`
	OutsideEffectiveRegion uint32 `json:"outsideEffectiveRegion"`
	VisibilityPolicy       uint32 `json:"visibilityPolicy"`
	EntityLimit            uint32 `json:"entityLimit"`
}

// PlayerObserverSample describes an already executed observation. More than one
// projection may observe an entity. ProjectionID identifies the bound session.
type PlayerObserverSample struct {
	ProjectionID string
	Sequence     uint64
	Revision     uint64
	SampledAt    time.Time
	Duration     time.Duration
	// TransitionFrom is the prior authorized baseline time for these Enter
	// and Leave counts. Initial and resynchronized samples leave it unset.
	TransitionFrom time.Time
	// PayloadBytes is the encoded observation body where a transport produced
	// one. Zero indicates that the projection does not report a body size.
	PayloadBytes uint64
	WorkerRead   ObserverReadDiagnostics
	Geometry     PlayerObservationGeometry
	Exclusions   PlayerObservationExclusions
	Visible      []foundation.EntityID
	Entered      int
	Left         int
	Reset        bool
}

// RecordTransitionFrom binds the current changes to the immediately preceding
// committed projection. It never reads the Runtime or advances the cursor.
func (s *PlayerObserverSample) RecordTransitionFrom(previous PlayerObserverSample) {
	if s.Reset || s.ProjectionID == "" || s.ProjectionID != previous.ProjectionID ||
		previous.Sequence == 0 || s.Sequence <= 1 || previous.Sequence != s.Sequence-1 ||
		previous.SampledAt.IsZero() || !previous.SampledAt.Before(s.SampledAt) {
		return
	}
	s.TransitionFrom = previous.SampledAt
}

type PlayerObserverSampleReader interface {
	PlayerObserverSample(context.Context, foundation.EntityID) (PlayerObserverSample, bool)
}

// PlayerObserverConfigurationRecorder is an optional Runtime diagnostic sink.
// Recording must not wait for a Management subscriber.
type PlayerObserverConfigurationRecorder interface {
	PlayerObserverEventSource
	RecordPlayerObserverConfiguration(PlayerObserverConfigurationEvent)
}

// PlayerObserverDiagnostics observes configuration outcomes since the Profile started.
type PlayerObserverDiagnostics interface {
	PlayerObserverConfigurationCounts() (updates, rejections uint64, available bool)
}

// PlayerObserverProjection reports the effective settings used by the actual
// authorized observation, including a retained regional session when supplied.
type PlayerObserverProjection interface {
	ObserveWithConfiguration(context.Context, foundation.EntityID, map[foundation.EntityID]struct{}) ([]entity.View, PlayerAOIConfiguration, error)
	ObserveSessionWithConfiguration(context.Context, foundation.EntityID, map[foundation.EntityID]struct{}, *Observer) ([]entity.View, PlayerAOIConfiguration, error)
}

// PlayerObserverGeometryProjection is an optional extension for Profiles that
// report exact observation geometry. A nil Observer selects a direct query.
type PlayerObserverGeometryProjection interface {
	ObserveProjection(context.Context, foundation.EntityID, map[foundation.EntityID]struct{}, *Observer) ([]entity.View, PlayerAOIConfiguration, PlayerObservationGeometry, error)
}

// PlayerObserverExclusionProjection is an optional diagnostic projection.
type PlayerObserverExclusionProjection interface {
	ObserveProjectionWithExclusions(context.Context, foundation.EntityID, map[foundation.EntityID]struct{}, *Observer) ([]entity.View, PlayerAOIConfiguration, PlayerObservationGeometry, PlayerObservationExclusions, error)
}

// MaxPlayerObserverCenters bounds the number of retained projection centers in
// one Profile instance. Sessions over the diagnostic budget keep operating.
const MaxPlayerObserverCenters = 128

type PlayerObserverCenter struct {
	Position foundation.Vec2
	At       time.Time
}

type PlayerObserverCenters struct {
	Open    uint64
	Centers []PlayerObserverCenter
}

// PlayerObserverCenterReader reads registered sessions' completed samples.
// Open includes active sessions without an available retained center.
type PlayerObserverCenterReader interface {
	PlayerObserverCenters(context.Context) (PlayerObserverCenters, error)
}
