// Package v1 defines the public WorldFabric Management protocol.
package v1

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	Version       = "v1"
	Prefix        = "/management/v1"
	VersionHeader = "WorldFabric-Management-Version"
	MaxPage       = 512
	MaxViewport   = 1024
	ViewportPath  = Prefix + "/viewport"
	ViewportQuery = "expanded-viewport"
	MaxPayload    = 2 << 20
)

var (
	ErrUnsupported     = errors.New("unsupported capability")
	ErrConflict        = errors.New("operation conflicts with current Runtime state")
	ErrBadQuery        = errors.New("invalid inspection query")
	ErrNotFound        = errors.New("inspection target not found")
	ErrBudget          = errors.New("inspection budget exceeded; narrow the viewport")
	ErrUnavailable     = errors.New("management source unavailable")
	ErrUnauthenticated = errors.New("management authentication required")
	ErrForbidden       = errors.New("management permission denied")
	ErrRateLimited     = errors.New("management request rate limited")
	ErrRequestTooLarge = errors.New("management request too large")
)

type Capabilities struct {
	APIVersion                   string              `json:"apiVersion"`
	EngineVersion                string              `json:"engineVersion,omitempty"`
	InstanceID                   string              `json:"instanceId"`
	WorldID                      foundation.WorldID  `json:"worldId"`
	WorkerID                     foundation.NodeID   `json:"workerId,omitempty"`
	NodeID                       foundation.NodeID   `json:"nodeId,omitempty"`
	NodeRole                     string              `json:"nodeRole,omitempty"`
	Mode                         string              `json:"mode"`
	Profile                      string              `json:"profile"`
	ProfileVersion               string              `json:"profileVersion,omitempty"`
	Permissions                  []string            `json:"permissions"`
	Spaces                       []Space             `json:"spaces"`
	Queries                      []string            `json:"queries"`
	EventSources                 []foundation.NodeID `json:"eventSources,omitempty"`
	EventTypes                   []string            `json:"eventTypes"`
	Control                      []string            `json:"control"`
	PlayerObserverRequestRetries bool                `json:"playerObserverRequestRetries,omitempty"`
	Diagnostics                  []string            `json:"diagnostics"`
	Limits                       []string            `json:"limits"`
}

type Space struct {
	ID                         foundation.SpaceID     `json:"id"`
	Bounds                     foundation.Bounds      `json:"bounds"`
	TopologyVersion            uint64                 `json:"topologyVersion,string"`
	SpatialTileDepth           uint8                  `json:"spatialTileDepth,omitempty"`
	SpatialTileMovers          bool                   `json:"spatialTileMovers,omitempty"`
	SpatialTilePlanMovers      bool                   `json:"spatialTilePlanMovers,omitempty"`
	SpatialTileKinds           []string               `json:"spatialTileKinds,omitempty"`
	CommittedSpatialTileKinds  []string               `json:"committedSpatialTileKinds,omitempty"`
	DebugObservers             bool                   `json:"debugObservers,omitempty"`
	DebugObserverSources       []ObserverSource       `json:"debugObserverSources,omitempty"`
	PlayerObservers            bool                   `json:"playerObservers,omitempty"`
	PlayerObserverEventSources []foundation.NodeID    `json:"playerObserverEventSources,omitempty"`
	PlayerObserverSources      []PlayerObserverSource `json:"playerObserverSources,omitempty"`
	ChunkSize                  float64                `json:"chunkSize"`
	ChunkPopulation            bool                   `json:"chunkPopulation,omitempty"`
	Cadence                    string                 `json:"cadence"`
	Cells                      []Cell                 `json:"cells"`
	Layers                     []string               `json:"layers"`
}

// ObserverSource identifies a dependent Runtime source in a Studio Space.
type ObserverSource struct {
	ID            foundation.NodeID `json:"id"`
	InstanceID    string            `json:"instanceId"`
	History       bool              `json:"history,omitempty"`
	Density       bool              `json:"density,omitempty"`
	DensityRegion bool              `json:"densityRegion,omitempty"`
	CanConfigure  bool              `json:"canConfigure,omitempty"`
}

// PlayerObserverSource identifies a dependent Player Observer runtime.
type PlayerObserverSource = ObserverSource

type Cell struct {
	ID     foundation.CellID `json:"id"`
	Bounds foundation.Bounds `json:"bounds"`
	Worker foundation.NodeID `json:"worker,omitempty"`
}

type Entity struct {
	ID              foundation.EntityID `json:"id,string"`
	Kind            string              `json:"kind"`
	Position        foundation.Vec2     `json:"position"`
	Velocity        *foundation.Vec2    `json:"velocity,omitempty"`
	Version         foundation.Version  `json:"version,string,omitempty"`
	ViewVersion     foundation.Version  `json:"viewVersion,string"`
	SpatialCell     foundation.CellID   `json:"spatialCell"`
	AuthorityCell   foundation.CellID   `json:"authorityCell"`
	AuthorityWorker foundation.NodeID   `json:"authorityWorker,omitempty"`
	Epoch           foundation.Epoch    `json:"epoch,string"`
}

type Ghost struct {
	ReplicaCell foundation.CellID  `json:"replicaCell"`
	SourceCell  foundation.CellID  `json:"sourceCell"`
	Epoch       foundation.Epoch   `json:"epoch,string"`
	ViewVersion foundation.Version `json:"viewVersion,string"`
}

type Detail struct {
	Entity
	Components        map[string][]byte `json:"components,omitempty"`
	ComponentsOmitted bool              `json:"componentsOmitted"`
	Ghosts            []Ghost           `json:"ghosts"`
	GhostsOmitted     bool              `json:"ghostsOmitted"`
	GhostsUnavailable bool              `json:"ghostsUnavailable,omitempty"`
	Timers            *[]Timer          `json:"timers,omitempty"`
	TimersOmitted     bool              `json:"timersOmitted,omitempty"`
	TimerScope        string            `json:"timerScope,omitempty"`
	Migration         *Migration        `json:"migration,omitempty"`
}

type Timer struct {
	ID        string              `json:"id"`
	At        *time.Time          `json:"at,omitempty"`
	SimTimeNS *foundation.SimTime `json:"simTimeNs,string,omitempty"`
	Group     string              `json:"group,omitempty"`
}

type Migration struct {
	ID          string            `json:"id"`
	Stage       string            `json:"stage"`
	Source      foundation.NodeID `json:"source"`
	Target      foundation.NodeID `json:"target"`
	SourceCell  foundation.CellID `json:"sourceCell"`
	TargetCell  foundation.CellID `json:"targetCell"`
	SourceEpoch foundation.Epoch  `json:"sourceEpoch,string"`
	TargetEpoch foundation.Epoch  `json:"targetEpoch,string"`
}

type Query struct {
	World         foundation.WorldID
	Space         foundation.SpaceID
	Bounds        foundation.Bounds
	Cell          foundation.CellID
	AuthorityCell foundation.CellID
	Worker        foundation.NodeID
	Kind          string
	After         foundation.EntityID
	Limit         int
}

type Snapshot struct {
	InstanceID         string              `json:"instanceId"`
	WorldID            foundation.WorldID  `json:"worldId"`
	SpaceID            foundation.SpaceID  `json:"spaceId"`
	TopologyVersion    uint64              `json:"topologyVersion,string"`
	Tick               *foundation.TickID  `json:"tick,string,omitempty"`
	SimTimeNS          *foundation.SimTime `json:"simTimeNs,string,omitempty"`
	ProjectionSequence *uint64             `json:"projectionSequence,string,omitempty"`
	Entities           []Entity            `json:"entities"`
	Next               foundation.EntityID `json:"next,string,omitempty"`
	TotalEntities      *int                `json:"totalEntities,omitempty"`
	CountScope         string              `json:"countScope,omitempty"`
	SampledAt          time.Time           `json:"sampledAt"`
}

const (
	MetricGoCPUAvailable  = "runtime.go.cpu.available_seconds"
	MetricGoCPUIdle       = "runtime.go.cpu.idle_seconds"
	MetricGoCPUBusyShare  = "runtime.go.cpu.busy_share"
	MetricProcessCPUTotal = "runtime.process.cpu.total_seconds"
	MetricProcessCPUCores = "runtime.process.cpu.active_cores"

	MetricServiceSocketReceived = "runtime.service.socket.received_bytes"
	MetricServiceSocketSent     = "runtime.service.socket.sent_bytes"
	MetricSourceServiceSocket   = "net.service_listener"
)

type MetricBucket struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Count string `json:"count"`
}

type Metric struct {
	Name       string         `json:"name"`
	Scope      string         `json:"scope"`
	Unit       string         `json:"unit"`
	Type       string         `json:"type"`
	Value      string         `json:"value"`
	Source     string         `json:"source"`
	SampledAt  time.Time      `json:"sampledAt"`
	Buckets    []MetricBucket `json:"buckets,omitempty"`
	InstanceID string         `json:"instanceId,omitempty"`
}

// EventClass describes the meaning of a record independently of its producer.
type EventClass string

const (
	EventClassLifecycle   EventClass = "lifecycle"
	EventClassDiagnostic  EventClass = "diagnostic"
	EventClassObservation EventClass = "observation"
	EventClassAudit       EventClass = "audit"
	EventClassBusiness    EventClass = "business"
)

type Event struct {
	SchemaVersion    string              `json:"schemaVersion"`
	ID               string              `json:"eventId"`
	Type             string              `json:"type"`
	EventOrigin      string              `json:"eventOrigin,omitempty"`
	EventClass       EventClass          `json:"eventClass,omitempty"`
	InstanceID       string              `json:"instanceId,omitempty"`
	SourceGeneration string              `json:"sourceGeneration,omitempty"`
	StateVersion     foundation.Version  `json:"stateVersion,string,omitempty"`
	TopologyVersion  uint64              `json:"topologyVersion,string,omitempty"`
	LogicalTick      *foundation.TickID  `json:"logicalTick,string,omitempty"`
	SimTimeNS        *foundation.SimTime `json:"simTimeNs,string,omitempty"`
	CommandID        string              `json:"commandId,omitempty"`
	MigrationID      string              `json:"migrationId,omitempty"`
	TimerID          string              `json:"timerId,omitempty"`
	Operation        ReceiptOperation    `json:"operation,omitempty"`
	OperationID      string              `json:"operationId,omitempty"`
	SpanID           string              `json:"spanId,omitempty"`
	WorldID          foundation.WorldID  `json:"worldId"`
	SpaceID          foundation.SpaceID  `json:"spaceId"`
	SourceID         string              `json:"sourceId"`
	Sequence         uint64              `json:"sequence,string"`
	Timestamp        time.Time           `json:"timestamp"`
	EntityID         foundation.EntityID `json:"entityId,string,omitempty"`
	CellID           foundation.CellID   `json:"cellId,omitempty"`
	RelatedCells     []foundation.CellID `json:"relatedCells,omitempty"`
	WorkerID         foundation.NodeID   `json:"workerId,omitempty"`
	Epoch            foundation.Epoch    `json:"epoch,string,omitempty"`
	CorrelationID    string              `json:"correlationId,omitempty"`
	TraceID          string              `json:"traceId,omitempty"`
	Payload          any                 `json:"payload"`
}

type Backend interface {
	Capabilities(context.Context) (Capabilities, error)
	Snapshot(context.Context, Query) (Snapshot, error)
	Entity(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID) (Detail, error)
	Diagnostics(context.Context, foundation.WorldID, foundation.SpaceID) ([]Metric, error)
}

// ViewportInspector is an optional capability for a larger bounded snapshot.
type ViewportInspector interface {
	Viewport(context.Context, Query) (Snapshot, error)
}

const (
	PersistentBusinessEvent   = "persistent.business"
	CommandReceiptEventType   = "business.command.receipt"
	OperationReceiptEventType = "business.operation.receipt"
	OperationReceiptQuery     = "operation-receipt"
)

// ReceiptEvent identifies the retained business record without disclosing
// storage identity, command inputs, or a timestamp the store does not record.
type ReceiptEvent struct {
	ControlScope
	SchemaVersion string              `json:"schemaVersion"`
	ID            string              `json:"eventId"`
	Type          string              `json:"type"`
	EventOrigin   string              `json:"eventOrigin"`
	EventClass    EventClass          `json:"eventClass"`
	EntityID      foundation.EntityID `json:"entityId,string"`
	CommandID     string              `json:"commandId,omitempty"`
	Operation     ReceiptOperation    `json:"operation,omitempty"`
	OperationID   string              `json:"operationId,omitempty"`
}

type Receipt struct {
	Event       *ReceiptEvent      `json:"event,omitempty"`
	ID          string             `json:"id"`
	Operation   ReceiptOperation   `json:"operation,omitempty"`
	Found       bool               `json:"found"`
	Outcome     string             `json:"outcome,omitempty"`
	Owner       foundation.NodeID  `json:"owner,omitempty"`
	Epoch       foundation.Epoch   `json:"epoch,string,omitempty"`
	Revision    int64              `json:"revision,string,omitempty"`
	Version     foundation.Version `json:"version,string,omitempty"`
	ViewVersion foundation.Version `json:"viewVersion,string,omitempty"`
}

// SameOutcome compares the canonical commit. The reader's process generation
// can change across restarts or when consulting a different Worker. Older v1
// readers can provide the outcome without the optional business event ID.
func (r Receipt) SameOutcome(other Receipt) bool {
	observed, compared := r.Event, other.Event
	r.Event, other.Event = nil, nil
	return r == other && (observed == nil || compared == nil || observed.ID == compared.ID)
}

type ReceiptOperation string

const (
	ReceiptSchedule ReceiptOperation = "schedule"
	ReceiptPlan     ReceiptOperation = "plan"
)

func (operation ReceiptOperation) Valid() bool {
	return operation == "" || operation == ReceiptSchedule || operation == ReceiptPlan
}

// OperationReceiptInspector can select an independent public receipt namespace.
type OperationReceiptInspector interface {
	OperationReceipt(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID, ReceiptOperation, string) (Receipt, error)
}

// ReceiptInspector is an optional capability for exact persisted receipts.
type ReceiptInspector interface {
	Receipt(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID, string) (Receipt, error)
}
