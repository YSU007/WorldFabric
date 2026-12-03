// Package v1 defines the public WorldFabric Management protocol.
package v1

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	Version    = "v1"
	Prefix     = "/management/v1"
	MaxPage    = 512
	MaxPayload = 2 << 20
)

var (
	ErrUnsupported = errors.New("unsupported capability")
	ErrBadQuery    = errors.New("invalid inspection query")
	ErrNotFound    = errors.New("inspection target not found")
	ErrBudget      = errors.New("inspection budget exceeded; narrow the viewport")
	ErrUnavailable = errors.New("management source unavailable")
)

type Capabilities struct {
	APIVersion    string             `json:"apiVersion"`
	EngineVersion string             `json:"engineVersion,omitempty"`
	InstanceID    string             `json:"instanceId"`
	WorldID       foundation.WorldID `json:"worldId"`
	WorkerID      foundation.NodeID  `json:"workerId,omitempty"`
	Mode          string             `json:"mode"`
	Profile       string             `json:"profile"`
	Permissions   []string           `json:"permissions"`
	Spaces        []Space            `json:"spaces"`
	Queries       []string           `json:"queries"`
	EventTypes    []string           `json:"eventTypes"`
	Control       []string           `json:"control"`
	Diagnostics   []string           `json:"diagnostics"`
	Limits        []string           `json:"limits"`
}

type Space struct {
	ID              foundation.SpaceID `json:"id"`
	Bounds          foundation.Bounds  `json:"bounds"`
	TopologyVersion uint64             `json:"topologyVersion,string"`
	ChunkSize       float64            `json:"chunkSize"`
	Cadence         string             `json:"cadence"`
	Cells           []Cell             `json:"cells"`
	Layers          []string           `json:"layers"`
}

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
	InstanceID      string              `json:"instanceId"`
	WorldID         foundation.WorldID  `json:"worldId"`
	SpaceID         foundation.SpaceID  `json:"spaceId"`
	TopologyVersion uint64              `json:"topologyVersion,string"`
	Tick            *foundation.TickID  `json:"tick,string,omitempty"`
	SimTimeNS       *foundation.SimTime `json:"simTimeNs,string,omitempty"`
	Entities        []Entity            `json:"entities"`
	Next            foundation.EntityID `json:"next,string,omitempty"`
	TotalEntities   *int                `json:"totalEntities,omitempty"`
	CountScope      string              `json:"countScope,omitempty"`
	SampledAt       time.Time           `json:"sampledAt"`
}

type Metric struct {
	Name      string    `json:"name"`
	Scope     string    `json:"scope"`
	Unit      string    `json:"unit"`
	Type      string    `json:"type"`
	Value     string    `json:"value"`
	Source    string    `json:"source"`
	SampledAt time.Time `json:"sampledAt"`
}

type Event struct {
	SchemaVersion string              `json:"schemaVersion"`
	ID            string              `json:"eventId"`
	Type          string              `json:"type"`
	WorldID       foundation.WorldID  `json:"worldId"`
	SpaceID       foundation.SpaceID  `json:"spaceId"`
	SourceID      string              `json:"sourceId"`
	Sequence      uint64              `json:"sequence,string"`
	Timestamp     time.Time           `json:"timestamp"`
	EntityID      foundation.EntityID `json:"entityId,string,omitempty"`
	CellID        foundation.CellID   `json:"cellId,omitempty"`
	WorkerID      foundation.NodeID   `json:"workerId,omitempty"`
	Epoch         foundation.Epoch    `json:"epoch,string,omitempty"`
	CorrelationID string              `json:"correlationId,omitempty"`
	TraceID       string              `json:"traceId,omitempty"`
	Payload       any                 `json:"payload"`
}

type Backend interface {
	Capabilities(context.Context) (Capabilities, error)
	Snapshot(context.Context, Query) (Snapshot, error)
	Entity(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID) (Detail, error)
	Diagnostics(context.Context, foundation.WorldID, foundation.SpaceID) ([]Metric, error)
}

type Receipt struct {
	ID          string             `json:"id"`
	Found       bool               `json:"found"`
	Outcome     string             `json:"outcome,omitempty"`
	Owner       foundation.NodeID  `json:"owner,omitempty"`
	Epoch       foundation.Epoch   `json:"epoch,string,omitempty"`
	Revision    int64              `json:"revision,string,omitempty"`
	Version     foundation.Version `json:"version,string,omitempty"`
	ViewVersion foundation.Version `json:"viewVersion,string,omitempty"`
}

// ReceiptInspector is an optional capability for exact persisted receipts.
type ReceiptInspector interface {
	Receipt(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID, string) (Receipt, error)
}
