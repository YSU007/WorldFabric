package mesh

import (
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

type CommandRequest struct {
	ID      string         `json:"id"`
	Command entity.Command `json:"command"`
}

type TimerRequest struct {
	ID      string         `json:"id"`
	At      time.Time      `json:"at"`
	Command entity.Command `json:"command"`
}

type RoutedCommandV2 struct {
	Authority Authority      `json:"authority"`
	Fencing   string         `json:"fencing"`
	Request   CommandRequest `json:"request"`
}

type RoutedTimer struct {
	Authority Authority    `json:"authority"`
	Fencing   string       `json:"fencing"`
	Request   TimerRequest `json:"request"`
}

type MigrationNotice struct {
	Entity      foundation.EntityID `json:"entity"`
	MigrationID string              `json:"migration_id"`
}

// MigrationBatchNotice names pure tick handoffs from one source to the
// receiving target. The durable records, not the notice, authorize changes.
type MigrationBatchNotice struct {
	Source Identity          `json:"source"`
	Moves  []MigrationNotice `json:"moves"`
}

// FinalizeMotionBatchNotice identifies one confirmed fixed-Tick preparation.
// Membership, transfer permission and snapshots are verified in durable storage.
type FinalizeMotionBatchNotice struct {
	MigrationBatchNotice
	PrepareRevision int64 `json:"prepare_revision"`
}

// DirectMotionMove identifies a source snapshot. No component state or timer
// payload crosses the peer boundary.
type DirectMotionMove struct {
	MigrationNotice
	Revision int64              `json:"revision"`
	Epoch    foundation.Epoch   `json:"epoch"`
	Version  foundation.Version `json:"version"`
	Fence    string             `json:"fence"`
}

// DirectMotionBatchNotice authorizes one pure fixed step from exact source
// snapshots. All members and snapshots must still match in durable storage.
type DirectMotionBatchNotice struct {
	Source           Identity           `json:"source"`
	Target           Identity           `json:"target"`
	TopologyRevision int64              `json:"topology_revision"`
	GeometryVersion  uint64             `json:"geometry_version"`
	Cutoff           time.Time          `json:"cutoff"`
	Step             time.Duration      `json:"step"`
	Moves            []DirectMotionMove `json:"moves"`
}
