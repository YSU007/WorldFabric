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

// FinalizeTimerTransferNotice names one confirmed, delegated timer preparation.
// Its fields select durable evidence and grant no write authority by themselves.
type FinalizeTimerTransferNotice struct {
	MigrationNotice
	Source          Identity `json:"source"`
	PrepareRevision int64    `json:"prepare_revision"`
	OperationID     string   `json:"operation_id"`
	Digest          string   `json:"digest"`
}
