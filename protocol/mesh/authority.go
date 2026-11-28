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

// TimerHandoffCohortNotice identifies original timer operations staged by one
// source. Peer input is checked against durable timer and migration proofs.
type TimerHandoffCohortNotice struct {
	Source Identity             `json:"source"`
	Moves  []TimerHandoffNotice `json:"moves"`
}

type TimerHandoffNotice struct {
	MigrationNotice
	OperationID string `json:"operation_id"`
	Digest      string `json:"digest"`
}
