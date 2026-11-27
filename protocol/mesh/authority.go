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

// SealedReadyNotice carries an exact encoding of each Transferring row in
// the corresponding Moves order. Revisions and row bytes are CAS inputs,
// not permission to change a row.
type SealedReadyNotice struct {
	MigrationBatchNotice
	PrepareRevision      int64    `json:"prepare_revision"`
	TopologyRevision     int64    `json:"topology_revision"`
	SourceMemberRevision int64    `json:"source_member_revision"`
	TargetMemberRevision int64    `json:"target_member_revision"`
	Rows                 [][]byte `json:"rows"`
}
