package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	MigrationEvidenceTerminal  = "terminal_stamp"
	MigrationEvidenceCanonical = "canonical_record"
	MigrationEvidenceUsed      = "used_stamp"
)

// MigrationStatus reports the durable evidence for an exact entity and
// migration ID. Metadata is absent when an old stamp only proves prior use.
type MigrationStatus struct {
	Entity   foundation.EntityID    `json:"entity_id"`
	ID       string                 `json:"migration_id"`
	Revision int64                  `json:"revision"`
	Evidence string                 `json:"evidence"`
	Metadata *MigrationStatusDetail `json:"migration,omitempty"`
}

// MigrationStatusDetail excludes credentials and the migration payload.
type MigrationStatusDetail struct {
	Stage              Stage              `json:"stage"`
	Source             mesh.Identity      `json:"source"`
	Target             mesh.Identity      `json:"target"`
	SourceCell         foundation.CellID  `json:"source_cell"`
	TargetCell         foundation.CellID  `json:"target_cell"`
	SourceEpoch        foundation.Epoch   `json:"source_epoch"`
	TargetEpoch        foundation.Epoch   `json:"target_epoch"`
	GeometryVersion    uint64             `json:"geometry_version"`
	DestinationVersion foundation.Version `json:"destination_version"`
}

var usedMigrationStamp = []byte{1}

func migrationStatusDetail(m Migration) MigrationStatusDetail {
	return MigrationStatusDetail{
		Stage: m.Stage, Source: m.Source, Target: m.Target, SourceCell: m.SourceCell, TargetCell: m.TargetCell,
		SourceEpoch: m.SourceEpoch, TargetEpoch: m.TargetEpoch, GeometryVersion: m.GeometryVersion,
		DestinationVersion: m.Destination.Version,
	}
}

func (s *Store) addMigrationOutcome(writes []authoritykv.Write, r Record) ([]authoritykv.Write, error) {
	raw, err := json.Marshal(migrationStatusDetail(*r.Migration))
	if err != nil {
		return nil, err
	}
	key := s.migrationKey(r.Authority.Entity, r.Migration.ID)
	return append(writes, authoritykv.Write{Key: key, Data: raw}), nil
}

// InspectMigration first reads the permanent per-ID stamp. A pending or
// legacy stamp can also be resolved from the current canonical record.
func (s *Store) InspectMigration(ctx context.Context, id foundation.EntityID, migrationID string) (MigrationStatus, error) {
	if id == 0 || !validName(migrationID) {
		return MigrationStatus{}, ErrConflict
	}
	key := s.migrationKey(id, migrationID)
	stamp, found, err := s.kv.Get(ctx, key)
	if err != nil {
		return MigrationStatus{}, err
	}
	if !found {
		return MigrationStatus{}, ErrNotFound
	}
	status := MigrationStatus{Entity: id, ID: migrationID, Revision: stamp.Revision, Evidence: MigrationEvidenceUsed}
	if bytes.Equal(stamp.Data, usedMigrationStamp) {
		record, err := s.Get(ctx, id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return MigrationStatus{}, err
		}
		migration := record.Migration
		if inProgress(migration) && migration.ID == migrationID {
			return canonicalMigrationStatus(status, record), nil
		}
		// A terminal transaction may have replaced the stamp before the
		// canonical read or before another migration took its place.
		stamp, found, err = s.kv.Get(ctx, key)
		if err != nil {
			return MigrationStatus{}, err
		}
		if !found {
			return MigrationStatus{}, ErrNotFound
		}
		if bytes.Equal(stamp.Data, usedMigrationStamp) {
			// A legacy writer only records use in the stamp. The canonical
			// row can still prove a stage until another migration replaces it.
			if migration != nil && migration.ID == migrationID {
				return canonicalMigrationStatus(status, record), nil
			}
			return status, nil
		}
	}
	detail, err := decodeMigrationOutcome(stamp)
	if err != nil {
		return MigrationStatus{}, err
	}
	status.Revision, status.Evidence, status.Metadata = stamp.Revision, MigrationEvidenceTerminal, &detail
	return status, nil
}

func decodeMigrationOutcome(stamp authoritykv.Value) (MigrationStatusDetail, error) {
	var detail MigrationStatusDetail
	if err := json.Unmarshal(stamp.Data, &detail); err != nil {
		return MigrationStatusDetail{}, fmt.Errorf("decode migration outcome: %w", err)
	}
	if stamp.Revision < 1 || (detail.Stage != Committed && detail.Stage != Aborted) ||
		!validIdentity(detail.Source) || !validIdentity(detail.Target) || detail.Source.Node == detail.Target.Node ||
		!validName(string(detail.SourceCell)) || !validName(string(detail.TargetCell)) ||
		detail.SourceEpoch == 0 || detail.TargetEpoch <= detail.SourceEpoch || detail.TargetEpoch-detail.SourceEpoch != 1 ||
		detail.GeometryVersion == 0 || detail.DestinationVersion == 0 {
		return MigrationStatusDetail{}, fmt.Errorf("%w: invalid stored migration outcome", ErrConflict)
	}
	return detail, nil
}

func canonicalMigrationStatus(status MigrationStatus, record Record) MigrationStatus {
	detail := migrationStatusDetail(*record.Migration)
	status.Revision, status.Evidence, status.Metadata = record.Revision, MigrationEvidenceCanonical, &detail
	return status
}
