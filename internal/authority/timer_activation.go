package authority

import (
	"context"
	"strings"

	"distributed_world_engine/protocol/mesh"
)

// IsTimerTransfer identifies a migration carrying a durable timer effect.
func (m *Migration) IsTimerTransfer() bool {
	return m != nil && m.Key != nil && m.Effect != nil && m.Effect.Moves() &&
		(strings.HasPrefix(m.Key.ID, "fire:") || strings.HasPrefix(m.Key.ID, "fire-plan:"))
}

// ConfirmTimerActivation proves the current committed destination without
// advancing the authority revision. Publication consumes no write authority.
func (s *Store) ConfirmTimerActivation(ctx context.Context, target mesh.Identity, ref HandoffRef) (Record, TopologyState, error) {
	if ref.Entity == 0 || !validName(ref.ID) {
		return Record{}, TopologyState{}, ErrConflict
	}
	if !validIdentity(target) {
		return Record{}, TopologyState{}, ErrFenced
	}
	reads, err := s.readHandoffBatch(ctx, s.recordKey(ref.Entity), s.memberKey(target.Node), s.topologyKey())
	if err != nil {
		return Record{}, TopologyState{}, err
	}
	record, err := s.recordAt(ctx, reads.get, ref.Entity)
	if err != nil {
		return Record{}, TopologyState{}, err
	}
	m := record.Migration
	if record.Deleted || !m.IsTimerTransfer() || m.ID != ref.ID ||
		(m.Stage != Committed && m.Stage != Forwarding) ||
		m.Effect.Target != ref.Entity || m.Destination.ID != ref.Entity ||
		!validIdentity(m.Source) || m.Source.Node == target.Node ||
		m.SourceEpoch == 0 || m.TargetEpoch != m.SourceEpoch+1 {
		return Record{}, TopologyState{}, ErrConflict
	}
	if m.Target != target || record.Authority.Epoch != m.TargetEpoch ||
		m.TargetFencing == "" || record.Fencing != m.TargetFencing {
		return Record{}, TopologyState{}, ErrFenced
	}
	member, _, err := s.readCurrentMember(ctx, reads.get, target)
	if err != nil {
		return Record{}, TopologyState{}, asFenced(err)
	}
	if member.Cell != m.TargetCell || record.Authority != assign(ref.Entity, m.TargetEpoch, member) {
		return Record{}, TopologyState{}, ErrFenced
	}
	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return Record{}, TopologyState{}, err
	}
	if topology.revision == 0 || !topology.allowsMigration(record, *m) {
		return Record{}, TopologyState{}, ErrConflict
	}
	if topology.frozen(m.SourceCell) || topology.frozen(m.TargetCell) {
		return Record{}, TopologyState{}, ErrFrozen
	}
	return record, topology.state(), nil
}
