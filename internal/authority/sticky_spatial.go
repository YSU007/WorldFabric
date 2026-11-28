package authority

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

const (
	spatialMembershipStem  = "spatial/v1/"
	spatialMembershipValue = "\x01"
	canonicalRecordStem    = "records/"
)

// ErrSpatialMembership indicates that the indexed namespace has inconsistent
// membership evidence or that a canonical writer cannot maintain it.
var ErrSpatialMembership = fmt.Errorf("%w: invalid canonical spatial membership", ErrConflict)

type spatialWritePlan []string

func (s *Store) spatialMembershipPrefix(cell foundation.CellID, node foundation.NodeID) string {
	return s.prefix + spatialMembershipStem + part(string(cell)) + "/" + part(string(node)) + "/"
}

func (s *Store) spatialCell(record Record) (foundation.CellID, error) {
	if record.Deleted || record.Authority.Entity == 0 {
		return "", nil
	}
	cell, ok := s.spatialLayout.Locate(record.State.Position)
	if !ok || !validName(string(record.Authority.Node)) {
		return "", ErrSpatialMembership
	}
	return cell, nil
}

// planSpatialMembership uses the same observed record already protected by
// the canonical CAS. Neither the marker nor the index needs a separate read.
func (s *Store) planSpatialMembership(writes []authoritykv.Write, plan *spatialWritePlan, canonicalKey string, previous, next Record) ([]authoritykv.Write, error) {
	if s.spatialLayout == nil {
		return writes, nil
	}
	if next.Authority.Entity == 0 || (previous.Authority.Entity != 0 && previous.Authority.Entity != next.Authority.Entity) {
		return nil, ErrSpatialMembership
	}
	*plan = append(*plan, canonicalKey)
	if previous.Authority.Entity != 0 && previous.Deleted == next.Deleted &&
		previous.Authority.Node == next.Authority.Node && previous.State.Position == next.State.Position {
		return writes, nil
	}
	before, err := s.spatialCell(previous)
	if err != nil {
		return nil, err
	}
	after, err := s.spatialCell(next)
	if err != nil {
		return nil, err
	}
	if before != after || previous.Authority.Node != next.Authority.Node {
		id := idPart(next.Authority.Entity)
		if before != "" {
			key := s.spatialMembershipPrefix(before, previous.Authority.Node) + id
			writes = append(writes, authoritykv.Write{Key: key, Delete: true})
		}
		if after != "" {
			key := s.spatialMembershipPrefix(after, next.Authority.Node) + id
			writes = append(writes, authoritykv.Write{Key: key, Data: []byte(spatialMembershipValue)})
		}
	}
	return writes, nil
}

// The indexed placement format is immutable. Any operation that bypasses
// the canonical writer and cannot plan index writes must fail before dispatch.
func (s *Store) checkSpatialCoverage(checks []authoritykv.Check, writes []authoritykv.Write, plans []spatialWritePlan) error {
	var planned spatialWritePlan
	if len(plans) == 1 {
		planned = plans[0]
	}
	canonical, membership := 0, 0
	recordPrefix := s.prefix + canonicalRecordStem
	spatialPrefix := s.prefix + spatialMembershipStem
	topologyKey := s.topologyKey()
	for _, write := range writes {
		switch {
		case write.Key == topologyKey || write.Key == s.placementModeKey():
			return ErrStickyFixedLayout
		case strings.HasPrefix(write.Key, recordPrefix):
			if canonical >= len(planned) || write.Key != planned[canonical] {
				return ErrSpatialMembership
			}
			canonical++
		case strings.HasPrefix(write.Key, spatialPrefix):
			membership++
		}
	}
	if canonical != len(planned) || (canonical == 0 && membership != 0) {
		return ErrSpatialMembership
	}
	if canonical == 0 {
		return nil
	}
	for _, check := range checks {
		if check.Key == topologyKey && check.Revision == s.placementWriteFence.Revision {
			return nil
		}
	}
	return ErrPlacementMode
}

// SpatialMembershipSnapshot identifies one complete cell/supplier membership
// range at a single linearizable storage revision. It carries no entity
// state, supplier lease, or remote projection watermark. A caller cannot
// omit suppliers from an AOI request using this evidence alone.
type SpatialMembershipSnapshot struct {
	Revision int64
	Entities []foundation.EntityID
}

// ReadSpatialMembership reads one complete bounded range. An exceeded limit
// returns ErrReadLimit and no partial membership.
func (s *Store) ReadSpatialMembership(ctx context.Context, cell foundation.CellID, node foundation.NodeID,
	limit int,
) (SpatialMembershipSnapshot, error) {
	if s.spatialLayout == nil {
		return SpatialMembershipSnapshot{}, ErrPlacementMode
	}
	if _, found := s.spatialLayout.BoundsOf(cell); !found || !validName(string(node)) {
		return SpatialMembershipSnapshot{}, authoritykv.ErrInvalid
	}
	backend, ok := s.kv.(authoritykv.PrefixExactStore)
	if !ok {
		return SpatialMembershipSnapshot{}, authoritykv.ErrInvalid
	}
	prefix := s.spatialMembershipPrefix(cell, node)
	rows, controls, revision, err := backend.ListWithExact(ctx, prefix, limit, []string{s.placementModeKey(), s.topologyKey()})
	if err != nil {
		return SpatialMembershipSnapshot{}, err
	}
	if err := s.validateSpatialControls(controls); err != nil {
		return SpatialMembershipSnapshot{}, err
	}
	entities := make([]foundation.EntityID, 0, len(rows))
	for _, row := range rows {
		suffix, matches := strings.CutPrefix(row.Key, prefix)
		number, err := strconv.ParseUint(suffix, 16, 64)
		id := foundation.EntityID(number)
		if !matches || err != nil || id == 0 || suffix != idPart(id) || !validSpatialRow(row) {
			return SpatialMembershipSnapshot{}, ErrSpatialMembership
		}
		entities = append(entities, id)
	}
	return SpatialMembershipSnapshot{Revision: revision, Entities: entities}, nil
}

// SpatialMembershipAudit counts exactly matched live canonical records and
// spatial membership keys. Both counts were read at Revision.
type SpatialMembershipAudit struct {
	Revision int64
	Live     int
	Members  int
}

// AuditSpatialMembership verifies complete canonical and membership ranges at
// the same revision. The limit applies to each range and includes tombstones
// in the canonical range. No partial comparison is returned.
func (s *Store) AuditSpatialMembership(ctx context.Context, limit int) (SpatialMembershipAudit, error) {
	if s.spatialLayout == nil {
		return SpatialMembershipAudit{}, ErrPlacementMode
	}
	backend, ok := s.kv.(authoritykv.WindowStore)
	if !ok {
		return SpatialMembershipAudit{}, authoritykv.ErrInvalid
	}
	recordPrefix := s.prefix + canonicalRecordStem
	spatialPrefix := s.prefix + spatialMembershipStem
	result, err := backend.ReadWindows(ctx, [2]authoritykv.ReadWindow{
		{Start: recordPrefix, End: recordPrefix[:len(recordPrefix)-1] + "0", Limit: limit},
		{Start: spatialPrefix, End: spatialPrefix[:len(spatialPrefix)-1] + "0", Limit: limit},
	}, []string{s.placementModeKey(), s.topologyKey()})
	if err != nil {
		return SpatialMembershipAudit{}, err
	}
	if err := s.validateSpatialControls(result.Exact); err != nil {
		return SpatialMembershipAudit{}, err
	}
	if result.More[0] || result.More[1] {
		return SpatialMembershipAudit{}, authoritykv.ErrReadLimit
	}
	expected := make(map[string]struct{}, len(result.Rows[0]))
	for _, row := range result.Rows[0] {
		record, err := decodeRecord(row)
		if err != nil || row.Key != s.recordKey(record.Authority.Entity) {
			return SpatialMembershipAudit{}, fmt.Errorf("%w: invalid canonical row %q", ErrSpatialMembership, row.Key)
		}
		cell, err := s.spatialCell(record)
		if err != nil {
			return SpatialMembershipAudit{}, fmt.Errorf("%w: invalid placement for entity %d", err, record.Authority.Entity)
		}
		if cell != "" {
			key := s.spatialMembershipPrefix(cell, record.Authority.Node) + idPart(record.Authority.Entity)
			expected[key] = struct{}{}
		}
	}
	live := len(expected)
	for _, row := range result.Rows[1] {
		if _, found := expected[row.Key]; !found || !validSpatialRow(row) {
			return SpatialMembershipAudit{}, fmt.Errorf("%w: unexpected key %q", ErrSpatialMembership, row.Key)
		}
		delete(expected, row.Key)
	}
	if len(expected) != 0 {
		return SpatialMembershipAudit{}, fmt.Errorf("%w: %d required keys missing", ErrSpatialMembership, len(expected))
	}
	return SpatialMembershipAudit{Revision: result.Revision, Live: live, Members: len(result.Rows[1])}, nil
}

func (s *Store) validateSpatialControls(controls []authoritykv.Value) error {
	revision := s.placementWriteFence.Revision
	if len(controls) != 2 || controls[0].Key != s.placementModeKey() || controls[0].Revision != revision ||
		string(controls[0].Data) != indexedStickyPlacementMode || controls[1].Key != s.topologyKey() ||
		controls[1].Revision != revision {
		return ErrPlacementMode
	}
	return nil
}

func validSpatialRow(row authoritykv.Value) bool {
	return row.Revision > 0 && row.LeaseID == 0 && string(row.Data) == spatialMembershipValue
}
