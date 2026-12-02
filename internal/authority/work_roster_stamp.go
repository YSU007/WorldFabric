package authority

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

const workRosterStampStem = "work-roster-stamps/v1/"

var workRosterStampV1 = []byte{1}

func (s *Store) workRosterStampKey(node foundation.NodeID) string {
	return s.prefix + workRosterStampStem + part(string(node))
}

// workRosterStampWrites plans one permanent stamp put per changed worker. The
// put's modification revision is the proof, so the body need not contain a counter.
func (s *Store) workRosterStampWrites(writes []authoritykv.Write) ([]authoritykv.Write, error) {
	if !s.stickyMotionRosterStamp {
		return nil, nil
	}
	stampPrefix := s.prefix + workRosterStampStem
	markerPrefix := s.prefix + workMarkerStem
	var seen map[string]struct{}
	var stamps []authoritykv.Write
	for _, write := range writes {
		if strings.HasPrefix(write.Key, stampPrefix) {
			return nil, ErrWorkIndexSchema // Reserved for this write boundary.
		}
		suffix, marker := strings.CutPrefix(write.Key, markerPrefix)
		if !marker {
			continue
		}
		node, id, valid := strings.Cut(suffix, "/")
		if !valid || node == "" || id == "" || strings.Contains(id, "/") || write.LeaseID != 0 ||
			(!write.Delete && !bytes.Equal(write.Data, workIndexV1)) {
			return nil, ErrWorkIndexSchema
		}
		if _, found := seen[node]; found {
			continue
		}
		if seen == nil {
			seen = make(map[string]struct{})
		}
		seen[node] = struct{}{}
		stamps = append(stamps, authoritykv.Write{Key: stampPrefix + node, Data: workRosterStampV1})
	}
	return stamps, nil
}

// A complete same-cluster baseline at R remains current if the stamp's last
// write at a later linearizable read was at or before R. Stamp puts cover
// marker refreshes and deletions as well as additions.
func (w *WorkIndex) readWorkRosterStamp(ctx context.Context, read authoritykv.IdentifiedStore,
	base *eventWorkMarkers, guards []string, stats *WorkTickSampleStats,
) (eventMarkerRead, error) {
	s := w.store
	if !s.stickyMotionRosterStamp || base == nil || base.rows == nil || base.clusterID == 0 {
		return eventMarkerRead{}, nil
	}
	stampKey := s.workRosterStampKey(base.node)
	keys := []string{s.memberKey(base.node), s.topologyKey(), s.placementModeKey(), stampKey}
	if len(guards) <= authoritykv.MaxReadBatch-len(keys) {
		keys = append(keys, guards...)
	} else {
		guards = nil
	}
	stats.MarkerRosterStampAttempts++
	started := time.Now()
	exact, err := w.readStickyExactSnapshot(ctx, read, keys, base.revision)
	stats.MarkerRead += time.Since(started)
	result := eventMarkerRead{minimum: base.revision}
	if errors.Is(err, authoritykv.ErrReadLimit) || errors.Is(err, authoritykv.ErrTransactionLimit) {
		stats.MarkerRosterStampMisses++
		return result, nil
	}
	if err != nil {
		return result, err
	}
	if exact.ClusterID != base.clusterID {
		return result, w.stickyLineage.reject()
	}
	result.minimum = exact.Revision
	var marker, stamp authoritykv.Value
	var controls, guardValues []authoritykv.Value
	var memberRevision, topologyRevision int64
	for _, value := range exact.Values {
		switch value.Key {
		case keys[0]:
			memberRevision = value.Revision
			controls = append(controls, value)
		case keys[1]:
			topologyRevision = value.Revision
			controls = append(controls, value)
		case keys[2]:
			marker = value
		case keys[3]:
			stamp = value
		default:
			guardValues = append(guardValues, value)
		}
	}
	if marker.Revision <= 0 || marker.Revision != s.placementWriteFence.Revision || marker.LeaseID != 0 {
		return result, ErrPlacementMode
	}
	result.snapshot = authoritykv.PrefixChangesSnapshot{Revision: exact.Revision, ClusterID: exact.ClusterID, Exact: controls}
	result.guardValues = guardValues
	if stamp.Revision == 0 {
		// A worker that never owned work may not have a stamp yet. Missing
		// data supplies no proof even if its old baseline was empty.
		stats.MarkerRosterStampMisses++
		return result, nil
	}
	if stamp.Revision <= marker.Revision || stamp.LeaseID != 0 || !bytes.Equal(stamp.Data, workRosterStampV1) {
		return result, ErrWorkIndexSchema
	}
	if w.ackRosterStamp {
		result.rosterStamp = rosterStampRead{cluster: exact.ClusterID, observed: exact.Revision, stamp: stamp.Revision}
	}
	if stamp.Revision > base.revision {
		stats.MarkerRosterStampMisses++
		return result, nil
	}
	if len(guards) != 0 {
		stats.CompactGuardReuseAttempts++
	}
	stats.MarkerRosterStampProofs++
	result.proved, result.rows = true, base.rows
	result.rosterStamped = true
	result.scratchFence = stampedColdScratchFence{cluster: exact.ClusterID, member: memberRevision, topology: topologyRevision}
	if ack := base.coldAck; ack != nil && ack.stamp == stamp.Revision &&
		ack.member == memberRevision && ack.topology == topologyRevision {
		result.coldAck = ack
	}
	return result, nil
}
