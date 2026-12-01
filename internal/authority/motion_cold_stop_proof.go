package authority

import (
	"maps"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// EnableColdVelocityStopProof retains already verified Stop witnesses for a
// separate cold velocity write in the same Tick. Call before sampling.
func (w *WorkIndex) EnableColdVelocityStopProof() {
	w.coldStopProof = true
}

type coldVelocityStopSample struct {
	cluster  uint64
	revision int64
	rows     map[foundation.EntityID]Record
	pages    map[string]coldVelocityStopPage
}

type coldVelocityStopPage struct {
	page, guard authoritykv.Check
}

func (s *coldVelocityStopSample) remember(record Record, page motionPageValue) {
	if s.cluster == 0 || s.revision <= 0 || record.Revision <= 0 || record.Revision > s.revision ||
		page.check.Revision > s.revision || page.baseGuard.Revision > s.revision ||
		page.baseGuard.Revision < record.Revision || !stableWorkRow(record, record.Authority.Node) {
		return
	}
	// The caller matched the physical base and its Stop marker to the
	// identified cohort guard. A live overlay cannot use a stationary base.
	// Borrow immutable bases from the bounded sample without retaining pages.
	if s.rows == nil {
		s.rows = make(map[foundation.EntityID]Record)
		s.pages = make(map[string]coldVelocityStopPage)
	}
	s.rows[record.Authority.Entity] = record
	s.pages[page.check.Key] = coldVelocityStopPage{page.check, page.baseGuard}
}

func (s *coldVelocityStopSample) forWriter() *coldVelocityStopSample {
	next := *s
	next.pages = maps.Clone(s.pages)
	return &next
}

func (s *coldVelocityStopSample) clusterFor(pages map[string]motionGuardWritePage) uint64 {
	if s != nil {
		for key := range s.pages {
			if _, found := pages[key]; found {
				return s.cluster
			}
		}
	}
	return 0
}

// The writer lock serializes this state. Only an identified, checked hot
// acknowledgement can advance these compares. Drop an unmatched generation.
func (s *coldVelocityStopSample) advance(pages map[string]motionGuardWritePage, revision int64) {
	if s == nil {
		return
	}
	if revision <= s.revision {
		clear(s.pages)
		return
	}
	for key, last := range s.pages {
		page, found := pages[key]
		if !found {
			continue
		}
		if page.check != last.page || page.baseGuard != last.guard {
			delete(s.pages, key)
			continue
		}
		if page.moved {
			last.page.Revision = revision
		}
		if page.baseChanged {
			last.guard.Revision = revision
		}
		s.pages[key] = last
		s.revision = revision
	}
}

func (s *coldVelocityStopSample) snapshot(store *Store, writer *MotionWriter, actor mesh.Identity, cell foundation.CellID,
	topologyRevision int64, inputs []MotionVelocityInput, pages map[string]foundation.EntityID,
) (motionPageSnapshot, *coldVelocityGuardRebase) {
	var snapshot motionPageSnapshot
	roster := writer.rosterAck
	sample := &writer.compactGuardSample
	if writer.store != store || memberIdentity(writer.member) != actor || writer.member.Cell != cell ||
		writer.topologyCheck.Revision != topologyRevision || roster == nil || roster.base.clusterID != s.cluster ||
		roster.coldGuardFloor(actor, sample) == 0 {
		return snapshot, nil
	}
	for key := range pages {
		if _, found := s.pages[key]; !found {
			return snapshot, nil
		}
	}
	for _, input := range inputs {
		if _, found := s.rows[input.Command.Target]; !found {
			return snapshot, nil
		}
	}
	backend := store.motionPages
	snapshot.records = make(map[string]motionRecordValue, len(inputs))
	rebase := &coldVelocityGuardRebase{sample: sample, observed: s.revision, guards: make(map[uint64]authoritykv.Check, len(pages))}
	for _, input := range inputs {
		id := input.Command.Target
		key, row := store.recordKey(id), s.rows[id]
		page := s.pages[backend.pageKey(actor.Node, id)]
		snapshot.records[key] = motionRecordValue{
			base: authoritykv.Check{Key: backend.physicalRecordKey(key), Revision: row.Revision},
			page: motionPageValue{check: page.page, baseGuard: page.guard}, effective: row,
		}
		rebase.guards[backend.pageGroup(id)] = page.guard
	}
	return snapshot, rebase
}
