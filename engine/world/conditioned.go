package world

import (
	"context"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

// ObserveCommandSource reads the public source and its in-process authority
// under the same lock that guards all Space mutations.
func (s *Space) ObserveCommandSource(ctx context.Context, id foundation.EntityID) (entity.View, entity.ReadAnchor, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return entity.View{}, entity.ReadAnchor{}, err
	}
	source := s.entities[id]
	if source == nil {
		return entity.View{}, entity.ReadAnchor{}, entity.ErrNotFound
	}
	anchor := entity.ReadAnchor{Source: id, Scope: s.conditionScope, Revision: uint64(source.record.Version()),
		Epoch: source.epoch, TopologyRevision: s.topology.version}
	return source.record.View(), anchor, nil
}

// ApplyConditioned checks the source and applies the target command in one
// Space write boundary. Profile runtimes add command deduplication.
func (s *Space) ApplyConditioned(ctx context.Context, condition entity.ConditionedCommand) error {
	if err := condition.Validate(); err != nil {
		return err
	}
	anchor := condition.Source
	if anchor.Scope != s.conditionScope || anchor.Node != "" {
		return entity.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	source := s.entities[anchor.Source]
	if source == nil || uint64(source.record.Version()) != anchor.Revision || source.epoch != anchor.Epoch ||
		s.topology.version != anchor.TopologyRevision {
		return entity.ErrVersionConflict
	}
	return s.applyLocked(condition.Command)
}
