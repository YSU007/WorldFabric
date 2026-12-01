package authority

import (
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/protocol/mesh"
)

// relativeMotionEntry runs only for a proved pure Move. The initial step
// follows exactly the physical base. A later step extends a proved relative
// entry tied to that same base; an absolute predecessor supplies no proof.
func (w *MotionWriter) relativeMotionEntry(entry compactMotionEntry, sample *tickBase, page motionPageValue,
	step time.Duration,
) compactMotionEntry {
	bounds := w.store.motionPages.relativeBounds
	if bounds == nil || *bounds != w.worldBounds || step != mesh.RelativeMotionPageStep || w.motion != nil ||
		len(sample.record.Timers) != 0 || sample.record.Migration != nil ||
		entry.version-sample.record.State.Version != 1 || entry.viewVersion-sample.record.State.ViewVersion != 1 {
		return entry
	}
	steps := uint8(1)
	if sample.record.Revision != sample.physicalBase.Revision {
		old, found := page.page.lookup(entry.id)
		if !found || old.steps == 0 || old.steps >= maxReplayMotionSteps ||
			old.baseRevision != entry.baseRevision || old.epoch != entry.epoch || old.fence != entry.fence ||
			old.version != sample.record.State.Version || old.viewVersion != sample.record.State.ViewVersion {
			return entry
		}
		steps = old.steps + 1
	}
	entry.steps = steps
	entry.position = foundation.Vec2{}
	return entry
}

// materializeRelativeMotion is called only after the same logical merge used
// for absolute overlays. That merge rejects the wrong revision, epoch, fence
// and version deltas before interpretation of any position.
func (s *motionPageStore) materializeRelativeMotion(base, effective Record, entry compactMotionEntry) (Record, error) {
	bounds := s.relativeBounds
	if len(base.Timers) != 0 || base.Migration != nil ||
		entry.version-base.State.Version != foundation.Version(entry.steps) ||
		!bounds.Owns(base.State.Position) {
		return Record{}, ErrMotionRecord
	}
	var position foundation.Vec2
	var err error
	if s.relativeReplay != nil {
		position, err = s.relativeReplay.resolve(&base, entry)
	} else {
		position, err = replayRelativeMotion(entry.id, base.State.Position, base.State.Velocity, *bounds, entry.steps)
	}
	if err != nil {
		return Record{}, err
	}
	effective.State.Position = position
	return effective, nil
}

func replayRelativeMotion(id foundation.EntityID, position, velocity foundation.Vec2, bounds foundation.Bounds, steps uint8) (foundation.Vec2, error) {
	seconds := mesh.RelativeMotionPageStep.Seconds()
	for range steps {
		command := movement.VelocityCommand(id, position, velocity, seconds, bounds, nil)
		if command.Kind != entity.Move || command.Vector == position {
			return foundation.Vec2{}, ErrMotionRecord
		}
		position = command.Vector
	}
	return position, nil
}
