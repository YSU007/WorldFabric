package meshreplica

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/protocol/mesh"
)

// regionView is immutable. Successful updates can share unchanged replica data
// with previous reads without holding a cache lock.
type regionView struct {
	generation string
	sequence   uint64
	views      replicaSet
}

func applyFrame(previous *regionView, req mesh.ReplicaRequest, frame mesh.ReplicaFrame) (*regionView, error) {
	if frame.Generation == "" || frame.Sequence < frame.Base || (frame.Sequence == frame.Base && len(frame.Changes) != 0) {
		return nil, ErrInvalidFrame
	}
	sameGeneration := previous != nil && previous.generation == frame.Generation
	var views replicaSet
	if frame.Reset {
		if frame.Base != 0 || (sameGeneration && frame.Sequence < previous.sequence) {
			return nil, fmt.Errorf("%w: reset would rewind the cursor", ErrInvalidFrame)
		}
		views = make(replicaSet, len(frame.Changes))
	} else {
		if !sameGeneration || req.Generation != frame.Generation || req.After != frame.Base || previous.sequence != frame.Base {
			return nil, fmt.Errorf("%w: delta has the wrong baseline", ErrInvalidFrame)
		}
		views = previous.views
		if len(frame.Changes) != 0 {
			views = maps.Clone(views)
		}
	}

	unchangedSequence := frame.Reset && sameGeneration && frame.Sequence == previous.sequence
	seen := make(map[foundation.EntityID]struct{}, len(frame.Changes))
	for _, change := range frame.Changes {
		id := change.ID
		if _, duplicate := seen[id]; id == 0 || duplicate {
			return nil, fmt.Errorf("%w: invalid or duplicate entity %d", ErrInvalidFrame, id)
		}
		seen[id] = struct{}{}
		if change.Replica == nil {
			if _, present := views[id]; frame.Reset || !present {
				return nil, fmt.Errorf("%w: deletion has no baseline for entity %d", ErrInvalidFrame, id)
			}
			delete(views, id)
			continue
		}
		replica := *change.Replica
		if !replica.Valid() || replica.View.ID != id || !req.Matches(replica.View.Position, replica.View.Kind) {
			return nil, fmt.Errorf("%w: invalid view for entity %d", ErrInvalidFrame, id)
		}
		if sameGeneration {
			old, exists := previous.views[id]
			if exists {
				advance, err := advances(old, replica)
				if err != nil {
					return nil, fmt.Errorf("%w: entity %d: %w", ErrInvalidFrame, id, err)
				}
				if unchangedSequence && advance {
					return nil, fmt.Errorf("%w: entity %d changed without advancing sequence", ErrInvalidFrame, id)
				}
			} else if unchangedSequence {
				return nil, fmt.Errorf("%w: entity %d appeared without advancing sequence", ErrInvalidFrame, id)
			}
		}
		views[id] = replica.Clone()
	}
	if unchangedSequence && len(views) != len(previous.views) {
		return nil, fmt.Errorf("%w: reset changed membership without advancing sequence", ErrInvalidFrame)
	}
	return &regionView{generation: frame.Generation, sequence: frame.Sequence, views: views}, nil
}

func (r *regionView) copyReplicas() []ghost.Replica {
	out := make([]ghost.Replica, 0, len(r.views))
	for _, view := range r.views {
		out = append(out, view.Clone())
	}
	slices.SortFunc(out, func(a, b ghost.Replica) int { return cmp.Compare(a.View.ID, b.View.ID) })
	return out
}
