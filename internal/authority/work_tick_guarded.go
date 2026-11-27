package authority

import (
	"context"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type fusedGuardedMotion struct {
	revision int64
	reads    exactRead
	rows     map[foundation.EntityID]*tickBase
	commands map[foundation.EntityID]GuardedMotionCommand
}

func (s *Store) selectFusedGuards(commands []GuardedMotionCommand, hot []foundation.EntityID) []GuardedMotionCommand {
	limit := min(len(commands), maxFusedWorkHot-len(hot))
	if limit <= 0 {
		return nil
	}
	if _, ok := s.kv.(authoritykv.RevisionStore); !ok {
		return nil
	}
	guards := make([]GuardedMotionCommand, 0, limit)
	for _, guard := range commands {
		id := guard.Command.Target
		key, err := validateVelocityCommand(guard.Key, guard.Command)
		// SetVelocity needs no component payload. Leave commands carrying
		// unrelated mutable bytes to the scalar path.
		if err != nil || guard.Condition.Validate() != nil || len(guard.Command.Component.Data) != 0 ||
			guard.Command.Vector == (foundation.Vec2{}) ||
			!slices.Contains(hot, id) || slices.ContainsFunc(guards, func(current GuardedMotionCommand) bool {
			return current.Command.Target == id
		}) {
			continue
		}
		guard.Key = key
		guards = append(guards, guard)
		if len(guards) == limit {
			break
		}
	}
	return guards
}

func (f fusedWorkSnapshot) guardedProof(sample WorkSnapshot) *fusedGuardedMotion {
	if len(f.guards) == 0 {
		return nil
	}
	proof := &fusedGuardedMotion{
		revision: f.revision, reads: exactRead{values: f.exact},
		rows:     make(map[foundation.EntityID]*tickBase, min(len(sample.Records), maxFusedWorkHot)),
		commands: make(map[foundation.EntityID]GuardedMotionCommand, len(f.guards)),
	}
	for _, row := range sample.Records {
		if row.tickBase != nil && f.exact[row.tickBase.key].Revision == row.Revision {
			proof.rows[row.Authority.Entity] = row.tickBase
		}
	}
	for _, guard := range f.guards {
		id := guard.Command.Target
		if _, found := proof.rows[id]; found {
			proof.commands[id] = guard
		}
	}
	if len(proof.commands) == 0 {
		return nil
	}
	return proof
}

// HasFusedGuardedProof reports that today's complete fused sample contains
// the indexed motion row and the exact receipt key for this unchanged command.
// The receipt may exist. CommitGuardedFromFused evaluates the receipt,
// motion eligibility, and the transaction fences with the same condition.
func (w *MotionWriter) HasFusedGuardedProof(guard GuardedMotionCommand) bool {
	if w == nil || w.guarded == nil {
		return false
	}
	key, valid := canonicalKey(guard.Key)
	proven, found := w.guarded.commands[guard.Command.Target]
	if !valid || !found || key != proven.Key || guard.Condition != proven.Condition ||
		!equalCommand(guard.Command, proven.Command) {
		return false
	}
	row := w.guarded.rows[guard.Command.Target].record
	return identity(row.Authority) == memberIdentity(w.member) && row.Authority.Cell == w.member.Cell &&
		w.bounds.Owns(row.State.Position) && !inProgress(row.Migration) && guard.Condition.Check(row.State) == nil
}

// CommitGuardedFromFused uses only the accepted fused snapshot for planning.
// ErrGuardedMotionProof guarantees no write attempt. A result unknown at CAS
// still requires reconciliation through the original receipts.
func (w *MotionWriter) CommitGuardedFromFused(ctx context.Context, records []Record, commands []GuardedMotionCommand,
	now time.Time, step time.Duration,
) ([]Record, error) {
	if w == nil || w.guarded == nil {
		return nil, ErrGuardedMotionProof
	}
	batch, err := w.prepareGuardedMotion(records, commands, now, step)
	if err != nil {
		return nil, err
	}
	for _, command := range batch.guards {
		if !w.HasFusedGuardedProof(command) {
			return nil, ErrGuardedMotionProof
		}
	}
	for _, row := range records {
		if w.guarded.rows[row.Authority.Entity] != row.tickBase {
			return nil, ErrGuardedMotionProof
		}
	}
	backend, ok := w.store.kv.(authoritykv.RevisionStore)
	if !ok {
		return nil, ErrGuardedMotionProof
	}
	return w.commitGuardedMotion(ctx, backend, batch, &w.guarded.reads, w.guarded.revision)
}
