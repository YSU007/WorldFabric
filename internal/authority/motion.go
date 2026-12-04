package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	// etcd bounds the comparison and success lists independently. Keep space
	// below the default limit for each list, including any work-index puts.
	maxMotionOperationsPerList = 96
	maxMotionBytes             = 768 << 10
	motionFenceChecks          = 2

	// MaxMotionBatch is the absolute entity limit after member and topology checks.
	MaxMotionBatch = maxMotionOperationsPerList - motionFenceChecks
)

var (
	ErrMotionLimit  = errors.New("motion batch exceeds atomic transaction limits")
	ErrMotionRecord = errors.New("record cannot enter local motion batch")
)

type tickBase struct {
	store        *Store
	key          string
	record       Record
	physicalBase authoritykv.Check
	compactPage  motionPageValue
}

// captureMotion retains the decoded canonical record. Callers see an
// independent copy, so changes to their snapshot cannot reach the write.
func (s *Store) captureMotion(record Record, key string) Record {
	base := &tickBase{store: s, key: key, record: record}
	record = copyMotionRecord(record)
	record.tickBase = base
	return record
}

func copyMotionRecord(record Record) Record {
	record.State = copySnapshot(record.State)
	record.Timers = copyMotionTimers(record.Timers)
	if record.Migration != nil {
		migration := *record.Migration
		migration.Destination = copySnapshot(migration.Destination)
		migration.Timers = copyMotionTimers(migration.Timers)
		if migration.Key != nil {
			key := *migration.Key
			migration.Key = &key
		}
		if migration.Effect != nil {
			effect := *migration.Effect
			effect.Component.Data = bytes.Clone(effect.Component.Data)
			migration.Effect = &effect
		}
		record.Migration = &migration
	}
	return record
}

func copyMotionTimers(timers []Timer) []Timer {
	timers = slices.Clone(timers)
	for i := range timers {
		command := &timers[i].Command
		command.Component.Data = bytes.Clone(command.Component.Data)
	}
	return timers
}

// MotionWriter binds one member incarnation and topology revision for a tick.
// Each mutation transaction also compares every resulting entity revision.
type MotionWriter struct {
	guardedStops  bool
	overlayPrunes func(rows, bytes uint64)
	store         *Store
	member        mesh.Member
	memberCheck   authoritykv.Check
	topologyCheck authoritykv.Check
	topology      topologySnapshot
	worldBounds   foundation.Bounds
	bounds        foundation.Bounds
	motion        movement.Constraint
	hinted        *WorkIndex
	hintFloor     int64

	compactMu          sync.Mutex
	sampledPageBudget  bool
	compactTail        motionPageValue
	compactRead        readWorkBatch
	compactLineage     *stickyWorkLineage
	compactGuardSample compactGuardSample
	coldStops          *coldVelocityStopSample
	rosterAck          *rosterWriteCursor
}

// TopologyRevision is the topology key revision fenced by every motion write.
func (w *MotionWriter) TopologyRevision() int64 { return w.topologyCheck.Revision }

func (s *Store) PrepareMotion(ctx context.Context, actor mesh.Identity) (*MotionWriter, error) {
	_, writer, err := s.PrepareMotionWithTopology(ctx, actor)
	return writer, err
}

// PrepareMotionWithTopology reads the member and layout for a motion batch.
// The topology is returned whenever it was read, including a frozen or
// inactive layout where no writer is admitted.
func (s *Store) PrepareMotionWithTopology(ctx context.Context, actor mesh.Identity) (TopologyState, *MotionWriter, error) {
	if !validIdentity(actor) {
		return TopologyState{}, nil, asFenced(ErrNoMember)
	}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, s.memberKey(actor.Node), s.topologyKey()); err != nil {
		return TopologyState{}, nil, err
	}
	return s.prepareMotionFromRead(ctx, actor, reads.get)
}

func (s *Store) prepareMotionFromRead(ctx context.Context, actor mesh.Identity, get readKey) (TopologyState, *MotionWriter, error) {
	member, check, memberErr := s.readCurrentMember(ctx, get, actor)
	topology, topologyErr := s.readTopology(ctx, get)
	state := topology.state()
	if memberErr != nil {
		return state, nil, asFenced(memberErr)
	}
	if topologyErr != nil {
		return state, nil, topologyErr
	}
	if topology.frozen(member.Cell) {
		return state, nil, ErrFrozen
	}
	if a, assigned := topology.authorityAssignment(member.Node, member.Cell); assigned {
		bounds := a.Bounds
		if topology.StickyOwnership {
			bounds = topology.Bounds
		}
		return state, &MotionWriter{
			store: s, member: member, memberCheck: check, topologyCheck: s.topologyCheck(topology), topology: topology,
			worldBounds: topology.Bounds, bounds: bounds, motion: topology.motion,
		}, nil
	}
	return state, nil, ErrFenced
}

// BeforeMotion requires a live moving entity with all timers in the future.
func (r Record) BeforeMotion(now time.Time) bool {
	if r.Deleted || r.State.Velocity == (foundation.Vec2{}) ||
		(r.Migration != nil && phase(r.Migration.Stage) < phase(Committed)) {
		return false
	}
	return !r.HasDueTimer(now)
}

// HasDueTimer reports whether a timer can execute at the current tick cutoff.
func (r Record) HasDueTimer(now time.Time) bool {
	for _, timer := range r.Timers {
		if !timer.At.After(now) {
			return true
		}
	}
	return false
}

// ConstrainedMotionCommand integrates a fixed step. A blocked step stops
// velocity in place without changing public position.
func (r Record) ConstrainedMotionCommand(bounds foundation.Bounds, step time.Duration, constraint movement.Constraint) entity.Command {
	return movement.VelocityCommand(r.Authority.Entity, r.State.Position, r.State.Velocity, step.Seconds(), bounds, constraint)
}

// Accepts classifies a candidate optimistically. Commit repeats every check
// against the untouched storage snapshot before deriving a write.
func (w *MotionWriter) Accepts(r Record, now time.Time, step time.Duration) bool {
	if r.tickBase == nil || r.tickBase.store != w.store {
		return false
	}
	_, accepted := w.plan(r, now, step)
	return accepted
}

func (w *MotionWriter) plan(r Record, now time.Time, step time.Duration) (entity.Command, bool) {
	if step <= 0 || !r.BeforeMotion(now) || identity(r.Authority) != memberIdentity(w.member) ||
		r.Authority.Cell != w.member.Cell || !w.bounds.Owns(r.State.Position) {
		return entity.Command{}, false
	}
	command := r.ConstrainedMotionCommand(w.worldBounds, step, w.motion)
	return command, command.Kind == entity.SetVelocity || w.bounds.Owns(command.Vector)
}

// Commit uses the canonical record captured by the tick inventory. It applies
// one motion per record and preserves timers and receipts. An unknown result
// must not be retried as new motion in the same tick.
func (w *MotionWriter) Commit(ctx context.Context, records []Record, now time.Time, step time.Duration) ([]Record, error) {
	results, _, err := w.CommitWithReadback(ctx, records, now, step)
	return results, err
}

// CommitWithReadback reports whether successful results include a later read
// outside the transaction's topology fence. Such rows may reflect a newer
// topology and need validation before projection.
func (w *MotionWriter) CommitWithReadback(ctx context.Context, records []Record, now time.Time, step time.Duration) ([]Record, bool, error) {
	return w.CommitWithVelocityProofs(ctx, records, now, step, nil)
}

// CommitWithVelocityProofs reports eligible, acknowledged motion writes
// before exposing their projections. Readback and unknown results yield no proof.
func (w *MotionWriter) CommitWithVelocityProofs(ctx context.Context, records []Record, now time.Time, step time.Duration,
	remember func(foundation.EntityID, MotionVelocityProof),
) ([]Record, bool, error) {
	if len(records) == 0 || len(records) > MaxMotionBatch {
		return nil, false, ErrMotionLimit
	}
	s := w.store
	if s.motionPages != nil {
		return w.commitCompactMotion(ctx, records, now, step, remember)
	}
	checks := make([]authoritykv.Check, motionFenceChecks, len(records)+motionFenceChecks+1) // Reserve room for the namespace write fence.
	checks[0], checks[1] = w.memberCheck, w.topologyCheck
	writes := make([]authoritykv.Write, 0, len(records))
	results := make([]Record, 0, len(records))
	seen := make(map[foundation.EntityID]struct{}, len(records))
	encodedBytes := 0
	type proofCandidate struct {
		entity foundation.EntityID
		row    authoritykv.Value
	}
	var proofs []proofCandidate
	for _, expected := range records {
		result, data, err := w.prepare(expected, now, step)
		if err != nil {
			return nil, false, err
		}
		id := result.Authority.Entity
		if _, exists := seen[id]; exists {
			return nil, false, ErrMotionRecord
		}
		seen[id] = struct{}{}
		check := s.recordCheck(result)
		encodedBytes += len(data) + 2*len(check.Key)
		checks = append(checks, check)
		writes = append(writes, authoritykv.Write{Key: check.Key, Data: data})
		if remember != nil && len(result.Timers) == 0 && result.State.Velocity != (foundation.Vec2{}) {
			proofs = append(proofs, proofCandidate{entity: id, row: authoritykv.Value{Key: check.Key, Data: data}})
		}
		if refreshWorkRow(result) {
			key := s.workKey(result.Authority.Node, id)
			encodedBytes += len(key) + len(workIndexV1)
			writes = append(writes, authoritykv.Write{Key: key, Data: workIndexV1})
		}
		if len(checks) > maxMotionOperationsPerList || len(writes) > maxMotionOperationsPerList || encodedBytes > maxMotionBytes {
			return nil, false, ErrMotionLimit
		}
		results = append(results, result)
	}
	var previousHint *motionHintBatch
	if w.hinted != nil {
		previousHint = w.hinted.motionHints.Load()
	}
	ok, revision, err := s.transactRevision(ctx, checks, nil, writes)
	if err != nil {
		if w.hinted != nil {
			if ok || revision != 0 {
				err = errors.Join(authoritykv.ErrResultUnknown, err)
			}
			if errors.Is(err, authoritykv.ErrResultUnknown) {
				w.forgetMotionHint(previousHint)
			}
		}
		s.noteLifecycleResult(err)
		if len(records) > 1 && errors.Is(err, authoritykv.ErrTransactionLimit) && !errors.Is(err, authoritykv.ErrResultUnknown) {
			return nil, false, errors.Join(ErrMotionLimit, err)
		}
		return nil, false, err
	}
	if !ok {
		if w.hinted != nil && revision != 0 {
			w.forgetMotionHint(previousHint)
			s.noteLifecycleResult(authoritykv.ErrResultUnknown)
			return nil, false, authoritykv.ErrResultUnknown
		}
		return nil, false, w.failedCompare(ctx)
	}
	if w.hinted != nil && (revision < 0 || revision == math.MaxInt64) {
		w.forgetMotionHint(previousHint)
		s.noteLifecycleResult(authoritykv.ErrResultUnknown)
		return nil, false, authoritykv.ErrResultUnknown
	}
	if revision > 0 {
		if w.hinted != nil || len(proofs) != 0 {
			floor := w.hintFloor
			for _, check := range checks {
				floor = max(floor, check.Revision)
			}
			if w.hinted != nil {
				if revision <= floor {
					w.forgetMotionHint(previousHint)
					s.noteLifecycleResult(authoritykv.ErrResultUnknown)
					return nil, false, authoritykv.ErrResultUnknown
				}
				w.rememberMotionHint(revision, writes, len(records))
			}
			if revision > floor && revision != math.MaxInt64 {
				for _, proof := range proofs {
					proof.row.Revision = revision
					remember(proof.entity, MotionVelocityProof{writer: w, row: proof.row})
				}
			}
		}
		w.observeCommittedMotion(ctx, records, results, revision, nil)
		for i := range results {
			results[i] = copyMotionRecord(results[i])
			results[i].Revision = revision
		}
		return results, false, nil
	}
	// A backend with no revision acknowledgement needs a linearizable read
	// before any new projection can be published. Never synthesize a revision.
	if w.hinted != nil {
		w.forgetMotionHint(previousHint)
	}
	for i, result := range results {
		latest, err := s.Get(ctx, result.Authority.Entity)
		if err != nil {
			return nil, false, err
		}
		results[i] = latest
	}
	return results, true, nil
}

func (w *MotionWriter) prepare(expected Record, now time.Time, step time.Duration) (Record, []byte, error) {
	record, _, err := w.prepareMotionRecord(expected, now, step)
	if err != nil {
		return Record{}, nil, err
	}
	encoded, err := json.Marshal(record)
	return record, encoded, err
}

func (w *MotionWriter) prepareMotionRecord(expected Record, now time.Time, step time.Duration) (Record, entity.CommandKind, error) {
	if expected.tickBase == nil || expected.tickBase.store != w.store {
		return Record{}, 0, ErrMotionRecord
	}
	base := expected.tickBase
	r := base.record
	if r.Revision != expected.Revision || r.Authority != expected.Authority || r.Fencing != expected.Fencing ||
		base.key != w.store.recordKey(r.Authority.Entity) {
		return Record{}, 0, ErrMotionRecord
	}
	command, accepted := w.plan(r, now, step)
	if !accepted {
		return Record{}, 0, ErrMotionRecord
	}
	if err := r.State.ApplyKinematics(command); err != nil {
		return Record{}, 0, err
	}
	if len(r.State.Components) == 0 {
		r.State.Components = nil
	}
	return r, command.Kind, nil
}

func (w *MotionWriter) failedCompare(ctx context.Context) error {
	for _, fence := range [...]authoritykv.Check{w.memberCheck, w.topologyCheck} {
		live, err := w.store.checkAt(ctx, fence.Key)
		if err != nil {
			return err
		}
		if live.Revision != fence.Revision {
			return ErrFenced
		}
	}
	return ErrConflict
}
