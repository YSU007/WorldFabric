package authority

import (
	"context"
	"errors"
	"math"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var errTickSampleMissing = errors.New("filtered tick sample key is missing")

// TickHandoffBatch identifies a cohort sampled by a fixed-step worker. The
// target and geometry are hints and must match the committed topology.
type TickHandoffBatch struct {
	TargetNode      foundation.NodeID
	TargetCell      foundation.CellID
	GeometryVersion uint64
	Cutoff          time.Time
	Step            time.Duration
	Moves           []HandoffRef
}

// TickHandoffPreparation identifies the requested moves selected for a CAS,
// or moves requiring reconciliation because an attempt may have applied.
// Included contains indices into the input Moves in the same order.
type TickHandoffPreparation struct {
	Target   mesh.Member
	Included []int
}

// BeginTickHandoffBatch calculates and freezes a pure motion batch from one
// linearizable read and one transaction. The persisted snapshot is ready for
// transfer, but the source owns the record until the target acknowledges it
// durably and the authority CAS commits. A known failure returns no selected
// moves. A potentially applied batch returns the original request indices.
func (s *Store) BeginTickHandoffBatch(ctx context.Context, actor mesh.Identity, request TickHandoffBatch) (TickHandoffPreparation, error) {
	result, err := s.beginTickHandoffBatch(ctx, actor, request, nil, nil)
	if err == errHandoffBatchCompareFailed {
		err = ErrConflict
	}
	return result, err
}

// BeginTickHandoffBatchFromSample uses canonical tick records in the same
// order as request.Moves. Their exact stored revisions participate in the
// same transaction as the members, topology and migration stamps. Missing
// provenance, a missing filtered key or a confirmed compare failure uses the
// full-read path with the original move IDs and cutoff.
func (s *Store) BeginTickHandoffBatchFromSample(ctx context.Context, actor mesh.Identity, request TickHandoffBatch,
	samples []Record,
) (TickHandoffPreparation, error) {
	backend, ok := s.kv.(authoritykv.FilteredStore)
	if !ok {
		return s.BeginTickHandoffBatch(ctx, actor, request)
	}
	captured := s.tickHandoffRecords(request.Moves, samples)
	if captured == nil {
		return s.BeginTickHandoffBatch(ctx, actor, request)
	}
	result, err := s.beginTickHandoffBatch(ctx, actor, request, captured, backend)
	if err == errHandoffBatchCompareFailed || err == errTickSampleMissing {
		return s.BeginTickHandoffBatch(ctx, actor, request)
	}
	return result, err
}

func (s *Store) tickHandoffRecords(moves []HandoffRef, samples []Record) []Record {
	if len(moves) == 0 || len(moves) > MaxHandoffBatch || len(samples) != len(moves) {
		return nil
	}
	captured := make([]Record, len(moves))
	for i, sample := range samples {
		row, valid := s.motionBase(sample)
		if !valid || row.Authority.Entity != moves[i].Entity || row.Revision == math.MaxInt64 {
			return nil
		}
		captured[i] = row
	}
	return captured
}

func (s *Store) beginTickHandoffBatch(ctx context.Context, actor mesh.Identity, request TickHandoffBatch,
	captured []Record, backend authoritykv.FilteredStore,
) (TickHandoffPreparation, error) {
	var result TickHandoffPreparation
	count := len(request.Moves)
	if count == 0 || count > MaxHandoffBatch {
		return result, ErrHandoffBatchLimit
	}
	if !validIdentity(actor) {
		return result, ErrFenced
	}
	if !validName(string(request.TargetNode)) || request.TargetNode == actor.Node ||
		!validName(string(request.TargetCell)) || request.GeometryVersion == 0 ||
		request.Cutoff.IsZero() || request.Step <= 0 {
		return result, ErrConflict
	}
	keys := make([]string, 0, 3+2*count)
	keys = append(keys, s.topologyKey(), s.memberKey(actor.Node), s.memberKey(request.TargetNode))
	seen := make(map[foundation.EntityID]struct{}, count)
	for _, move := range request.Moves {
		if move.Entity == 0 || !validName(move.ID) {
			return result, ErrConflict
		}
		if _, duplicate := seen[move.Entity]; duplicate {
			return result, ErrConflict
		}
		seen[move.Entity] = struct{}{}
		keys = append(keys, s.recordKey(move.Entity), s.migrationKey(move.Entity, move.ID))
	}
	reads, err := s.readTickHandoff(ctx, keys, captured, backend)
	if err != nil {
		return result, err
	}

	// A request contains a step, so replaying it from a newer position may
	// advance twice. Resolve any previously used ID before replanning.
	for _, move := range request.Moves {
		_, found, err := reads.get(ctx, s.migrationKey(move.Entity, move.ID))
		if err != nil {
			return result, err
		}
		if found {
			return tickHandoffReplay(count)
		}
	}
	useSample := captured != nil
	if !useSample {
		captured = make([]Record, count)
	}
	for i, move := range request.Moves {
		key := s.recordKey(move.Entity)
		if !useSample || reads.values[key].Revision != 0 {
			current, err := s.recordAt(ctx, reads.get, move.Entity)
			if err != nil {
				return result, err
			}
			captured[i] = current
		}
		if m := captured[i].Migration; m != nil && m.ID == move.ID {
			return tickHandoffReplay(count)
		}
	}

	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return result, err
	}
	if topology.revision == 0 || topology.EffectiveGeometryVersion() != request.GeometryVersion {
		return result, ErrConflict
	}
	if topology.admission != nil {
		return result, ErrFrozen
	}
	source, sourceCheck, err := s.readCurrentMember(ctx, reads.get, actor)
	if err != nil {
		return result, asFenced(err)
	}
	target, targetValue, err := s.readMemberValue(ctx, reads.get, request.TargetNode)
	if err != nil {
		return result, asFenced(err)
	}
	if targetValue.Revision == 0 {
		return result, asFenced(ErrNoMember)
	}
	if target.Cell != request.TargetCell {
		return result, ErrConflict
	}
	targetCheck := authoritykv.Check{Key: s.memberKey(target.Node), Revision: targetValue.Revision}
	plan := s.newBeginBatchPlan(count, sourceCheck, targetCheck, topology)
	result.Target = target
	result.Included = make([]int, 0, count)
	records := make([]Record, 0, count)
	changed := make([]int, 0, count)
	startedAt := time.Now().UTC()
	for i, current := range captured {
		if current.Authority != assign(current.Authority.Entity, current.Authority.Epoch, source) ||
			!current.BeforeMotion(request.Cutoff) {
			continue
		}
		command := current.MotionCommand(topology.Bounds, request.Step)
		if command.Kind != entity.Move || command.Vector == current.State.Position ||
			!topology.allows(source.Node, source.Cell, current.State.Position) ||
			!topology.allows(target.Node, target.Cell, command.Vector) {
			continue
		}
		destination := current.State
		if err := destination.ApplyKinematics(command); err != nil {
			return TickHandoffPreparation{}, err
		}
		move := Migration{
			ID: request.Moves[i].ID, Target: memberIdentity(target), TargetCell: target.Cell,
			GeometryVersion: topology.EffectiveGeometryVersion(), Destination: destination,
		}
		// The same CAS freezes source writes and publishes the sealed
		// snapshot. A target may record Ready only in a later fenced CAS.
		prepared, err := s.appendBatchPreparation(ctx, reads.get, &plan, current, actor, move, Transferring, startedAt)
		if err != nil {
			return TickHandoffPreparation{}, err
		}
		result.Included = append(result.Included, i)
		changed = append(changed, len(records))
		records = append(records, prepared)
	}
	if len(result.Included) == 0 {
		return TickHandoffPreparation{}, ErrHandoffBatchLimit
	}
	if _, err := s.tryWriteHandoffBatch(ctx, plan.checks, plan.writes, records, changed); err != nil {
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			return result, err
		}
		return TickHandoffPreparation{}, err
	}
	return result, nil
}

// In the filtered path a missing canonical value means the key was present
// with a revision no newer than the private sample. The CAS still checks its
// exact revision. Controls and migration stamps always carry full values.
func (s *Store) readTickHandoff(ctx context.Context, keys []string, captured []Record,
	backend authoritykv.FilteredStore,
) (*exactRead, error) {
	if captured == nil {
		return s.readHandoffBatch(ctx, keys...)
	}
	if _, ok := s.kv.(authoritykv.RevisionStore); !ok {
		return nil, ErrHandoffBatchLimit
	}
	filters := make(map[string]int64, len(captured))
	var floor int64
	for _, row := range captured {
		filters[s.recordKey(row.Authority.Entity)] = row.Revision
		floor = max(floor, row.Revision)
	}
	values, revision, err := backend.GetManyFiltered(ctx, keys, filters)
	if errors.Is(err, authoritykv.ErrReadMissing) {
		return nil, errTickSampleMissing
	}
	if errors.Is(err, authoritykv.ErrReadLimit) {
		return nil, ErrHandoffBatchLimit
	}
	if err != nil {
		return nil, err
	}
	if revision < floor {
		return nil, authoritykv.ErrUnavailable
	}
	reads := &exactRead{kv: s.kv, values: make(map[string]authoritykv.Value, len(keys))}
	for _, key := range keys {
		reads.values[key] = authoritykv.Value{}
	}
	for _, value := range values {
		previous, requested := reads.values[value.Key]
		if !requested || previous.Revision != 0 || value.Revision <= filters[value.Key] || value.Revision > revision {
			return nil, authoritykv.ErrUnavailable
		}
		reads.values[value.Key] = value
	}
	return reads, nil
}

func tickHandoffReplay(count int) (TickHandoffPreparation, error) {
	// Leave every original move on the reconciliation path. Some indices
	// can describe unselected rows from the lost response's input.
	result := TickHandoffPreparation{Included: make([]int, count)}
	for i := range result.Included {
		result.Included[i] = i
	}
	return result, authoritykv.ErrResultUnknown
}
