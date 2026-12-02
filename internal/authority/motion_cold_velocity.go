package authority

import (
	"context"
	"encoding/json"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// FitsWideColdVelocityCohort bounds the ordinary read and write operation
// counts for same-owner starts. The resulting physical transaction still
// validates fences, encoded bytes, and any additional optional comparisons.
func FitsWideColdVelocityCohort(inputs, pages int) bool {
	return inputs > 0 && inputs <= mesh.ExtendedWideTickVelocityLimit && pages > 0 && pages <= inputs &&
		2+2*inputs+2*pages <= authoritykv.MaxReadBatch &&
		3*inputs+pages+1 <= maxMotionOperationsPerList
}

// TryCommitColdVelocities starts distinct stationary entities without taking
// a motion step. Only a confirmed non-commit permits scalar fallback.
func (s *Store) TryCommitColdVelocities(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	topologyRevision int64, inputs []MotionVelocityInput,
) ([]Record, bool, error) {
	return s.tryCommitColdVelocities(ctx, actor, cell, topologyRevision, inputs, nil, nil, nil)
}

// TryCommitColdVelocities applies stationary input using the same roster
// witness as the guarded movement batches from this Tick.
func (p *WorkTickTopology) TryCommitColdVelocities(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	topologyRevision int64, inputs []MotionVelocityInput,
) ([]Record, bool, error) {
	roster := p.rosterAck
	if actor != p.actor {
		roster = nil
	}
	return p.store.tryCommitColdVelocities(ctx, actor, cell, topologyRevision, inputs, roster, nil, nil)
}

func (s *Store) tryCommitColdVelocities(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	topologyRevision int64, inputs []MotionVelocityInput, roster *rosterWriteCursor, sample *compactGuardSample,
	writer *MotionWriter,
) ([]Record, bool, error) {
	backend := s.motionPages
	if backend == nil || !backend.wireV2 || backend.baseGuardPrefix == "" || !validIdentity(actor) ||
		topologyRevision <= 0 || len(inputs) == 0 || len(inputs) > backend.guardedVelocityLimit() {
		return nil, false, nil
	}
	keys, pages, canonical, valid := s.coldVelocityInputs(actor, inputs)
	if !valid {
		return nil, false, nil
	}
	if writer != nil && writer.coldStops != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		snapshot, rebase := writer.coldStops.snapshot(s, writer, actor, cell, topologyRevision, inputs, pages)
		if rebase != nil {
			metrics := &roster.index.rosterAckMetrics
			metrics.coldStopEligible.Add(1)
			rows, committed, err := s.planColdVelocityTransaction(ctx, actor, cell, topologyRevision, inputs, canonical,
				snapshot, roster, rebase, writer)
			if err != nil || committed {
				if committed {
					metrics.coldStopConfirmed.Add(1)
				}
				return rows, committed, err
			}
			metrics.coldStopFallback.Add(1)
		}
	}
	addresses, _, err := backend.recordAddresses(keys)
	if err != nil {
		return nil, false, err
	}
	values, rebase, err := backend.readColdVelocitySnapshot(ctx, actor, addresses, pages, roster, sample, true)
	if errors.Is(err, authoritykv.ErrReadLimit) || errors.Is(err, authoritykv.ErrTransactionLimit) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	snapshot, err := backend.projectSnapshot(keys, addresses, pages, values)
	if errors.Is(err, errMotionPageLocationChanged) {
		// Fallback can resolve a receipt under a different owner.
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if rebase != nil {
		rebase.selectGuards(backend, actor, values, pages)
	}
	return s.planColdVelocityTransaction(ctx, actor, cell, topologyRevision, inputs, canonical, snapshot, roster, rebase, nil)
}

func (s *Store) coldVelocityInputs(actor mesh.Identity, inputs []MotionVelocityInput,
) ([]string, map[string]foundation.EntityID, []CommandKey, bool) {
	backend := s.motionPages
	memberKey, topologyKey := s.memberKey(actor.Node), s.topologyKey()
	keys := make([]string, 0, 2+2*len(inputs))
	keys = append(keys, memberKey, topologyKey)
	pages := make(map[string]foundation.EntityID, len(inputs))
	seen := make(map[foundation.EntityID]struct{}, len(inputs))
	canonical := make([]CommandKey, len(inputs))
	for i, input := range inputs {
		command := input.Command
		key, valid := canonicalKey(input.Key)
		if !valid || command.Kind != entity.SetVelocity || command.Validate() != nil || input.Condition.Validate() != nil ||
			command.Vector == (foundation.Vec2{}) {
			return nil, nil, nil, false
		}
		id := command.Target
		if _, duplicate := seen[id]; duplicate {
			return nil, nil, nil, false
		}
		seen[id], canonical[i] = struct{}{}, key
		keys = append(keys, s.recordKey(id), s.receiptKey(id, key.ID))
		pages[backend.pageKey(actor.Node, id)] = id
	}
	return keys, pages, canonical, true
}

type preparedColdVelocity struct {
	checks []authoritykv.Check
	writes []authoritykv.Write
	rows   []Record
}

func (s *Store) planColdVelocityTransaction(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	topologyRevision int64, inputs []MotionVelocityInput, canonical []CommandKey, snapshot motionPageSnapshot,
	roster *rosterWriteCursor, rebase *coldVelocityGuardRebase, stopProof *MotionWriter,
) ([]Record, bool, error) {
	plan, err := s.prepareColdVelocity(ctx, actor, cell, topologyRevision, inputs, canonical, snapshot, rebase, stopProof)
	if err != nil || len(plan.rows) == 0 {
		return nil, false, err
	}
	return s.commitColdVelocityTransaction(ctx, plan.checks, plan.writes, plan.rows, roster, rebase, stopProof != nil)
}

func (s *Store) prepareColdVelocity(ctx context.Context, actor mesh.Identity, cell foundation.CellID,
	topologyRevision int64, inputs []MotionVelocityInput, canonical []CommandKey, snapshot motionPageSnapshot,
	rebase *coldVelocityGuardRebase, stopProof *MotionWriter,
) (preparedColdVelocity, error) {
	backend := s.motionPages
	exact := make(map[string]authoritykv.Value, len(snapshot.values))
	for _, value := range snapshot.values {
		exact[value.Key] = value
	}
	get := func(_ context.Context, key string) (authoritykv.Value, bool, error) {
		value, found := exact[key]
		return value, found, nil
	}
	var memberCheck authoritykv.Check
	var topology topologySnapshot
	if stopProof != nil {
		memberCheck, topology = stopProof.memberCheck, stopProof.topology
	} else {
		member, check, err := s.readCurrentMember(ctx, get, actor)
		if err != nil || member.Cell != cell {
			return preparedColdVelocity{}, nil
		}
		memberCheck = check
		topology, err = s.readTopology(ctx, get)
		if err != nil {
			return preparedColdVelocity{}, err
		}
	}
	if topology.revision != topologyRevision {
		return preparedColdVelocity{}, nil
	}
	checks := []authoritykv.Check{memberCheck, s.topologyCheck(topology)}
	writes := make([]authoritykv.Write, 0, 3*len(inputs))
	results := make([]Record, len(inputs))
	for i, input := range inputs {
		id := input.Command.Target
		key := s.recordKey(id)
		physical, found := snapshot.records[key]
		current := physical.effective
		if !found || current.Deleted || current.Authority.Entity != id || identity(current.Authority) != actor ||
			current.Authority.Cell != cell || len(current.Timers) != 0 || current.Migration != nil ||
			current.State.Velocity != (foundation.Vec2{}) || input.Condition.Check(current.State) != nil {
			return preparedColdVelocity{}, nil
		}
		if _, err := topology.checkActivePlacement(actor.Node, cell, current.State.Position); err != nil {
			return preparedColdVelocity{}, nil
		}
		// With a Stop proof there are no receipt reads in get. In both
		// cases absence must still be proved by the receipt compare in CAS.
		receipt, replayed, err := s.readOperationReceipt(ctx, get, id, canonical[i])
		if err != nil || replayed {
			return preparedColdVelocity{}, nil
		}
		next := current
		if err := next.State.ApplyKinematics(input.Command); err != nil ||
			validateResolvedUpdate(current, Update{State: next.State}) != nil {
			return preparedColdVelocity{}, nil
		}
		receipt, err = s.completeVelocityReceipt(receipt, canonical[i], next, &input.Command)
		if err != nil {
			return preparedColdVelocity{}, err
		}
		if len(next.State.Components) == 0 {
			next.State.Components = nil
		}
		body, err := json.Marshal(next)
		if err != nil {
			return preparedColdVelocity{}, err
		}
		checks = append(checks, s.recordCheck(current), authoritykv.Check{Key: receipt.Key})
		if stopProof != nil {
			// The original stationary marker belongs to the sampled Stop.
			checks = append(checks, authoritykv.Check{Key: s.workKey(actor.Node, id), Revision: current.Revision})
		}
		writes, err = s.appendCanonicalWork(ctx, &checks, writes, workTargets(current), next)
		if err != nil {
			return preparedColdVelocity{}, err
		}
		writes = append(writes, receipt, authoritykv.Write{Key: key, Data: body})
		if rebase != nil {
			rebase.trackBase(backend, id, i, physical.base, body)
		}
		results[i] = next
	}
	checks, writes, valid, err := backend.translatePhysicalTransaction(checks, writes, snapshot.records)
	if err != nil || !valid {
		return preparedColdVelocity{}, err
	}
	return preparedColdVelocity{checks: checks, writes: writes, rows: results}, nil
}

func (s *Store) commitColdVelocityTransaction(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write,
	results []Record, roster *rosterWriteCursor, rebase *coldVelocityGuardRebase, stopProof bool,
) ([]Record, bool, error) {
	stamps, err := s.workRosterStampWrites(writes)
	if err != nil {
		return nil, false, err
	}
	bytes := len(s.placementWriteFence.Key)
	floor := s.placementWriteFence.Revision
	for _, check := range checks {
		bytes += len(check.Key)
		floor = max(floor, check.Revision)
	}
	for _, write := range writes {
		bytes += len(write.Key) + len(write.Data)
	}
	for _, stamp := range stamps {
		bytes += len(stamp.Key) + len(stamp.Data)
	}
	if len(checks)+1 > maxMotionOperationsPerList || len(writes)+len(stamps) > maxMotionOperationsPerList || bytes > maxMotionBytes {
		return nil, false, nil
	}
	handled, revision, err := s.tryColdVelocityGuardRebase(ctx, roster, rebase, checks, writes, stamps, bytes)
	guardConfirmed := handled && err == nil
	if stopProof && !handled {
		// An optional proof miss may only fall back by fetching fresh state.
		return nil, false, nil
	}
	if !handled {
		handled, revision, err = s.tryRosterWrite(ctx, roster, checks, writes, stamps, bytes-len(s.placementWriteFence.Key), true)
	}
	applied := handled && err == nil
	if !handled {
		applied, revision, err = s.transactAuthorityUsing(ctx, s.motionPages.revisions, checks, nil, writes, true)
	}
	if err != nil {
		if applied || revision != 0 || errors.Is(err, authoritykv.ErrResultUnknown) {
			return nil, false, errors.Join(authoritykv.ErrResultUnknown, err)
		}
		if errors.Is(err, authoritykv.ErrTransactionLimit) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !applied && revision == 0 {
		return nil, false, nil
	}
	if !applied || revision <= floor {
		return nil, false, authoritykv.ErrResultUnknown
	}
	if guardConfirmed {
		rebase.confirm(roster, revision, results)
	}
	for i, record := range results {
		record.Revision = revision
		results[i] = copyMotionRecord(record)
	}
	return results, true, nil
}
