package authority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"strconv"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

func (s *Store) Create(ctx context.Context, actor mesh.Identity, spec entity.Spec) (Record, error) {
	if err := spec.Validate(); err != nil {
		return Record{}, err
	}
	record, _, err := s.create(ctx, actor, spec, nil)
	return record, err
}

func (s *Store) create(ctx context.Context, actor mesh.Identity, spec entity.Spec, operation *spawnOperation) (Record, bool, error) {
	key := s.nextIDKey()
	for {
		if err := ctx.Err(); err != nil {
			return Record{}, false, err
		}
		// A committed receipt can be replayed after the caller loses the
		// original allocation identity.
		if operation != nil {
			replay, found, err := s.replaySpawn(ctx, *operation)
			if err != nil || found {
				return replay, found, err
			}
		}
		if !validIdentity(actor) {
			return Record{}, false, ErrNoMember
		}
		reads := exactRead{kv: s.kv}
		keys := []string{s.memberKey(actor.Node), s.topologyKey(), key}
		if s.stickyBalanceEnabled {
			keys = append(keys, s.stickyBalanceKey())
		}
		if err := reads.load(ctx, keys...); err != nil {
			return Record{}, false, err
		}
		member, memberCheck, err := s.readCurrentMember(ctx, reads.get, actor)
		if err != nil {
			return Record{}, false, err
		}
		topology, err := s.readTopology(ctx, reads.get)
		if err != nil {
			return Record{}, false, err
		}
		if _, err := topology.checkCoupledPlacement(member.Node, member.Cell, spec.Position); err != nil {
			return Record{}, false, err
		}
		var balanceCheck authoritykv.Check
		if s.stickyBalanceEnabled {
			job, present, err := s.readStickyBalance(ctx, reads.get)
			if err != nil {
				return Record{}, false, err
			}
			if present && !job.Split && job.Source.Node == member.Node {
				return Record{}, false, ErrFrozen
			}
			balanceCheck = authoritykv.Check{Key: s.stickyBalanceKey(), Revision: job.Revision}
		}
		sequence, revision, err := s.entitySequenceAt(ctx, reads.get)
		if err != nil {
			return Record{}, false, err
		}
		if sequence == math.MaxUint64 {
			return Record{}, false, entity.ErrExhausted
		}
		id := foundation.EntityID(sequence + 1)
		record, err := entity.NewRecord(id, spec)
		if err != nil {
			return Record{}, false, err
		}
		fencing, err := newFence()
		if err != nil {
			return Record{}, false, err
		}
		next := Record{Authority: assign(id, 1, member), Fencing: fencing, State: record.Snapshot()}
		checks := []authoritykv.Check{memberCheck, {Key: key, Revision: revision}, s.recordCheck(next), s.topologyCheck(topology)}
		if s.stickyBalanceEnabled {
			checks = append(checks, balanceCheck)
		}
		writes := []authoritykv.Write{{Key: key, Data: strconv.AppendUint(nil, uint64(id), 10)}}
		if operation != nil {
			record, committed, err := s.writeSpawn(ctx, next, *operation, checks, writes)
			if err != nil && (committed || errors.Is(err, authoritykv.ErrResultUnknown)) {
				replay, found, lookupErr := s.replaySpawn(ctx, *operation)
				if lookupErr == nil && found {
					return replay, true, nil
				}
				return Record{}, false, errors.Join(err, lookupErr)
			}
			if err != nil || committed {
				return record, false, err
			}
			continue
		}
		r, ok, err := s.writeRecord(ctx, next, workRecipients{}, checks, writes)
		if err != nil {
			// A caller seeing an unknown result can query the candidate ID and
			// compare its fencing token before concluding that Create applied.
			return next, false, err
		}
		if ok {
			return r, false, nil
		}
	}
}

// Commit atomically persists state, timers, and the optional command receipt.
// Timers replaces the whole timer list. A deletion leaves an authority tombstone.
func (s *Store) Commit(ctx context.Context, actor mesh.Identity, expected Record, change Update) (Record, error) {
	id := expected.Authority.Entity
	for {
		if err := ctx.Err(); err != nil {
			return Record{}, err
		}
		if id == 0 {
			return Record{}, ErrNotFound
		}
		reads := exactRead{kv: s.kv}
		keys := []string{s.recordKey(id), s.topologyKey()}
		if validIdentity(actor) {
			keys = append(keys, s.memberKey(actor.Node))
		}
		if change.Key != nil {
			if key, ok := canonicalKey(*change.Key); ok {
				keys = append(keys, s.receiptKey(id, key.ID))
			}
		}
		if err := reads.load(ctx, keys...); err != nil {
			return Record{}, err
		}
		current, err := s.recordAt(ctx, reads.get, id)
		if err != nil {
			return Record{}, err
		}
		memberCheck, err := s.ownerCheck(ctx, reads.get, actor, current, expected)
		if err != nil {
			return Record{}, err
		}
		var receipt authoritykv.Write
		if change.Key != nil {
			var found bool
			receipt, found, err = s.readOperationReceipt(ctx, reads.get, id, *change.Key)
			if err != nil {
				return Record{}, err
			}
			if found {
				s.publishClientCommand(ctx, runtimeevents.CommandReplayed, actor.Node, current, change.Key.ID, "", "", 0)
				return current, nil
			}
		}
		if current.Revision != expected.Revision {
			return Record{}, ErrConflict
		}
		r, ok, err := s.commitResolved(ctx, reads.get, current, memberCheck, change, receipt, nil)
		if err != nil || ok {
			return r, err
		}
	}
}

// commitResolved validates a change derived from current and writes the
// canonical state, index changes and receipt with the same revision fences.
func (s *Store) commitResolved(ctx context.Context, get readKey, current Record, memberCheck authoritykv.Check, change Update,
	receipt authoritykv.Write, proof *motionRecordValue,
) (Record, bool, error) {
	if err := validateResolvedUpdate(current, change); err != nil {
		return Record{}, false, err
	}
	topology, err := s.readTopology(ctx, get)
	if err != nil {
		return Record{}, false, err
	}
	return s.commitResolvedWithRecordProof(ctx, current, memberCheck, change, receipt, topology, proof)
}

func validateResolvedUpdate(current Record, change Update) error {
	if current.Deleted {
		return ErrNotFound
	}
	if inProgress(current.Migration) {
		return ErrFrozen
	}
	if !stateAdvances(current.State, change.State) || !validTimers(current.Authority.Entity, change.Timers) ||
		(change.Deleted && len(change.Timers) != 0) ||
		(!change.Deleted && !preservesJoinExpiry(current.Timers, change.Timers)) {
		return ErrConflict
	}
	return nil
}

func (s *Store) commitResolvedAtTopology(ctx context.Context, current Record, memberCheck authoritykv.Check, change Update,
	receipt authoritykv.Write, topology topologySnapshot, conditions ...authoritykv.Check,
) (Record, bool, error) {
	return s.commitResolvedWithRecordProof(ctx, current, memberCheck, change, receipt, topology, nil, conditions...)
}

func (s *Store) commitResolvedWithRecordProof(ctx context.Context, current Record, memberCheck authoritykv.Check, change Update,
	receipt authoritykv.Write, topology topologySnapshot, proof *motionRecordValue, conditions ...authoritykv.Check,
) (Record, bool, error) {
	placement, err := topology.checkActivePlacement(current.Authority.Node, current.Authority.Cell, change.State.Position)
	if err != nil {
		return Record{}, false, err
	}
	checks := []authoritykv.Check{s.recordCheck(current), memberCheck, s.topologyCheck(topology)}
	checks = append(checks, conditions...)
	before := workTargets(current)
	previousTimers := current.Timers
	previousVersion, previousPosition := current.State.Version, current.State.Position
	current.State = change.State
	current.Timers = change.Timers
	current.Deleted = change.Deleted
	var writes []authoritykv.Write
	if change.Key != nil {
		checks = append(checks, authoritykv.Check{Key: receipt.Key})
		key, _ := canonicalKey(*change.Key) // Already validated in the receipt lookup.
		receipt, err := completeReceipt(receipt, key, current, change.Outcome, change.Effect)
		if err != nil {
			return Record{}, false, err
		}
		writes = append(writes, receipt)
	}
	var observeState func(int64)
	if events := s.lifecycle.Load(); events != nil && !current.Deleted && current.State.Version > previousVersion {
		observeState = func(revision int64) {
			e := lifecycleRecord(runtimeevents.EntityChanged, current.Authority.Node, current)
			e.Cell, e.AuthorityCell, e.TopologyVersion = placement.Cell, current.Authority.Cell, topology.Version
			e.PreviousVersion, e.ViewVersion = previousVersion, current.State.ViewVersion
			if change.Key != nil {
				e.OperationID = change.Key.ID
			}
			publishLifecycleRecord(ctx, events, e, revision)
			if topology.StickyOwnership && previousPosition != current.State.Position {
				prior, err := topology.checkActivePlacement(current.Authority.Node, current.Authority.Cell, previousPosition)
				if err == nil && prior.Cell != "" && placement.Cell != "" && prior.Cell != placement.Cell {
					e := spatialTransition(current.Authority.Node, current, prior.Cell, placement.Cell, topology.Version, change.Key, "")
					publishLifecycleRecord(ctx, events, e, revision)
				}
			}
		}
	}
	result, applied, err := s.persistRecord(ctx, current, before, checks, writes, true, proof, observeState)
	if err != nil {
		if !current.Deleted && errors.Is(err, authoritykv.ErrResultUnknown) && s.lifecycle.Load() != nil &&
			(observeState != nil || change.Key != nil && observesClientReceipt(change.Key.ID) || !sameTimers(previousTimers, current.Timers)) {
			s.noteLifecycleResult(err)
		}
		return result, applied, err
	}
	if applied && change.Key != nil {
		s.publishClientCommand(ctx, runtimeevents.CommandCommitted, current.Authority.Node, current, change.Key.ID, change.Outcome, "", result.Revision)
	}
	if len(previousTimers) != 0 || len(current.Timers) != 0 {
		s.observeTimerTransitions(ctx, current.Authority.Node, previousTimers, current, change.Key, change.Outcome, "", result.Revision, applied, nil)
	}
	return result, applied, nil
}

// ResolveCommand reads the published authority and the receipt for routing a
// command or replay. A later write must still check the current fences.
func (s *Store) ResolveCommand(ctx context.Context, id foundation.EntityID, key CommandKey) (Record, bool, error) {
	if id == 0 {
		return Record{}, false, ErrNotFound
	}
	key, valid := canonicalKey(key)
	if !valid {
		return Record{}, false, ErrConflict
	}
	recordKey := s.recordKey(id)
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, recordKey, s.receiptKey(id, key.ID), s.topologyKey()); err != nil {
		return Record{}, false, err
	}
	current, _, replayed, err := s.resolveCommandAt(ctx, &reads, id, key, nil)
	if err != nil {
		return current, replayed, err
	}
	if err := s.checkActiveRecord(ctx, reads.get, current); err != nil {
		return Record{}, false, err
	}
	return current, replayed, nil
}

func (s *Store) resolveCommandAt(ctx context.Context, reads *exactRead, id foundation.EntityID,
	key CommandKey, condition *entity.PublicUintCondition,
) (Record, authoritykv.Write, bool, error) {
	recordKey := s.recordKey(id)
	current, err := s.recordAt(ctx, reads.get, id)
	if err != nil {
		return Record{}, authoritykv.Write{}, false, err
	}
	if condition != nil {
		if err := s.checkCommandCondition(ctx, reads, current, *condition); err != nil {
			return Record{}, authoritykv.Write{}, false, err
		}
	}
	receipt, replayed, err := s.readOperationReceipt(ctx, reads.get, id, key)
	if _, batched := reads.values[recordKey]; replayed && !batched {
		// With sequential reads, the receipt may appear after the captured
		// authority. Resolve the entity again after observing the receipt.
		current, err = s.Get(ctx, id)
		if err == nil && condition != nil {
			err = s.checkCommandCondition(ctx, reads, current, *condition)
		}
	}
	return current, receipt, replayed, err
}

func (s *Store) checkCommandCondition(ctx context.Context, reads *exactRead, current Record, condition entity.PublicUintCondition) error {
	if err := s.checkActiveRecord(ctx, reads.get, current); err != nil {
		return err
	}
	if current.Deleted {
		return entity.ErrNotFound
	}
	return condition.Check(current.State)
}

// LookupReceipt checks a previously committed command. Using the same ID with
// another digest fails even after migration or deletion.
func (s *Store) LookupReceipt(ctx context.Context, id foundation.EntityID, key CommandKey) (bool, error) {
	_, found, err := s.receipt(ctx, id, key)
	return found, err
}

func (s *Store) receipt(ctx context.Context, id foundation.EntityID, key CommandKey) (authoritykv.Write, bool, error) {
	return s.readOperationReceipt(ctx, s.kv.Get, id, key)
}

func (s *Store) readOperationReceipt(ctx context.Context, get readKey, id foundation.EntityID, key CommandKey) (authoritykv.Write, bool, error) {
	key, ok := canonicalKey(key)
	if id == 0 || !ok {
		return authoritykv.Write{}, false, ErrConflict
	}
	name := s.receiptKey(id, key.ID)
	value, found, err := get(ctx, name)
	if err != nil {
		return authoritykv.Write{}, false, err
	}
	if found {
		entry, err := s.readReceipt(value, name, id, key.ID)
		if err != nil {
			return authoritykv.Write{}, false, err
		}
		if entry.Digest != key.Digest {
			return authoritykv.Write{}, false, ErrOperationConflict
		}
	}
	return authoritykv.Write{Key: name}, found, nil
}

func canonicalKey(key CommandKey) (CommandKey, bool) {
	if !validName(key.ID) || len(key.Digest) != hex.EncodedLen(sha256.Size) {
		return CommandKey{}, false
	}
	var digest [sha256.Size]byte
	if _, err := hex.Decode(digest[:], []byte(key.Digest)); err != nil {
		return CommandKey{}, false
	}
	key.Digest = hex.EncodeToString(digest[:])
	return key, true
}

func (s *Store) ownerCheck(ctx context.Context, get readKey, actor mesh.Identity, current, expected Record) (authoritykv.Check, error) {
	if identity(current.Authority) != actor || current.Authority != expected.Authority ||
		expected.Fencing != current.Fencing {
		return authoritykv.Check{}, ErrFenced
	}
	member, memberCheck, err := s.readCurrentMember(ctx, get, actor)
	if err != nil {
		return authoritykv.Check{}, asFenced(err)
	}
	if member.Cell != current.Authority.Cell {
		return authoritykv.Check{}, ErrFenced
	}
	return memberCheck, nil
}

func (s *Store) writerCheck(ctx context.Context, get readKey, actor mesh.Identity, current, expected Record) (authoritykv.Check, error) {
	memberCheck, err := s.ownerCheck(ctx, get, actor, current, expected)
	if err != nil {
		return authoritykv.Check{}, err
	}
	if current.Revision != expected.Revision {
		return authoritykv.Check{}, ErrConflict
	}
	return memberCheck, nil
}

func asFenced(err error) error {
	if errors.Is(err, ErrNoMember) {
		return fmt.Errorf("%w: %w", ErrFenced, err)
	}
	return err
}

func validSnapshot(id foundation.EntityID, state entity.Snapshot) bool {
	return state.ID == id && state.Version > 0 && state.ViewVersion > 0 &&
		state.ViewVersion <= state.Version && state.Spec.Validate() == nil
}

func stateAdvances(old, next entity.Snapshot) bool {
	if !validSnapshot(old.ID, next) || old.Kind != next.Kind ||
		next.Version < old.Version || next.ViewVersion < old.ViewVersion ||
		next.ViewVersion-old.ViewVersion > next.Version-old.Version {
		return false
	}
	if old.Version == next.Version {
		return old.Position == next.Position && old.Velocity == next.Velocity &&
			maps.EqualFunc(old.Components, next.Components, equalComponent)
	}
	if old.ViewVersion == next.ViewVersion {
		return old.Position == next.Position && samePublicComponents(old.Components, next.Components)
	}
	return true
}

func equalComponent(a, b entity.Component) bool {
	return a.Public == b.Public && bytes.Equal(a.Data, b.Data)
}

func samePublicComponents(a, b map[string]entity.Component) bool {
	for key, value := range a {
		if value.Public && !equalComponent(value, b[key]) {
			return false
		}
	}
	for key, value := range b {
		if value.Public && !equalComponent(value, a[key]) {
			return false
		}
	}
	return true
}

func validTimers(id foundation.EntityID, timers []Timer) bool {
	seen := make(map[[2]string]struct{}, len(timers))
	for _, timer := range timers {
		if !validName(timer.ID) || len(timer.ID) > 96 ||
			timer.At.IsZero() || timer.Command.Target != id || timer.Command.Validate() != nil ||
			(timer.Group == joinExpiryGroup && !sameTimer(timer, joinExpiryTimer(id, timer.At))) {
			return false
		}
		key := [2]string{timer.Group, timer.ID}
		if _, duplicate := seen[key]; duplicate {
			return false
		}
		seen[key] = struct{}{}
	}
	return true
}
