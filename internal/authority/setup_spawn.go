package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

type setupSpawnReceipt struct {
	Through foundation.EntityID `json:"through"`
	Digest  string              `json:"digest"`
}

type setupSpawnState struct {
	Run     string `json:"run"`
	Players int    `json:"players"`
	Total   int    `json:"total"`
	Sealed  bool   `json:"sealed"`
}

func (s *Store) setupSpawnStateKey() string {
	return s.prefix + "setup-spawns/v1/state"
}

// SetupSealedRevision confirms the durable completion of the particular setup.
func (s *Store) SetupSealedRevision(ctx context.Context, run string) (int64, error) {
	key := s.setupSpawnStateKey()
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, key, s.nextIDKey()); err != nil {
		return 0, err
	}
	state, revision, err := readSetupSpawnState(ctx, reads.get, key)
	if err != nil {
		return 0, err
	}
	if !state.Sealed || state.Run != run {
		return 0, ErrOperationConflict
	}
	sequence, _, err := s.entitySequenceAt(ctx, reads.get)
	if err != nil {
		return 0, err
	}
	if sequence != uint64(state.Total) {
		return 0, ErrOperationConflict
	}
	return revision, nil
}

func (s *Store) supportsSetupSpawn() bool {
	return !s.stickyGeometry && !s.stickyResize && !s.stickyBalanceEnabled && s.stickyStandby == nil
}

// PrepareSetupSpawn durably claims a fresh namespace for one bounded setup.
// The permit remains sealed after the final batch.
func (s *Store) PrepareSetupSpawn(ctx context.Context, actor mesh.Identity, req mesh.SetupPrepareRequest) error {
	if err := req.Validate(); err != nil {
		return err
	}
	if !s.supportsSetupSpawn() {
		return ErrStickyFixedLayout
	}
	expected := setupSpawnState{Run: req.Run, Players: req.Players, Total: req.Total}
	key, seqKey := s.setupSpawnStateKey(), s.nextIDKey()
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, key, seqKey, s.topologyKey(), s.memberKey(actor.Node)); err != nil {
		return err
	}
	member, memberCheck, err := s.readCurrentMember(ctx, reads.get, actor)
	if err != nil {
		return err
	}
	top, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return err
	}
	if _, assigned := top.authorityAssignment(member.Node, member.Cell); !top.StickyOwnership || !assigned {
		return ErrStickyFixedLayout
	}
	prior, revision, err := readSetupSpawnState(ctx, reads.get, key)
	if err != nil || prior == expected {
		return err
	}
	sequence, seqRevision, err := s.entitySequenceAt(ctx, reads.get)
	if err != nil {
		return err
	}
	if revision != 0 || sequence != 0 {
		return ErrOperationConflict
	}
	data, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	ok, err := s.transact(ctx, []authoritykv.Check{
		{Key: key}, {Key: seqKey, Revision: seqRevision}, memberCheck, s.topologyCheck(top),
	}, []authoritykv.Write{{Key: key, Data: data}})
	if ok && err == nil {
		return nil
	}
	if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) {
		return err
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	prior, _, lookupErr := readSetupSpawnState(check, s.kv.Get, key)
	if lookupErr == nil && prior == expected {
		return nil
	}
	return errors.Join(ErrOperationConflict, err, lookupErr)
}

func readSetupSpawnState(ctx context.Context, get readKey, key string) (setupSpawnState, int64, error) {
	row, found, err := get(ctx, key)
	if err != nil || !found {
		return setupSpawnState{}, 0, err
	}
	var state setupSpawnState
	if row.Revision <= 0 || json.Unmarshal(row.Data, &state) != nil ||
		state.Run == "" || state.Players < 0 || state.Total <= state.Players || state.Total > 2_000_000 {
		return setupSpawnState{}, 0, ErrOperationConflict
	}
	return state, row.Revision, nil
}

// CreateSetupBatch is the trusted fixed-layout setup path. In one transaction
// each entity starts under its geometric owner with a new epoch-one fence.
// The expected sequence and receipt prevent interleaving and double creation.
func (s *Store) CreateSetupBatch(ctx context.Context, actor mesh.Identity, req mesh.SetupSpawnRequest) (mesh.SetupSpawnResult, error) {
	if err := req.Validate(); err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	if !s.supportsSetupSpawn() {
		return mesh.SetupSpawnResult{}, ErrStickyFixedLayout
	}
	if _, ok := s.kv.(authoritykv.RevisionStore); !ok {
		return mesh.SetupSpawnResult{}, ErrWorkIndexBackend
	}
	specs, err := json.Marshal(req.Specs)
	if err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	if len(specs) > mesh.MaxSetupSpawnPayload {
		return mesh.SetupSpawnResult{}, entity.ErrInvalid
	}
	hash := sha256.Sum256(specs)
	receipt := setupSpawnReceipt{
		Through: req.After + foundation.EntityID(len(req.Specs)),
		Digest:  hex.EncodeToString(hash[:]),
	}
	receiptKey := s.prefix + "setup-spawns/v1/receipts/" + idPart(req.After)
	sequenceKey := s.nextIDKey()
	stateKey := s.setupSpawnStateKey()
	if err := ctx.Err(); err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, receiptKey, sequenceKey, s.topologyKey(), stateKey); err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	state, stateRevision, err := readSetupSpawnState(ctx, reads.get, stateKey)
	if err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	if stateRevision == 0 || req.Run != state.Run || req.After < foundation.EntityID(state.Players) ||
		receipt.Through > foundation.EntityID(state.Total) {
		return mesh.SetupSpawnResult{}, ErrOperationConflict
	}
	prior, err := lookupSetupSpawn(ctx, reads.get, receiptKey, receipt)
	if err != nil || prior.Revision != 0 {
		return prior, err
	}
	if state.Sealed {
		return mesh.SetupSpawnResult{}, ErrOperationConflict
	}
	sequence, revision, err := s.entitySequenceAt(ctx, reads.get)
	if err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	if sequence != uint64(req.After) {
		return mesh.SetupSpawnResult{}, ErrOperationConflict
	}
	top, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	if !top.StickyOwnership || top.revision == 0 {
		return mesh.SetupSpawnResult{}, ErrStickyFixedLayout
	}
	checks := []authoritykv.Check{{Key: receiptKey}, {Key: sequenceKey, Revision: revision}, {Key: stateKey, Revision: stateRevision}, s.topologyCheck(top)}
	members, checks, err := s.setupSpawnMembers(ctx, &reads, actor, top, checks)
	if err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	receiptData, err := json.Marshal(receipt)
	if err != nil {
		return mesh.SetupSpawnResult{}, err
	}
	writes := []authoritykv.Write{
		{Key: sequenceKey, Data: strconv.AppendUint(nil, uint64(receipt.Through), 10)},
		{Key: receiptKey, Data: receiptData},
	}
	if receipt.Through == foundation.EntityID(state.Total) {
		state.Sealed = true
		data, err := json.Marshal(state)
		if err != nil {
			return mesh.SetupSpawnResult{}, err
		}
		writes = append(writes, authoritykv.Write{Key: stateKey, Data: data})
	}
	events := s.lifecycle.Load()
	var spawnEvents []runtimeevents.Event
	if events != nil {
		spawnEvents = make([]runtimeevents.Event, 0, len(req.Specs))
	}
	recordBytes := 0
	for i, spec := range req.Specs {
		row, err := buildSetupSpawn(req.After+foundation.EntityID(i+1), spec, top, members)
		if err != nil {
			return mesh.SetupSpawnResult{}, err
		}
		data, err := json.Marshal(row)
		if err != nil {
			return mesh.SetupSpawnResult{}, err
		}
		check := s.recordCheck(row)
		recordBytes += len(check.Key) + len(data)
		if recordBytes > mesh.MaxSetupSpawnPayload {
			return mesh.SetupSpawnResult{}, entity.ErrInvalid
		}
		checks = append(checks, check)
		writes, err = s.appendCanonicalWork(ctx, &checks, writes, workRecipients{}, row)
		if err != nil {
			return mesh.SetupSpawnResult{}, err
		}
		writes = append(writes, authoritykv.Write{Key: check.Key, Data: data})
		if events != nil {
			spawnEvents = append(spawnEvents, lifecycleRecord(runtimeevents.EntityCreated, actor.Node, row))
		}
	}
	applied, revision, err := s.transactRevision(ctx, checks, nil, writes)
	s.noteLifecycleResult(err)
	if err != nil {
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			check, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			prior, lookupErr := lookupSetupSpawn(check, s.kv.Get, receiptKey, receipt)
			cancel()
			if lookupErr == nil && prior.Revision != 0 {
				return prior, nil
			}
			return mesh.SetupSpawnResult{}, errors.Join(err, lookupErr)
		}
		return mesh.SetupSpawnResult{}, err
	}
	if applied && revision > 0 {
		for _, event := range spawnEvents {
			publishLifecycleRecord(ctx, events, event, revision)
		}
		return mesh.SetupSpawnResult{Through: receipt.Through, Revision: revision}, nil
	}
	// A competing identical retry may have committed first.
	prior, err = lookupSetupSpawn(ctx, s.kv.Get, receiptKey, receipt)
	if err == nil && prior.Revision == 0 {
		err = ErrConflict
	}
	return prior, err
}

func lookupSetupSpawn(ctx context.Context, get readKey, key string, expected setupSpawnReceipt) (mesh.SetupSpawnResult, error) {
	value, found, err := get(ctx, key)
	if err != nil || !found {
		return mesh.SetupSpawnResult{}, err
	}
	var receipt setupSpawnReceipt
	if value.Revision <= 0 || json.Unmarshal(value.Data, &receipt) != nil || receipt != expected {
		return mesh.SetupSpawnResult{}, ErrOperationConflict
	}
	return mesh.SetupSpawnResult{Through: receipt.Through, Revision: value.Revision}, nil
}

func (s *Store) setupSpawnMembers(ctx context.Context, reads *exactRead, actor mesh.Identity, top topologySnapshot,
	checks []authoritykv.Check,
) (map[foundation.NodeID]mesh.Member, []authoritykv.Check, error) {
	keys := make([]string, 0, len(top.Assignments))
	for _, assignment := range top.Assignments {
		keys = append(keys, s.memberKey(assignment.Node))
	}
	if err := reads.load(ctx, keys...); err != nil {
		return nil, nil, err
	}
	members := make(map[foundation.NodeID]mesh.Member, len(keys))
	for _, assignment := range top.Assignments {
		member, value, err := s.readMemberValue(ctx, reads.get, assignment.Node)
		if err != nil {
			return nil, nil, err
		}
		if value.Revision <= 0 || member.Cell != assignment.Cell {
			return nil, nil, ErrNoMember
		}
		members[assignment.Node] = member
		checks = append(checks, authoritykv.Check{Key: s.memberKey(assignment.Node), Revision: value.Revision})
	}
	if memberIdentity(members[actor.Node]) != actor || !validIdentity(actor) {
		return nil, nil, ErrNoMember
	}
	return members, checks, nil
}

func buildSetupSpawn(id foundation.EntityID, spec entity.Spec, top topologySnapshot, members map[foundation.NodeID]mesh.Member) (Record, error) {
	for _, assignment := range top.Assignments {
		if !assignment.Bounds.Owns(spec.Position) {
			continue
		}
		if _, err := top.checkCoupledPlacement(assignment.Node, assignment.Cell, spec.Position); err != nil {
			return Record{}, err
		}
		rec, err := entity.NewRecord(id, spec)
		if err != nil {
			return Record{}, err
		}
		fence, err := newFence()
		if err != nil {
			return Record{}, err
		}
		return Record{Authority: assign(id, 1, members[assignment.Node]), Fencing: fence, State: rec.Snapshot()}, nil
	}
	return Record{}, ErrFenced
}
