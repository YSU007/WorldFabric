package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// ErrConditionedReadUnsupported means the store cannot provide the source,
// current member and topology together in a bounded linearizable read.
var ErrConditionedReadUnsupported = errors.New("conditioned source requires a coherent authority read")

// ConditionedKey shares the ordinary command receipt namespace. Changing the
// source anchor or the write changes the digest, including during a rollout.
func ConditionedKey(id string, command entity.ConditionedCommand) (CommandKey, error) {
	if len(id) == 0 || len(id) > 96 || !utf8.ValidString(id) || strings.TrimSpace(id) != id {
		return CommandKey{}, entity.ErrInvalid
	}
	if err := command.Validate(); err != nil {
		return CommandKey{}, err
	}
	encoded, err := json.Marshal(command)
	if err != nil {
		return CommandKey{}, err
	}
	digest := sha256.Sum256(encoded)
	return CommandKey{ID: "command:" + id, Digest: hex.EncodeToString(digest[:])}, nil
}

// ObserveCommandSource reads the public source and its canonical revision,
// current member fence and topology. Only an active authoritative row may
// authorize a subsequent conditioned write.
func (s *Store) ObserveCommandSource(ctx context.Context, id foundation.EntityID) (entity.View, entity.ReadAnchor, error) {
	if _, ok := s.kv.(authoritykv.ScopedStore); !ok {
		return entity.View{}, entity.ReadAnchor{}, ErrConditionedReadUnsupported
	}
	for range 3 {
		hint, err := s.Get(ctx, id)
		if err != nil {
			return entity.View{}, entity.ReadAnchor{}, err
		}
		reads := exactRead{kv: s.kv}
		if err := reads.load(ctx, s.recordKey(id), s.memberKey(hint.Authority.Node), s.topologyKey()); err != nil {
			return entity.View{}, entity.ReadAnchor{}, err
		}
		if len(reads.values) != 3 {
			return entity.View{}, entity.ReadAnchor{}, ErrConditionedReadUnsupported
		}
		source, err := s.recordAt(ctx, reads.get, id)
		if err != nil {
			return entity.View{}, entity.ReadAnchor{}, err
		}
		if source.Authority.Node != hint.Authority.Node {
			continue
		}
		if source.Deleted {
			return entity.View{}, entity.ReadAnchor{}, ErrNotFound
		}
		topology, err := s.readTopology(ctx, reads.get)
		if err != nil {
			return entity.View{}, entity.ReadAnchor{}, err
		}
		member, err := s.conditionedSourceFence(ctx, reads.get, source, topology)
		if err != nil {
			return entity.View{}, entity.ReadAnchor{}, err
		}
		record, err := entity.Restore(source.State)
		if err != nil {
			return entity.View{}, entity.ReadAnchor{}, err
		}
		anchor := entity.ReadAnchor{Source: id, Scope: sha256.Sum256([]byte(s.prefix)), Revision: uint64(source.Revision),
			Epoch: source.Authority.Epoch, Node: source.Authority.Node, FenceDigest: sha256.Sum256([]byte(source.Fencing)),
			MembershipRevision: uint64(member.Revision),
			TopologyRevision:   uint64(topology.revision)}
		return record.View(), anchor, nil
	}
	return entity.View{}, entity.ReadAnchor{}, ErrConflict
}

func (s *Store) conditionedSourceFence(ctx context.Context, get readKey, source Record, topology topologySnapshot) (authoritykv.Check, error) {
	if source.Deleted || topology.revision == 0 || !topology.allows(source.Authority.Node, source.Authority.Cell, source.State.Position) {
		return authoritykv.Check{}, ErrFenced
	}
	if inProgress(source.Migration) || topology.frozen(source.Authority.Cell) {
		return authoritykv.Check{}, ErrFrozen
	}
	return s.ownerCheck(ctx, get, identity(source.Authority), source, source)
}

// CommitConditioned atomically compares the observed source row, its current
// member and the observed topology with the target row, member and receipt
// fences. A replay resolves its original receipt before checking live source
// conditions. A failed compare never refreshes the supplied observation.
func (s *Store) CommitConditioned(ctx context.Context, actor mesh.Identity, expected Record, id string,
	command entity.ConditionedCommand,
) (Record, bool, error) {
	key, err := ConditionedKey(id, command)
	if err != nil {
		return Record{}, false, err
	}
	a, write := command.Source, command.Command
	if a.Scope != sha256.Sum256([]byte(s.prefix)) || a.Revision > math.MaxInt64 ||
		a.MembershipRevision == 0 || a.MembershipRevision > math.MaxInt64 ||
		a.TopologyRevision > math.MaxInt64 || !validName(string(a.Node)) || expected.Authority.Entity != write.Target {
		return Record{}, false, entity.ErrInvalid
	}
	keys := []string{s.receiptKey(write.Target, key.ID), s.recordKey(write.Target), s.recordKey(a.Source),
		s.memberKey(actor.Node), s.memberKey(a.Node), s.topologyKey()}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, keys...); err != nil {
		return Record{}, false, err
	}
	receipt, replayed, err := s.readOperationReceipt(ctx, reads.get, write.Target, key)
	if err != nil || replayed {
		return Record{}, replayed, err
	}
	current, err := s.recordAt(ctx, reads.get, write.Target)
	if err != nil {
		return Record{}, false, err
	}
	member, err := s.ownerCheck(ctx, reads.get, actor, current, expected)
	if err != nil {
		return Record{}, false, err
	}
	topology, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return Record{}, false, err
	}
	if topology.revision != int64(a.TopologyRevision) {
		return Record{}, false, entity.ErrVersionConflict
	}
	source, err := s.recordAt(ctx, reads.get, a.Source)
	if errors.Is(err, ErrNotFound) {
		return Record{}, false, entity.ErrVersionConflict
	}
	if err != nil {
		return Record{}, false, err
	}
	if source.Revision != int64(a.Revision) || source.Authority.Epoch != a.Epoch || source.Authority.Node != a.Node ||
		sha256.Sum256([]byte(source.Fencing)) != a.FenceDigest {
		return Record{}, false, entity.ErrVersionConflict
	}
	sourceMember, err := s.conditionedSourceFence(ctx, reads.get, source, topology)
	if errors.Is(err, ErrFenced) || errors.Is(err, ErrFrozen) {
		return Record{}, false, entity.ErrVersionConflict
	}
	if err != nil {
		return Record{}, false, err
	}
	if sourceMember.Revision != int64(a.MembershipRevision) {
		return Record{}, false, entity.ErrVersionConflict
	}

	record, err := entity.Restore(current.State)
	if err != nil {
		return Record{}, false, err
	}
	if err := record.Apply(write); err != nil {
		return Record{}, false, err
	}
	update := Update{State: record.Snapshot(), Timers: current.Timers, Key: &key, Effect: &write}
	if err := validateResolvedUpdate(current, update); err != nil {
		return Record{}, false, err
	}
	extras := []authoritykv.Check{s.recordCheck(source)}
	if sourceMember.Key != member.Key {
		extras = append(extras, sourceMember)
	} else if sourceMember != member {
		// When point reads are used, same-member reads can straddle a change.
		return Record{}, false, entity.ErrVersionConflict
	}
	next, committed, err := s.commitResolvedAtTopology(ctx, current, member, update, receipt, topology, extras...)
	if err != nil || committed {
		return next, false, err
	}
	// A concurrent delivery may have won the receipt CAS. This is readback
	// only: neither a compare miss nor uncertainty broadens the condition.
	if replayed, err := s.LookupReceipt(ctx, write.Target, key); replayed || err != nil {
		return Record{}, replayed, err
	}
	return Record{}, false, entity.ErrVersionConflict
}
