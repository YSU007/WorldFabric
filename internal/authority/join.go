package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// ErrJoinExpired reports that a join can no longer be claimed.
var ErrJoinExpired = errors.New("join grant has expired")

// JoinGrantState is the lifecycle of a durable join grant.
type JoinGrantState string

const (
	JoinPending JoinGrantState = "pending"
	JoinClaimed JoinGrantState = "claimed"
	JoinExpired JoinGrantState = "expired"

	// The slash excludes this private group from public Simulation Plans.
	joinExpiryGroup = "_system/join"
	joinExpiryID    = "expire"
)

// JoinGrant contains a creation result and its claim status. Knowing this
// status is not proof of authorization, membership or a current writer fence.
type JoinGrant struct {
	Entity   foundation.EntityID
	Deadline time.Time
	State    JoinGrantState
}

type joinReservation struct {
	Deadline       time.Time      `json:"deadline"`
	State          JoinGrantState `json:"state"`
	ClaimantDigest string         `json:"claimant_digest,omitempty"`
}

func (j joinReservation) valid() bool {
	if j.Deadline.IsZero() {
		return false
	}
	switch j.State {
	case JoinPending:
		return j.ClaimantDigest == ""
	case JoinClaimed:
		hash, err := hex.DecodeString(j.ClaimantDigest)
		return err == nil && len(hash) == sha256.Size
	default:
		return false
	}
}

func (r spawnReceipt) joinGrant(deleted bool) JoinGrant {
	grant := JoinGrant{Entity: r.Entity, Deadline: r.Join.Deadline, State: r.Join.State}
	if deleted {
		grant.State = JoinExpired
	}
	return grant
}

// CreatePendingJoin atomically creates an entity, a pending grant, and its
// expiry timer. now and ttl come from the trusted caller's clock and policy.
// Retrying the same key and spec returns the original deadline and lifecycle.
func (s *Store) CreatePendingJoin(ctx context.Context, actor mesh.Identity, key SpawnKey, spec entity.Spec,
	now time.Time, ttl time.Duration,
) (JoinGrant, bool, error) {
	deadline := now.Add(ttl).UTC()
	if now.IsZero() || ttl <= 0 || !deadline.After(now) || deadline.Year() < 0 || deadline.Year() > 9999 {
		return JoinGrant{}, false, ErrConflict
	}
	operation, canonical, err := s.prepareSpawn(key, spec)
	if err != nil {
		return JoinGrant{}, false, err
	}
	operation.joinDeadline = deadline
	record, replayed, err := s.create(ctx, actor, canonical, &operation)
	if err != nil {
		return JoinGrant{}, replayed, err
	}
	if !replayed {
		return JoinGrant{Entity: record.Authority.Entity, Deadline: deadline, State: JoinPending}, false, nil
	}

	grant, found, err := s.lookupJoinGrant(ctx, operation.key, operation.digest, "")
	if err != nil {
		return JoinGrant{}, true, err
	}
	if !found || grant.Entity != record.Authority.Entity {
		return JoinGrant{}, true, ErrOperationConflict
	}
	return grant, true, nil
}

// LookupPendingJoin matches the original spawn specification and reads the
// grant. Its deadline and state are the same as those from LookupJoinGrant.
func (s *Store) LookupPendingJoin(ctx context.Context, key SpawnKey, spec entity.Spec) (JoinGrant, bool, error) {
	operation, _, err := s.prepareSpawn(key, spec)
	if err != nil {
		return JoinGrant{}, false, err
	}
	return s.lookupJoinGrant(ctx, operation.key, operation.digest, "")
}

// LookupJoinGrant returns the stored lifecycle without requiring the original
// owner. Deleted entities report Expired. A Pending grant whose timer has not
// executed may already be past Deadline. Callers compare it to a trusted clock.
func (s *Store) LookupJoinGrant(ctx context.Context, key SpawnKey) (JoinGrant, bool, error) {
	name, err := s.spawnKey(key)
	if err != nil {
		return JoinGrant{}, false, err
	}
	return s.lookupJoinGrant(ctx, name, "", "")
}

func (s *Store) lookupJoinGrant(ctx context.Context, name, specDigest, claimantDigest string) (JoinGrant, bool, error) {
	receipt, revision, err := readSpawnReceipt(ctx, s.kv.Get, name)
	if err != nil || revision == 0 {
		return JoinGrant{}, false, err
	}
	if specDigest != "" && (receipt.Digest != specDigest || receipt.Join == nil) {
		return JoinGrant{}, false, ErrOperationConflict
	}
	if receipt.Join == nil {
		return JoinGrant{}, false, nil
	}
	record, err := s.Get(ctx, receipt.Entity)
	if err != nil {
		return JoinGrant{}, false, err
	}
	if !record.Deleted && receipt.Join.State == JoinClaimed &&
		claimantDigest != "" && receipt.Join.ClaimantDigest != claimantDigest {
		return JoinGrant{}, false, ErrOperationConflict
	}
	return receipt.joinGrant(record.Deleted), true, nil
}

// ClaimJoin cancels a pending expiry and marks its grant Claimed in the same
// fenced transaction. The same claimant can replay the business outcome, and
// other claimants conflict. The trusted caller supplies claimant and now.
// A concurrently committed expiry or transfer invalidates the compared revisions.
func (s *Store) ClaimJoin(ctx context.Context, actor mesh.Identity, key SpawnKey, claimant string, expected Record,
	now time.Time,
) (JoinGrant, error) {
	name, err := s.spawnKey(key)
	if err != nil {
		return JoinGrant{}, err
	}
	if now.IsZero() || !validName(claimant) {
		return JoinGrant{}, ErrConflict
	}
	hash := sha256.Sum256([]byte(claimant))
	claimantDigest := hex.EncodeToString(hash[:])
	id := expected.Authority.Entity
	if id == 0 {
		return JoinGrant{}, ErrNotFound
	}
	keys := []string{name, s.recordKey(id), s.topologyKey()}
	if validIdentity(actor) {
		keys = append(keys, s.memberKey(actor.Node))
	}
	for {
		if err := ctx.Err(); err != nil {
			return JoinGrant{}, err
		}
		reads := exactRead{kv: s.kv}
		if err := reads.load(ctx, keys...); err != nil {
			return JoinGrant{}, err
		}
		// Successful claim writes both keys. For a backend that falls back
		// to point reads, observe the entity first so a removed timer cannot
		// be paired with a grant read before its cancellation committed.
		current, recordErr := s.recordAt(ctx, reads.get, id)
		receipt, revision, err := readSpawnReceipt(ctx, reads.get, name)
		if err != nil {
			return JoinGrant{}, err
		}
		if revision == 0 || receipt.Join == nil {
			return JoinGrant{}, ErrNotFound
		}
		if receipt.Entity != id {
			return JoinGrant{}, ErrOperationConflict
		}
		if recordErr != nil {
			return JoinGrant{}, recordErr
		}
		grant := receipt.joinGrant(current.Deleted)
		if grant.State == JoinClaimed {
			if receipt.Join.ClaimantDigest != claimantDigest {
				return JoinGrant{}, ErrOperationConflict
			}
			return grant, nil
		}
		if current.Deleted || !now.Before(grant.Deadline) {
			grant.State = JoinExpired
			return grant, ErrJoinExpired
		}
		member, err := s.ownerCheck(ctx, reads.get, actor, current, expected)
		if err != nil {
			return JoinGrant{}, err
		}
		topology, err := s.readTopology(ctx, reads.get)
		if err != nil {
			return JoinGrant{}, err
		}
		if inProgress(current.Migration) || topology.frozen(current.Authority.Cell) {
			return JoinGrant{}, ErrFrozen
		}
		if !topology.allows(current.Authority.Node, current.Authority.Cell, current.State.Position) {
			return JoinGrant{}, ErrFenced
		}
		check := authoritykv.Check{Key: name, Revision: revision}
		applied, err := s.commitJoinClaim(ctx, current, receipt, claimantDigest, check, member, s.topologyCheck(topology))
		if errors.Is(err, authoritykv.ErrResultUnknown) || (applied && err != nil) {
			observed, found, lookupErr := s.lookupJoinGrant(ctx, name, "", claimantDigest)
			if errors.Is(lookupErr, ErrOperationConflict) {
				return JoinGrant{}, lookupErr
			}
			if lookupErr == nil && found && observed.Entity == id {
				if observed.State == JoinClaimed {
					return observed, nil
				}
				if observed.State == JoinExpired {
					return observed, ErrJoinExpired
				}
			}
			return JoinGrant{}, errors.Join(err, lookupErr)
		}
		if err != nil {
			return JoinGrant{}, err
		}
		if applied {
			grant.State = JoinClaimed
			return grant, nil
		}
	}
}

func (s *Store) commitJoinClaim(ctx context.Context, record Record, receipt spawnReceipt, claimantDigest string,
	check, member, topology authoritykv.Check,
) (bool, error) {
	index := joinExpiryIndex(record.Timers)
	if index == -1 || !sameTimer(record.Timers[index], joinExpiryTimer(receipt.Entity, receipt.Join.Deadline)) {
		return false, ErrOperationConflict
	}
	before := workTargets(record)
	previousTimers := record.Timers
	record.Timers = slices.Clone(record.Timers)
	record.Timers = slices.Delete(record.Timers, index, index+1)
	receipt.Join.State = JoinClaimed
	receipt.Join.ClaimantDigest = claimantDigest
	data, err := json.Marshal(receipt)
	if err != nil {
		return false, err
	}
	checks := []authoritykv.Check{check, s.recordCheck(record), member, topology}
	writes := []authoritykv.Write{{Key: check.Key, Data: data}}
	result, committed, err := s.writeRecordAtRevision(ctx, record, before, checks, writes)
	s.observeTimerTransitions(ctx, record.Authority.Node, previousTimers, record, nil, "", "", result.Revision, committed, err)
	return committed, err
}

func joinExpiryTimer(id foundation.EntityID, deadline time.Time) Timer {
	return Timer{
		ID: joinExpiryID, Group: joinExpiryGroup, At: deadline,
		Command: entity.Command{Target: id, Kind: entity.Despawn},
	}
}

func joinExpiryIndex(timers []Timer) int {
	return slices.IndexFunc(timers, func(t Timer) bool { return t.Group == joinExpiryGroup })
}

func preservesJoinExpiry(before, after []Timer) bool {
	i, j := joinExpiryIndex(before), joinExpiryIndex(after)
	if i < 0 || j < 0 {
		return i == j
	}
	return sameTimer(before[i], after[j])
}
