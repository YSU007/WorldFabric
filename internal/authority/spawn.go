package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// SpawnKey identifies a creation before an EntityID exists. The caller
// authorizes Scope, which is local to this world and space. ID is an opaque
// request identifier, suitable for a digest of a separate recovery secret.
type SpawnKey struct {
	Scope string
	ID    string
}

type spawnOperation struct {
	key          string
	digest       string
	joinDeadline time.Time
}

type spawnReceipt struct {
	Entity foundation.EntityID `json:"entity"`
	Digest string              `json:"digest"`
	Join   *joinReservation    `json:"join,omitempty"`
}

// CreateKeyed allocates an entity and stores the spawn receipt in one
// transaction. The boolean reports a result retrieved from the receipt,
// including an uncertain transaction whose commit was confirmed. Such a
// result may describe an entity whose owner or lifecycle has since changed.
func (s *Store) CreateKeyed(ctx context.Context, actor mesh.Identity, key SpawnKey, spec entity.Spec) (Record, bool, error) {
	operation, canonical, err := s.prepareSpawn(key, spec)
	if err != nil {
		return Record{}, false, err
	}
	return s.create(ctx, actor, canonical, &operation)
}

// LookupSpawn returns the original ID for a committed spawn without requiring
// the original owner or layout. A receipt survives entity removal and does
// not grant access to the entity.
func (s *Store) LookupSpawn(ctx context.Context, key SpawnKey, spec entity.Spec) (foundation.EntityID, bool, error) {
	operation, _, err := s.prepareSpawn(key, spec)
	if err != nil {
		return 0, false, err
	}
	return s.lookupSpawn(ctx, operation)
}

func (s *Store) prepareSpawn(key SpawnKey, spec entity.Spec) (spawnOperation, entity.Spec, error) {
	name, err := s.spawnKey(key)
	if err != nil {
		return spawnOperation{}, entity.Spec{}, err
	}
	if err := spec.Validate(); err != nil {
		return spawnOperation{}, entity.Spec{}, err
	}
	if !utf8.ValidString(spec.Kind) {
		return spawnOperation{}, entity.Spec{}, entity.ErrInvalid
	}

	// Signed zeros and empty component collections represent the same state.
	// Hash the canonical state actually written by CreateKeyed. Reject invalid
	// UTF-8 before JSON can replace distinct input strings with the same rune.
	spec.Position = canonicalSpawnVector(spec.Position)
	spec.Velocity = canonicalSpawnVector(spec.Velocity)
	if len(spec.Components) == 0 {
		spec.Components = nil
	} else {
		spec.Components = maps.Clone(spec.Components)
		for name, component := range spec.Components {
			if !utf8.ValidString(name) {
				return spawnOperation{}, entity.Spec{}, entity.ErrInvalid
			}
			if len(component.Data) == 0 {
				component.Data = nil
				spec.Components[name] = component
			}
		}
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return spawnOperation{}, entity.Spec{}, err
	}
	sum := sha256.Sum256(append([]byte("spawn/v1\x00"), encoded...))
	return spawnOperation{
		key:    name,
		digest: hex.EncodeToString(sum[:]),
	}, spec, nil
}

func canonicalSpawnVector(v foundation.Vec2) foundation.Vec2 {
	if v.X == 0 {
		v.X = 0
	}
	if v.Y == 0 {
		v.Y = 0
	}
	return v
}

func (s *Store) spawnKey(key SpawnKey) (string, error) {
	if !validName(key.Scope) || !validName(key.ID) {
		return "", ErrConflict
	}
	return s.prefix + "spawns/v1/" + part(key.Scope) + "/" + part(key.ID), nil
}

func (s *Store) lookupSpawn(ctx context.Context, operation spawnOperation) (foundation.EntityID, bool, error) {
	receipt, revision, err := readSpawnReceipt(ctx, s.kv.Get, operation.key)
	if err != nil || revision == 0 {
		return 0, false, err
	}
	if receipt.Digest != operation.digest || (receipt.Join == nil) != operation.joinDeadline.IsZero() {
		return 0, false, ErrOperationConflict
	}
	return receipt.Entity, true, nil
}

func readSpawnReceipt(ctx context.Context, get readKey, name string) (spawnReceipt, int64, error) {
	reply, found, err := get(ctx, name)
	if err != nil || !found {
		return spawnReceipt{}, 0, err
	}
	var receipt spawnReceipt
	if err := json.Unmarshal(reply.Data, &receipt); err != nil {
		return spawnReceipt{}, 0, err
	}
	digest, err := hex.DecodeString(receipt.Digest)
	if reply.Revision <= 0 || receipt.Entity == 0 || len(digest) != sha256.Size || err != nil ||
		(receipt.Join != nil && !receipt.Join.valid()) {
		return spawnReceipt{}, 0, errors.New("invalid durable spawn receipt")
	}
	return receipt, reply.Revision, nil
}

func (s *Store) replaySpawn(ctx context.Context, operation spawnOperation) (Record, bool, error) {
	id, found, err := s.lookupSpawn(ctx, operation)
	if err != nil || !found {
		return Record{}, false, err
	}
	record, err := s.Get(ctx, id)
	return record, true, err
}

func (s *Store) writeSpawn(ctx context.Context, next Record, operation spawnOperation, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (Record, bool, error) {
	receipt := spawnReceipt{Entity: next.Authority.Entity, Digest: operation.digest}
	if !operation.joinDeadline.IsZero() {
		receipt.Join = &joinReservation{Deadline: operation.joinDeadline, State: JoinPending}
		next.Timers = []Timer{joinExpiryTimer(next.Authority.Entity, receipt.Join.Deadline)}
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return Record{}, false, err
	}
	checks = append(checks, authoritykv.Check{Key: operation.key})
	writes = append(writes, authoritykv.Write{Key: operation.key, Data: data})
	return s.writeRecordAtRevision(ctx, next, Record{}, workRecipients{}, checks, writes)
}
