// Package authority persists member incarnations, fenced entity state,
// command receipts, and ownership transfer transitions.
package authority

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrNotFound          = errors.New("entity authority not found")
	ErrFenced            = errors.New("entity authority fenced")
	ErrConflict          = errors.New("authority revision or operation conflict")
	ErrOperationConflict = fmt.Errorf("%w: operation ID has a different payload", ErrConflict)
	ErrFrozen            = errors.New("entity is frozen for migration")
	ErrNoMember          = errors.New("member is not current")
)

type Timer struct {
	ID      string         `json:"id"`
	Group   string         `json:"group,omitempty"`
	At      time.Time      `json:"at"`
	Command entity.Command `json:"command"`
}

type CommandKey struct {
	ID     string `json:"id"`
	Digest string `json:"digest"`
}

type Record struct {
	Authority mesh.Authority  `json:"authority"`
	Fencing   string          `json:"fencing"`
	State     entity.Snapshot `json:"state"`
	Timers    []Timer         `json:"timers"`
	Migration *Migration      `json:"migration,omitempty"`
	Deleted   bool            `json:"deleted"`
	Revision  int64           `json:"-"`
	tickBase  *tickBase
}

type Update struct {
	State   entity.Snapshot
	Timers  []Timer
	Deleted bool
	Key     *CommandKey
	Outcome Outcome
	Effect  *entity.Command
}

type Store struct {
	kv             authoritykv.Store
	prefix         string
	topologyMotion atomic.Pointer[compiledTopologyMotion]
	eventWriter    atomic.Pointer[eventWriterSchema]
}

// Namespace is the stable, unambiguous world/space storage namespace.
func Namespace(world foundation.WorldID, space foundation.SpaceID) string {
	return fmt.Sprintf("%d:%s:%s", len(world), world, space)
}

func New(kv authoritykv.Store, namespace string) (*Store, error) {
	if kv == nil || !validName(namespace) {
		return nil, ErrConflict
	}
	return &Store{kv: kv, prefix: "authority/" + part(namespace) + "/"}, nil
}

// Get includes deleted records so callers can resolve ambiguous prior commits.
func (s *Store) Get(ctx context.Context, id foundation.EntityID) (Record, error) {
	return s.recordAt(ctx, s.kv.Get, id)
}

// GetActive reads a record for routing or a public entity view. Live records
// prepared for a future layout are unavailable until that layout is published.
func (s *Store) GetActive(ctx context.Context, id foundation.EntityID) (Record, error) {
	if id == 0 {
		return Record{}, ErrNotFound
	}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, s.recordKey(id), s.topologyKey()); err != nil {
		return Record{}, err
	}
	record, err := s.recordAt(ctx, reads.get, id)
	if err != nil {
		return Record{}, err
	}
	if err := s.checkActiveRecord(ctx, reads.get, record); err != nil {
		return Record{}, err
	}
	return record, nil
}

func (s *Store) checkActiveRecord(ctx context.Context, get readKey, record Record) error {
	_, err := s.readActiveRecordTopology(ctx, get, record)
	return err
}

func (s *Store) readActiveRecordTopology(ctx context.Context, get readKey, record Record) (topologySnapshot, error) {
	// A durable receipt can still be replayed for a tombstone after the
	// tombstone's former cell is retired.
	if record.Deleted {
		return topologySnapshot{}, nil
	}
	topology, err := s.readTopology(ctx, get)
	if err != nil {
		return topologySnapshot{}, err
	}
	if topology.frozen(record.Authority.Cell) {
		return topologySnapshot{}, ErrFrozen
	}
	if !topology.allows(record.Authority.Node, record.Authority.Cell, record.State.Position) {
		return topologySnapshot{}, ErrFenced
	}
	return topology, nil
}

func (s *Store) recordAt(ctx context.Context, get readKey, id foundation.EntityID) (Record, error) {
	if id == 0 {
		return Record{}, ErrNotFound
	}
	value, found, err := get(ctx, s.recordKey(id))
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	r, err := decodeRecord(value)
	if err != nil {
		return Record{}, err
	}
	if r.Authority.Entity != id {
		return Record{}, errors.New("entity authority key does not match its record")
	}
	return r, nil
}

// List returns all records in entity ID order, including tombstones.
func (s *Store) List(ctx context.Context) ([]Record, error) {
	return s.list(ctx, false)
}

// ListTick supplies immutable provenance to the motion batch interface.
// Mutating the returned Record or its nested state cannot alter the provenance.
func (s *Store) ListTick(ctx context.Context) ([]Record, error) {
	return s.list(ctx, true)
}

type tickSnapshotReader interface {
	ListRevision(context.Context, string) ([]authoritykv.Value, int64, error)
}

// SupportsTickListRevision reports whether a full tick list includes the
// committed revision of the entire prefix snapshot.
func (s *Store) SupportsTickListRevision() bool {
	_, ok := s.kv.(tickSnapshotReader)
	return ok
}

// ListTickRevision returns the ordered tick records and their snapshot
// revision. Backends without prefix revisions return zero.
func (s *Store) ListTickRevision(ctx context.Context, forMotion bool) ([]Record, int64, error) {
	if backend, ok := s.kv.(tickSnapshotReader); ok {
		values, revision, err := backend.ListRevision(ctx, s.prefix+"records/")
		if err != nil {
			return nil, 0, err
		}
		out, err := s.decodeList(values, forMotion)
		return out, revision, err
	}
	out, err := s.list(ctx, forMotion)
	return out, 0, err
}

func (s *Store) list(ctx context.Context, forTick bool) ([]Record, error) {
	values, err := s.kv.List(ctx, s.prefix+"records/")
	if err != nil {
		return nil, err
	}
	return s.decodeList(values, forTick)
}

func (s *Store) decodeList(values []authoritykv.Value, forTick bool) ([]Record, error) {
	out := make([]Record, 0, len(values))
	for _, value := range values {
		r, err := decodeRecord(value)
		if err != nil {
			return nil, err
		}
		if value.Key != s.recordKey(r.Authority.Entity) {
			return nil, errors.New("entity authority key does not match its record")
		}
		if forTick && !r.Deleted && r.State.Velocity != (foundation.Vec2{}) {
			r = s.captureMotion(r, value.Key)
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Record) int { return cmp.Compare(a.Authority.Entity, b.Authority.Entity) })
	return out, nil
}

func decodeRecord(value authoritykv.Value) (Record, error) {
	var r Record
	if err := json.Unmarshal(value.Data, &r); err != nil {
		return Record{}, fmt.Errorf("decode entity authority record: %w", err)
	}
	if r.Authority.Entity == 0 || r.Authority.Epoch == 0 || r.Fencing == "" ||
		value.Revision <= 0 || !validSnapshot(r.Authority.Entity, r.State) {
		return Record{}, errors.New("invalid stored entity authority record")
	}
	r.Revision = value.Revision
	return r, nil
}

func (s *Store) writeRecord(ctx context.Context, r Record, before workRecipients, checks []authoritykv.Check, writes []authoritykv.Write) (Record, bool, error) {
	return s.persistRecord(ctx, r, before, checks, writes, false)
}

func (s *Store) writeRecordAtRevision(ctx context.Context, r Record, before workRecipients, checks []authoritykv.Check, writes []authoritykv.Write) (Record, bool, error) {
	return s.persistRecord(ctx, r, before, checks, writes, true)
}

func (s *Store) persistRecord(ctx context.Context, r Record, before workRecipients, checks []authoritykv.Check, writes []authoritykv.Write, useWriteRevision bool) (Record, bool, error) {
	data, err := json.Marshal(r)
	if err != nil {
		return Record{}, false, err
	}
	id := r.Authority.Entity
	writes, err = s.appendCanonicalWork(ctx, &checks, writes, before, r)
	if err != nil {
		return Record{}, false, err
	}
	key := s.recordKey(id)
	writes = append(writes, authoritykv.Write{Key: key, Data: data})
	if backend, ok := s.kv.(authoritykv.RevisionStore); useWriteRevision && ok {
		committed, revision, err := backend.TransactRevision(ctx, checks, writes)
		if err != nil {
			return Record{}, false, err
		}
		if !committed {
			return Record{}, false, s.rejectedEventWrite(ctx, checks)
		}
		if revision > 0 {
			// Decode the committed bytes to preserve copies and normalization.
			stored, err := decodeRecord(authoritykv.Value{Key: key, Revision: revision, Data: data})
			return stored, true, err
		}
	} else {
		committed, err := s.kv.Transact(ctx, checks, writes)
		if err != nil {
			return Record{}, false, err
		}
		if !committed {
			return Record{}, false, s.rejectedEventWrite(ctx, checks)
		}
	}
	// Read back the committed row when the caller or backend does not use write revisions.
	current, err := s.Get(ctx, id)
	return current, true, err
}

func (s *Store) recordCheck(r Record) authoritykv.Check {
	return authoritykv.Check{Key: s.recordKey(r.Authority.Entity), Revision: r.Revision}
}

func (s *Store) recordKey(id foundation.EntityID) string { return s.prefix + "records/" + idPart(id) }

func (s *Store) receiptKey(id foundation.EntityID, commandID string) string {
	return s.prefix + "receipts/" + idPart(id) + "/" + part(commandID)
}

func (s *Store) migrationKey(id foundation.EntityID, migrationID string) string {
	return s.prefix + "migrations/" + idPart(id) + "/" + part(migrationID)
}

func idPart(id foundation.EntityID) string { return strconv.FormatUint(uint64(id), 16) }
func part(value string) string             { return base64.RawURLEncoding.EncodeToString([]byte(value)) }
func validName(value string) bool          { return value != "" && len(value) <= 256 && utf8.ValidString(value) }

func newFence() (string, error) {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(entropy[:]), nil
}

func identity(a mesh.Authority) mesh.Identity {
	return mesh.Identity{Node: a.Node, Incarnation: a.Incarnation}
}

func memberIdentity(m mesh.Member) mesh.Identity {
	return mesh.Identity{Node: m.Node, Incarnation: m.Incarnation}
}

func validIdentity(id mesh.Identity) bool {
	return validName(string(id.Node)) && validName(id.Incarnation)
}

func assign(id foundation.EntityID, epoch foundation.Epoch, member mesh.Member) mesh.Authority {
	return mesh.Authority{
		Entity: id, Node: member.Node, Cell: member.Cell, Epoch: epoch,
		Incarnation: member.Incarnation, Endpoint: member.Endpoint,
	}
}
