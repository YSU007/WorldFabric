package authority

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"
	"strings"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// Outcome distinguishes a committed effect from an expired timer precondition.
type Outcome string

const (
	Applied Outcome = "applied"
	Skipped Outcome = "skipped"
	Legacy  Outcome = "legacy"
)

// JournalEntry is also the fixed receipt used to prevent duplicate writes.
// Effect is present for a recorded entity command and may contain private data.
type JournalEntry struct {
	Entity      foundation.EntityID `json:"entity"`
	ID          string              `json:"id"`
	Digest      string              `json:"digest"`
	Outcome     Outcome             `json:"outcome"`
	Owner       foundation.NodeID   `json:"owner,omitempty"`
	Epoch       foundation.Epoch    `json:"epoch,omitempty"`
	Version     foundation.Version  `json:"version,omitempty"`
	ViewVersion foundation.Version  `json:"view_version,omitempty"`
	Effect      *entity.Command     `json:"effect,omitempty"`
	Revision    int64               `json:"revision,omitempty"`
}

func completeReceipt(write authoritykv.Write, key CommandKey, state Record, outcome Outcome, effect *entity.Command) (authoritykv.Write, error) {
	return completeReceiptWithEncoding(write, key, state, outcome, effect, false)
}

func (s *Store) completeVelocityReceipt(write authoritykv.Write, key CommandKey, state Record, effect *entity.Command) (authoritykv.Write, error) {
	return completeReceiptWithEncoding(write, key, state, Applied, effect, s.compactVelocityReceipts)
}

func completeReceiptWithEncoding(write authoritykv.Write, key CommandKey, state Record, outcome Outcome,
	effect *entity.Command, compact bool,
) (authoritykv.Write, error) {
	if outcome == "" {
		outcome = Applied
	}
	if (outcome != Applied && outcome != Skipped) ||
		(effect != nil && (effect.Target != state.Authority.Entity || effect.Validate() != nil)) {
		return authoritykv.Write{}, ErrConflict
	}
	entry := JournalEntry{
		Entity: state.Authority.Entity, ID: key.ID, Digest: key.Digest, Outcome: outcome,
		Owner: state.Authority.Node, Epoch: state.Authority.Epoch, Version: state.State.Version,
		ViewVersion: state.State.ViewVersion, Effect: effect,
	}
	if compact {
		if data, ok := encodeCompactVelocityReceipt(write.Key, entry); ok {
			write.Data = data
			return write, nil
		}
	}
	var err error
	write.Data, err = json.Marshal(entry)
	return write, err
}

func (s *Store) readReceipt(value authoritykv.Value, key string, id foundation.EntityID, commandID string) (JournalEntry, error) {
	if s.compactVelocityReceipts && bytes.HasPrefix(value.Data, []byte(compactVelocityReceiptMagic)) {
		return decodeCompactVelocityReceipt(value, key, id, commandID)
	}
	return readReceipt(value, id, commandID)
}

func readReceipt(value authoritykv.Value, id foundation.EntityID, commandID string) (JournalEntry, error) {
	entry := JournalEntry{Entity: id, ID: commandID}
	if len(value.Data) == 64 {
		entry.Digest, entry.Outcome = string(value.Data), Legacy
	} else if err := json.Unmarshal(value.Data, &entry); err != nil {
		return JournalEntry{}, fmt.Errorf("decode durable operation receipt: %w", err)
	}
	key, ok := canonicalKey(CommandKey{ID: entry.ID, Digest: entry.Digest})
	if !ok || entry.ID != commandID || entry.Entity != id || entry.Digest != key.Digest || id == 0 || value.Revision < 1 {
		return JournalEntry{}, errors.New("invalid durable operation receipt")
	}
	if entry.Outcome != Legacy {
		if (entry.Outcome != Applied && entry.Outcome != Skipped) || entry.Owner == "" ||
			entry.Epoch == 0 || entry.ViewVersion == 0 || entry.ViewVersion > entry.Version ||
			(entry.Effect != nil && (entry.Effect.Target != id || entry.Effect.Validate() != nil)) {
			return JournalEntry{}, errors.New("invalid committed journal entry")
		}
	}
	entry.Revision = value.Revision
	return entry, nil
}

// ErrJournalDuplicateRevision prevents a revision-only cursor from skipping
// a receipt when the stored journal violates its one-operation invariant.
var ErrJournalDuplicateRevision = errors.New("journal has multiple operations at one revision")

// ReplayJournal visits committed operations after a revision within a
// consistent snapshot, in ascending commit order. The cursor only advances
// after visit succeeds. Consumers can make external effects idempotent with
// the Entity and ID pair and retain the returned cursor in durable storage.
func (s *Store) ReplayJournal(ctx context.Context, after int64, visit func(JournalEntry) error) (int64, error) {
	if after < 0 || visit == nil {
		return after, ErrConflict
	}
	prefix := s.prefix + "receipts/"
	if pager, ok := s.kv.(authoritykv.SnapshotPager); ok {
		return s.replayPagedJournal(ctx, pager, prefix, after, visit, journalReplayOptions{
			pageSize: 64, fanIn: 8,
		})
	}
	values, err := s.kv.List(ctx, prefix)
	if err != nil {
		return after, err
	}
	return s.replayJournalValues(ctx, prefix, after, values, visit)
}

func journalOrder(a, b authoritykv.Value) int {
	if order := cmp.Compare(a.Revision, b.Revision); order != 0 {
		return order
	}
	return cmp.Compare(a.Key, b.Key)
}

func (s *Store) replayJournalValues(ctx context.Context, prefix string, after int64, values []authoritykv.Value,
	visit func(JournalEntry) error,
) (int64, error) {
	slices.SortFunc(values, journalOrder)
	start := sort.Search(len(values), func(i int) bool {
		return values[i].Revision > after
	})
	return s.deliverJournal(ctx, prefix, after, journalSliceReader(values[start:]), visit)
}

type nextJournalValue func() (authoritykv.Value, error)

func (s *Store) deliverJournal(ctx context.Context, prefix string, after int64, next nextJournalValue,
	visit func(JournalEntry) error,
) (int64, error) {
	last := after
	if err := ctx.Err(); err != nil {
		return last, err
	}
	pending, err := next()
	for err == nil {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		following, readErr := next()
		if readErr != nil && readErr != io.EOF {
			return last, readErr
		}
		// Verify the revision is unique before delivering any operation at it.
		if readErr == nil && following.Revision == pending.Revision {
			return last, fmt.Errorf("%w: %d", ErrJournalDuplicateRevision, pending.Revision)
		}
		if pending.Revision <= last || (readErr == nil && following.Revision < pending.Revision) {
			return last, errors.New("journal records are out of order")
		}
		entry, entryErr := s.replayJournalEntry(prefix, pending)
		if entryErr != nil {
			return last, entryErr
		}
		if err := ctx.Err(); err != nil {
			return last, err
		}
		if err := visit(entry); err != nil {
			return last, err
		}
		last = entry.Revision
		pending, err = following, readErr
	}
	if err == io.EOF {
		err = ctx.Err()
	}
	return last, err
}

func (s *Store) replayJournalEntry(prefix string, value authoritykv.Value) (JournalEntry, error) {
	idRaw, commandRaw, ok := strings.Cut(strings.TrimPrefix(value.Key, prefix), "/")
	id, idErr := strconv.ParseUint(idRaw, 16, 64)
	command, commandErr := base64.RawURLEncoding.DecodeString(commandRaw)
	if !ok || idErr != nil || commandErr != nil || value.Key != s.receiptKey(foundation.EntityID(id), string(command)) {
		return JournalEntry{}, errors.New("invalid durable receipt key")
	}
	return s.readReceipt(value, value.Key, foundation.EntityID(id), string(command))
}
