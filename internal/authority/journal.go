package authority

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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
	var err error
	write.Data, err = json.Marshal(entry)
	return write, err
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

// ReplayJournal visits committed operations after a revision within a
// consistent snapshot, in ascending commit order. The cursor only advances
// after visit succeeds. Consumers can make external effects idempotent with
// the Entity and ID pair and retain the returned cursor in durable storage.
func (s *Store) ReplayJournal(ctx context.Context, after int64, visit func(JournalEntry) error) (int64, error) {
	if after < 0 || visit == nil {
		return after, ErrConflict
	}
	prefix := s.prefix + "receipts/"
	values, err := s.kv.List(ctx, prefix)
	if err != nil {
		return after, err
	}
	slices.SortFunc(values, func(a, b authoritykv.Value) int { return cmp.Compare(a.Revision, b.Revision) })
	last := after
	for _, value := range values {
		if value.Revision <= after {
			continue
		}
		if err := ctx.Err(); err != nil {
			return last, err
		}
		if value.Revision <= last {
			return last, errors.New("journal has multiple operations at one revision")
		}
		idRaw, commandRaw, ok := strings.Cut(strings.TrimPrefix(value.Key, prefix), "/")
		id, idErr := strconv.ParseUint(idRaw, 16, 64)
		command, commandErr := base64.RawURLEncoding.DecodeString(commandRaw)
		if !ok || idErr != nil || commandErr != nil || value.Key != s.receiptKey(foundation.EntityID(id), string(command)) {
			return last, errors.New("invalid durable receipt key")
		}
		entry, err := readReceipt(value, foundation.EntityID(id), string(command))
		if err != nil {
			return last, err
		}
		if err := visit(entry); err != nil {
			return last, err
		}
		last = entry.Revision
	}
	return last, ctx.Err()
}
