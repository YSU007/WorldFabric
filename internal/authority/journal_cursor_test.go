package authority

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type singleReceiptPages struct {
	*replayTestStore
	breakSnapshot bool
}

func (p singleReceiptPages) ReadSnapshotPage(ctx context.Context, prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
	if p.breakSnapshot && after != "" {
		return authoritykv.SnapshotPage{}, authoritykv.ErrSnapshotCompacted
	}
	return p.replayTestStore.ReadSnapshotPage(ctx, prefix, after, revision, 1)
}

func TestJournalCursorResumesWithinOneCommit(t *testing.T) {
	type operation struct {
		entity foundation.EntityID
		id     string
	}
	ctx := context.Background()
	for _, paged := range []bool{false, true} {
		name := "list"
		if paged {
			name = "pinned-pages"
		}
		t.Run(name, func(t *testing.T) {
			kv := authoritykv.NewMemory()
			s, err := New(kv, "journal-entry-cursor")
			if err != nil {
				t.Fatal(err)
			}
			add := func(operations ...operation) int64 {
				t.Helper()
				writes := make([]authoritykv.Write, 0, len(operations))
				for _, op := range operations {
					key := commandKey(op.id, "legacy")
					writes = append(writes, authoritykv.Write{Key: s.receiptKey(op.entity, op.id), Data: []byte(key.Digest)})
				}
				applied, revision, err := kv.TransactRevision(ctx, nil, writes)
				if err != nil || !applied {
					t.Fatal(applied, err)
				}
				return revision
			}
			earlier := add(operation{1, "earlier"})
			shared := add(operation{3, "a"}, operation{2, "b"}, operation{2, "a"})
			later := add(operation{1, "later"})
			if paged {
				rows, err := kv.List(ctx, s.prefix+"receipts/")
				if err != nil {
					t.Fatal(err)
				}
				s.kv = singleReceiptPages{replayTestStore: &replayTestStore{Memory: kv, t: t, values: rows, pin: later}}
			}
			after := JournalCursor{Revision: earlier}
			cursorOf := func(entry JournalEntry) JournalCursor {
				return JournalCursor{Revision: entry.Revision, Entity: entry.Entity, ID: entry.ID}
			}
			want := []JournalCursor{
				{Revision: shared, Entity: 2, ID: "a"}, {Revision: shared, Entity: 2, ID: "b"},
				{Revision: shared, Entity: 3, ID: "a"}, {Revision: later, Entity: 1, ID: "later"},
			}
			var delivered []JournalCursor
			interrupted := errors.New("sink failed")
			last, err := s.ReplayJournalFrom(ctx, after, func(entry JournalEntry) error {
				cursor := cursorOf(entry)
				if cursor == want[1] {
					return interrupted
				}
				delivered = append(delivered, cursor)
				return nil
			})
			if last != want[0] || !errors.Is(err, interrupted) || !slices.Equal(delivered, want[:1]) {
				t.Fatalf("failed receipt was skipped or acknowledged: cursor=%+v visits=%v error=%v", last, delivered, err)
			}
			last, err = s.ReplayJournalFrom(ctx, last, func(entry JournalEntry) error {
				delivered = append(delivered, cursorOf(entry))
				return nil
			})
			if err != nil || last != want[3] || !slices.Equal(delivered, want) {
				t.Fatalf("cursor skipped or repeated a same-revision entry: cursor=%+v visits=%v error=%v", last, delivered, err)
			}
			last, err = s.ReplayJournalFrom(ctx, JournalCursor{Revision: shared}, func(entry JournalEntry) error {
				if cursorOf(entry) != want[3] {
					t.Fatalf("whole revision cursor returned a sibling: %+v", entry)
				}
				return nil
			})
			if err != nil || last != want[3] {
				t.Fatal(last, err)
			}
			old, err := s.ReplayJournal(ctx, earlier, func(entry JournalEntry) error {
				t.Fatalf("revision-only replay consumed an ambiguous revision: %+v", entry)
				return nil
			})
			if old != earlier || !errors.Is(err, ErrJournalDuplicateRevision) {
				t.Fatalf("legacy revision cursor no longer fails closed: %d, %v", old, err)
			}
		})
	}
}

func TestJournalCursorRetainsStartOnSnapshotFailure(t *testing.T) {
	ctx := context.Background()
	s, kv := replayFixture(t, []int64{5, 9, 5, 12})
	s.kv = singleReceiptPages{replayTestStore: kv, breakSnapshot: true}
	start := JournalCursor{Revision: 5, Entity: 1, ID: "a"}
	got, err := s.ReplayJournalFrom(ctx, start, func(entry JournalEntry) error {
		t.Fatalf("incomplete snapshot exposed a receipt: %+v", entry)
		return nil
	})
	if got != start || !errors.Is(err, authoritykv.ErrSnapshotCompacted) {
		t.Fatalf("failed snapshot changed the start cursor: %+v, %v", got, err)
	}
}

func TestJournalCursorRejectsInvalidPartialPositions(t *testing.T) {
	ctx := context.Background()
	s, err := New(authoritykv.NewMemory(), "invalid-cursor")
	if err != nil {
		t.Fatal(err)
	}
	for _, cursor := range []JournalCursor{
		{Revision: -1}, {Revision: 5, ID: "missing entity"}, {Revision: 3, Entity: 9}, {Entity: 9, ID: "missing revision"},
	} {
		last, err := s.ReplayJournalFrom(ctx, cursor, func(JournalEntry) error {
			t.Fatal("invalid cursor entered delivery")
			return nil
		})
		if last != cursor || !errors.Is(err, ErrConflict) {
			t.Fatalf("invalid cursor accepted: %+v, %v", last, err)
		}
	}
}
