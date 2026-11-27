package authority

import (
	"context"
	"errors"
	"io"
	"slices"
	"sort"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// JournalCursor identifies the last successfully consumed operation. With
// Entity and ID both empty, Revision identifies a fully consumed revision.
type JournalCursor struct {
	Revision int64               `json:"revision"`
	Entity   foundation.EntityID `json:"entity,omitempty"`
	ID       string              `json:"id,omitempty"`
}

type journalReplayPosition struct {
	revision int64
	key      string
}

func (p journalReplayPosition) includes(row authoritykv.Value) bool {
	return row.Revision > p.revision || (row.Revision == p.revision && p.key != "" && row.Key > p.key)
}

// ReplayJournalFrom visits the remaining operations of one consistent
// snapshot in (revision, receipt key) order. Equal commit revisions are
// valid. A receipt cursor advances after its visitor succeeds.
func (s *Store) ReplayJournalFrom(ctx context.Context, after JournalCursor, visit func(JournalEntry) error) (JournalCursor, error) {
	if after.Revision < 0 || visit == nil || (after.Entity == 0) != (after.ID == "") ||
		(after.Entity != 0 && (after.Revision == 0 || !validName(after.ID))) {
		return after, ErrConflict
	}
	prefix := s.prefix + "receipts/"
	position := journalReplayPosition{revision: after.Revision}
	if after.Entity != 0 {
		position.key = s.receiptKey(after.Entity, after.ID)
	}
	last := after
	consume := func(next nextJournalValue) error {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			row, err := next()
			if err == io.EOF {
				return ctx.Err()
			}
			if err != nil {
				return err
			}
			if !position.includes(row) {
				return errors.New("journal records are out of order")
			}
			entry, err := s.replayJournalEntry(prefix, row)
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(entry); err != nil {
				return err
			}
			last = JournalCursor{Revision: entry.Revision, Entity: entry.Entity, ID: entry.ID}
			position = journalReplayPosition{revision: row.Revision, key: row.Key}
		}
	}
	if pager, ok := s.kv.(authoritykv.SnapshotPager); ok {
		err := s.consumePagedJournal(ctx, pager, prefix, position, journalReplayOptions{pageSize: 64, fanIn: 8}, consume)
		return last, err
	}
	values, err := s.kv.List(ctx, prefix)
	if err != nil {
		return last, err
	}
	slices.SortFunc(values, journalOrder)
	start := sort.Search(len(values), func(i int) bool { return position.includes(values[i]) })
	err = consume(journalSliceReader(values[start:]))
	return last, err
}
