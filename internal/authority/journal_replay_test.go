package authority

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authoritykv"
)

type replayPager struct {
	authoritykv.SnapshotPager
	before func(after string) error
}

func (p replayPager) ReadSnapshotPage(ctx context.Context, prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
	if p.before != nil {
		if err := p.before(after); err != nil {
			return authoritykv.SnapshotPage{}, err
		}
	}
	return p.SnapshotPager.ReadSnapshotPage(ctx, prefix, after, revision, limit)
}

type replayTestStore struct {
	*authoritykv.Memory
	t      *testing.T
	values []authoritykv.Value
	pin    int64
	calls  int
}

func (r *replayTestStore) List(context.Context, string) ([]authoritykv.Value, error) {
	r.t.Fatal("bounded replay called List")
	return nil, nil
}

func (r *replayTestStore) ReadSnapshotPage(_ context.Context, prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
	r.t.Helper()
	r.calls++
	if (after == "" && revision != 0) || (after != "" && revision != r.pin) || limit != 1 {
		r.t.Fatalf("snapshot page: after=%q revision=%d limit=%d", after, revision, limit)
	}
	at := sort.Search(len(r.values), func(i int) bool { return r.values[i].Key > after })
	if at == len(r.values) {
		return authoritykv.SnapshotPage{Revision: r.pin}, nil
	}
	if !strings.HasPrefix(r.values[at].Key, prefix) {
		r.t.Fatalf("unexpected prefix: %q", prefix)
	}
	return authoritykv.SnapshotPage{
		Values: []authoritykv.Value{r.values[at]}, Revision: r.pin, More: at+1 < len(r.values),
	}, nil
}

func replayFixture(t *testing.T, revisions []int64) (*Store, *replayTestStore) {
	t.Helper()
	kv := &replayTestStore{Memory: authoritykv.NewMemory(), t: t, pin: 30}
	s, err := New(kv, "journal-paging")
	if err != nil {
		t.Fatal(err)
	}
	for i, revision := range revisions {
		cmd := commandKey(string(rune('a'+i)), "legacy")
		kv.values = append(kv.values, authoritykv.Value{
			Key: s.receiptKey(1, cmd.ID), Data: []byte(cmd.Digest), Revision: revision,
		})
	}
	slices.SortFunc(kv.values, func(a, b authoritykv.Value) int {
		return cmp.Compare(a.Key, b.Key)
	})
	return s, kv
}

func requireReplaySpoolEmpty(t *testing.T, root string) {
	t.Helper()
	dirs, err := os.ReadDir(root)
	if err != nil || len(dirs) != 0 {
		t.Fatalf("temporary journal entries = %v, err = %v", dirs, err)
	}
}

func TestPagedJournalReplaysCommitOrderAcrossMergePasses(t *testing.T) {
	s, kv := replayFixture(t, []int64{9, 2, 7, 4, 8, 3, 5, 6})
	private := entity.Component{Data: []byte{0, 255, 4}}
	for i := range kv.values {
		row := &kv.values[i]
		if row.Revision != 7 {
			continue
		}
		var err error
		row.Data, err = json.Marshal(JournalEntry{
			Entity: 1, ID: "c", Digest: string(row.Data), Outcome: Applied,
			Owner: "worker", Epoch: 2, Version: 3, ViewVersion: 1,
			Effect: &entity.Command{Target: 1, Kind: entity.SetComponent, Key: "secret", Component: private},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	observedRun := false
	pager := replayPager{SnapshotPager: kv, before: func(after string) error {
		if after == "" || observedRun {
			return nil
		}
		dirs, err := os.ReadDir(root)
		if err != nil || len(dirs) != 1 {
			t.Fatalf("spool directory = %v, %v", dirs, err)
		}
		info, err := dirs[0].Info()
		if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
			t.Fatalf("spool directory mode = %v, %v", info, err)
		}
		files, err := os.ReadDir(filepath.Join(root, dirs[0].Name()))
		if err != nil || len(files) != 1 {
			t.Fatalf("spool files = %v, %v", files, err)
		}
		info, err = files[0].Info()
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			t.Fatalf("spool file mode = %v, %v", info, err)
		}
		observedRun = true
		return nil
	}}
	var revisions []int64
	ctx := context.Background()
	last, err := s.replayPagedJournal(ctx, pager, s.prefix+"receipts/", 2, func(entry JournalEntry) error {
		if entry.Revision == 7 {
			if entry.Outcome != Applied || entry.Effect == nil || entry.Effect.Component.Public ||
				!slices.Equal(entry.Effect.Component.Data, private.Data) {
				t.Fatal("spool did not preserve the private component")
			}
		} else if entry.Outcome != Legacy {
			t.Fatalf("unexpected outcome: %v", entry.Outcome)
		}
		revisions = append(revisions, entry.Revision)
		return nil
	}, journalReplayOptions{pageSize: 1, fanIn: 2, tempRoot: root})
	if err != nil || !observedRun || kv.calls != 8 || last != 9 ||
		!slices.Equal(revisions, []int64{3, 4, 5, 6, 7, 8, 9}) {
		t.Fatalf("paged replay found %v, last=%d, reads=%d, spool=%v, err=%v", revisions, last, kv.calls, observedRun, err)
	}
	requireReplaySpoolEmpty(t, root)
}

func TestJournalDoesNotDeliverAnyReceiptAtDuplicateRevision(t *testing.T) {
	ctx := context.Background()
	t.Run("snapshot pages", func(t *testing.T) {
		s, kv := replayFixture(t, []int64{5, 8, 3, 7, 5})
		root := t.TempDir()
		run := func(after int64, visit func(JournalEntry) error) (int64, error) {
			return s.replayPagedJournal(ctx, kv, s.prefix+"receipts/", after, visit,
				journalReplayOptions{pageSize: 1, fanIn: 2, tempRoot: root})
		}
		assertReplayDuplicate(t, run, 3)
		requireReplaySpoolEmpty(t, root)
	})
	t.Run("memory", func(t *testing.T) {
		kv := authoritykv.NewMemory()
		s, err := New(kv, "journal-duplicate")
		if err != nil {
			t.Fatal(err)
		}
		write := func(ids ...string) int64 {
			var writes []authoritykv.Write
			for _, id := range ids {
				cmd := commandKey(id, "legacy digest")
				writes = append(writes, authoritykv.Write{Key: s.receiptKey(1, cmd.ID), Data: []byte(cmd.Digest)})
			}
			ok, revision, err := kv.TransactRevision(ctx, nil, writes)
			if !ok || err != nil {
				t.Fatalf("write receipts: %v, %v", ok, err)
			}
			return revision
		}
		first := write("z-first")
		write("b-duplicate", "a-duplicate")
		assertReplayDuplicate(t, func(after int64, visit func(JournalEntry) error) (int64, error) {
			return s.ReplayJournal(ctx, after, visit)
		}, first)
	})
}

func assertReplayDuplicate(t *testing.T, run func(int64, func(JournalEntry) error) (int64, error), first int64) {
	t.Helper()
	var deliveries []int64
	visit := func(entry JournalEntry) error {
		deliveries = append(deliveries, entry.Revision)
		return nil
	}
	last, err := run(0, visit)
	if !errors.Is(err, ErrJournalDuplicateRevision) || last != first || !slices.Equal(deliveries, []int64{first}) {
		t.Fatalf("ambiguous revision delivered: last=%d, visits=%v, err=%v", last, deliveries, err)
	}
	deliveries = nil
	last, err = run(last, visit)
	if !errors.Is(err, ErrJournalDuplicateRevision) || last != first || len(deliveries) != 0 {
		t.Fatalf("resume skipped ambiguous revision: last=%d, visits=%v, err=%v", last, deliveries, err)
	}
}

func TestPagedJournalCleansUpWithoutSkippingFailedEntries(t *testing.T) {
	t.Run("compacted snapshot", func(t *testing.T) {
		s, kv := replayFixture(t, []int64{8, 2, 5, 4})
		root := t.TempDir()
		pager := replayPager{SnapshotPager: kv, before: func(after string) error {
			if after != "" {
				return authoritykv.ErrSnapshotCompacted
			}
			return nil
		}}
		last, err := s.replayPagedJournal(context.Background(), pager, s.prefix+"receipts/", 1, func(entry JournalEntry) error {
			t.Fatalf("callback during incomplete snapshot: %+v", entry)
			return nil
		}, journalReplayOptions{pageSize: 1, fanIn: 2, tempRoot: root})
		if last != 1 || !errors.Is(err, authoritykv.ErrSnapshotCompacted) {
			t.Fatalf("incomplete scan advanced cursor: %d, %v", last, err)
		}
		requireReplaySpoolEmpty(t, root)
	})
	t.Run("missing promised continuation", func(t *testing.T) {
		s, kv := replayFixture(t, []int64{8, 2})
		root := t.TempDir()
		pager := replayPager{SnapshotPager: kv, before: func(after string) error {
			if after != "" {
				kv.values = nil
			}
			return nil
		}}
		last, err := s.replayPagedJournal(context.Background(), pager, s.prefix+"receipts/", 1, func(entry JournalEntry) error {
			t.Fatalf("callback during truncated snapshot: %+v", entry)
			return nil
		}, journalReplayOptions{pageSize: 1, fanIn: 2, tempRoot: root})
		if last != 1 || err == nil {
			t.Fatalf("truncated scan advanced cursor: %d, %v", last, err)
		}
		requireReplaySpoolEmpty(t, root)
	})
	t.Run("delivery error or cancellation", func(t *testing.T) {
		for _, cancelAfterDelivery := range []bool{false, true} {
			s, kv := replayFixture(t, []int64{8, 2, 5, 4})
			root := t.TempDir()
			ctx, cancel := context.WithCancel(context.Background())
			visitorErr := errors.New("delivery failed")
			expectedCursor, expectedErr := int64(2), visitorErr
			if cancelAfterDelivery {
				expectedCursor, expectedErr = 4, context.Canceled
			}
			var attempted []int64
			last, err := s.replayPagedJournal(ctx, kv, s.prefix+"receipts/", 0, func(entry JournalEntry) error {
				attempted = append(attempted, entry.Revision)
				if entry.Revision == 4 {
					if !cancelAfterDelivery {
						return visitorErr
					}
					cancel()
				}
				return nil
			}, journalReplayOptions{pageSize: 1, fanIn: 2, tempRoot: root})
			cancel()
			if last != expectedCursor || !errors.Is(err, expectedErr) || !slices.Equal(attempted, []int64{2, 4}) {
				t.Fatalf("invalid resume cursor: last=%d visits=%v err=%v", last, attempted, err)
			}
			requireReplaySpoolEmpty(t, root)
		}
	})
	t.Run("disk unavailable", func(t *testing.T) {
		s, kv := replayFixture(t, []int64{3, 2})
		root := t.TempDir()
		last, err := s.replayPagedJournal(context.Background(), kv, s.prefix+"receipts/", 1, func(entry JournalEntry) error {
			t.Fatalf("callback despite unavailable spool: %+v", entry)
			return nil
		}, journalReplayOptions{pageSize: 1, fanIn: 2, tempRoot: filepath.Join(root, "missing")})
		if last != 1 || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("spool failure = %d, %v", last, err)
		}
		requireReplaySpoolEmpty(t, root)
	})
}

func TestNativeJournalReadsStableSnapshotWhileNewReceiptCommits(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_JOURNAL_ETCD")
	if endpoint == "" {
		t.Skip("DWE_TEST_JOURNAL_ETCD points at an isolated native etcd")
	}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	namespace, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(kv, "native-journal-"+namespace)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	add := func(id string) int64 {
		t.Helper()
		key := commandKey(id, "native receipt")
		ok, revision, err := kv.TransactRevision(ctx, nil, []authoritykv.Write{{
			Key: s.receiptKey(1, key.ID), Data: []byte(key.Digest),
		}})
		if !ok || err != nil {
			t.Fatalf("commit native receipt %q: %v, %v", id, ok, err)
		}
		return revision
	}
	first := add("z-first-commit")
	add("b-second-commit")
	third := add("a-third-commit")
	lateName := "zz-late-commit"
	var late int64
	pager := replayPager{SnapshotPager: kv, before: func(after string) error {
		if after != "" && late == 0 {
			if s.receiptKey(1, lateName) <= after {
				t.Fatalf("concurrent write must be beyond current key cursor")
			}
			late = add(lateName)
		}
		return nil
	}}
	var ids []string
	collect := func(entry JournalEntry) error {
		ids = append(ids, entry.ID)
		return nil
	}
	tempRoot := t.TempDir()
	last, err := s.replayPagedJournal(ctx, pager, s.prefix+"receipts/", first, collect,
		journalReplayOptions{pageSize: 1, fanIn: 2, tempRoot: tempRoot})
	if err != nil || last != third || late <= third || !slices.Equal(ids, []string{"b-second-commit", "a-third-commit"}) {
		t.Fatalf("native snapshot replay = %v, last=%d, late=%d, err=%v", ids, last, late, err)
	}
	requireReplaySpoolEmpty(t, tempRoot)
	ids = nil
	last, err = s.ReplayJournal(ctx, last, collect)
	if err != nil || last != late || !slices.Equal(ids, []string{lateName}) {
		t.Fatalf("native snapshot resume = %v, last=%d, err=%v", ids, last, err)
	}
}
