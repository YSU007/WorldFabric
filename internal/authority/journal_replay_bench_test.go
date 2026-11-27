package authority

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

type countedJournalPager struct {
	*authoritykv.Etcd
	pages int
}

func (p *countedJournalPager) ReadSnapshotPage(ctx context.Context, prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
	p.pages++
	return p.Etcd.ReadSnapshotPage(ctx, prefix, after, revision, limit)
}

// BenchmarkNativeJournalReplay measures replay after fixture writes have finished.
// DWE_TEST_JOURNAL_ETCD must point to an isolated native etcd.
func BenchmarkNativeJournalReplay(b *testing.B) {
	endpoint := os.Getenv("DWE_TEST_JOURNAL_ETCD")
	if endpoint == "" {
		b.Skip("DWE_TEST_JOURNAL_ETCD points at an isolated native etcd")
	}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		b.Fatal(err)
	}
	pager := &countedJournalPager{Etcd: kv}
	namespace, err := newFence()
	if err != nil {
		b.Fatal(err)
	}
	store, err := New(pager, "bench-journal-"+namespace)
	if err != nil {
		b.Fatal(err)
	}
	const records, tail = 8192, 128
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	command := commandKey("receipt", "legacy benchmark value")
	var revisions [records]int64
	for index := range revisions {
		// All hexadecimal entity IDs have the same width. Their key order
		// reverses commit order, so the visitor must cross merge-run boundaries.
		entityID := foundation.EntityID(0x100000 + records - index - 1)
		ok, revision, err := kv.TransactRevision(ctx, nil, []authoritykv.Write{{
			Key: store.receiptKey(entityID, command.ID), Data: []byte(command.Digest),
		}})
		if err != nil || !ok {
			b.Fatalf("write record %d: applied=%v err=%v", index, ok, err)
		}
		revisions[index] = revision
	}
	for _, scenario := range []struct {
		name  string
		start int
	}{{"full", 0}, {"tail", records - tail}} {
		b.Run(scenario.name, func(b *testing.B) {
			var after int64
			if scenario.start > 0 {
				after = revisions[scenario.start-1]
			}
			pager.pages = 0
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				index := scenario.start
				last, err := store.ReplayJournal(context.Background(), after, func(entry JournalEntry) error {
					expectID := foundation.EntityID(0x100000 + records - index - 1)
					if index >= records || entry.Revision != revisions[index] || entry.Entity != expectID ||
						entry.ID != command.ID || entry.Outcome != Legacy {
						return fmt.Errorf("unexpected receipt at index %d: %+v", index, entry)
					}
					index++
					return nil
				})
				if err != nil || index != records || last != revisions[records-1] {
					b.Fatalf("replay from %d: delivered=%d last=%d err=%v", after, index-scenario.start, last, err)
				}
			}
			b.ReportMetric(float64(pager.pages)/float64(b.N), "pages/op")
			b.ReportMetric(float64(records-scenario.start), "receipts/op")
		})
	}
}
