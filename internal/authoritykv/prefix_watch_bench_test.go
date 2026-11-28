package authoritykv

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// BenchmarkNativeMarkerWatch compares two exact inventory proofs. The
// fixture advances both cases by one transaction containing five puts and
// two removals while preserving the same live prefix size.
func BenchmarkNativeMarkerWatch(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated etcd test process")
	}
	for _, size := range []int{1375, 13750} {
		for _, watch := range []bool{false, true} {
			method := "range"
			if watch {
				method = "watch"
			}
			b.Run(fmt.Sprintf("%d/%s", size, method), func(b *testing.B) {
				benchmarkNativeMarkerProof(b, endpoint, size, watch)
			})
		}
	}
}

func benchmarkNativeMarkerProof(b *testing.B, endpoint string, size int, streamed bool) {
	b.Helper()
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	store, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		b.Fatal(err)
	}
	scope := fmt.Sprintf("marker-bench/%d/", time.Now().UnixNano())
	prefix := scope + "work/"
	controls := []string{scope + "member", scope + "topology"}
	key := func(index int) string { return fmt.Sprintf("%s%x", prefix, index) }
	put := func(name string) Write { return Write{Key: name, Data: []byte{1}} }
	write := func(writes []Write) {
		applied, err := store.Transact(ctx, nil, writes)
		if err != nil || !applied {
			b.Fatalf("isolated fixture write applied=%t, %v", applied, err)
		}
	}
	write([]Write{put(controls[0]), put(controls[1])})
	for start := 1; start <= size; start += MaxReadBatch {
		writes := make([]Write, 0, MaxReadBatch)
		for id := start; id < start+MaxReadBatch && id <= size; id++ {
			writes = append(writes, put(key(id)))
		}
		write(writes)
	}
	initial, err := store.ReadProven(ctx, controls, ReadProof{})
	if err != nil {
		b.Fatal(err)
	}
	var watch PrefixWatch
	if streamed {
		watch, err = store.OpenPrefixWatch(ctx, prefix, PrefixWatchPosition{ClusterID: initial.Proof.ClusterID, Revision: initial.Revision})
		if err != nil {
			b.Fatal(err)
		}
		defer watch.Close()
	}
	cursor := initial.Revision
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		had, enters := size-1, size+1
		if i%2 != 0 {
			had, enters = enters, had
		}
		removedA, removedB := key(had), key(had+1)
		write([]Write{{Key: removedA, Delete: true}, {Key: removedB, Delete: true},
			put(key(enters)), put(key(enters + 1)), put(key(1)), put(key(2)), put(key(3))})
		b.StartTimer()
		if watch != nil {
			control, err := store.ReadProven(ctx, controls, ReadProof{})
			if err != nil || len(control.Values) != 2 || control.Proof.ClusterID != initial.Proof.ClusterID || control.Revision <= cursor {
				b.Fatalf("invalid linear proof: %+v, %v", control, err)
			}
			events, err := watch.Through(ctx, PrefixWatchPosition{ClusterID: control.Proof.ClusterID, Revision: control.Revision})
			if err != nil || len(events) != 7 {
				b.Fatalf("invalid stream evidence: %+v, %v", events, err)
			}
			var deleted int
			for _, event := range events {
				if event.Value.Revision != control.Revision {
					b.Fatalf("unexpected event revision: %+v", event)
				}
				if event.Deleted && (event.Value.Key == removedA || event.Value.Key == removedB) {
					deleted++
				}
			}
			if deleted != 2 {
				b.Fatalf("incomplete watch removals: %+v", events)
			}
			cursor = control.Revision
		} else {
			exact := append(append([]string(nil), controls...), removedA, removedB)
			delta, err := store.ListPrefixChanges(ctx, prefix, cursor, 512, exact)
			if err != nil || delta.Revision <= cursor || delta.Total != int64(size) ||
				len(delta.Changes) != 5 || len(delta.Exact) != 2 {
				b.Fatalf("invalid range evidence: %+v, %v", delta, err)
			}
			cursor = delta.Revision
		}
		b.StopTimer()
	}
}
