package authoritykv

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"
)

// BenchmarkNativeRowCAS compares settlement only. An exact snapshot, an
// optional intervening write, and final-state readback are outside the timer.
// Both arms run against the same loopback endpoint and use the same key,
// payload, shared-fence, and conflicting-row plan.
func BenchmarkNativeRowCAS(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("set DWE_BENCH_ETCD to an isolated native etcd client endpoint")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback() || u.Port() == "" ||
		u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		b.Fatal("DWE_BENCH_ETCD must be one HTTP loopback IP and port")
	}
	for _, width := range []int{37, MaxRowCAS} {
		b.Run(fmt.Sprintf("rows%d", width), func(b *testing.B) {
			for _, scenario := range []string{"fresh", "one-stale"} {
				b.Run(scenario, func(b *testing.B) {
					for _, mode := range []string{"flat-split", "row-cas"} {
						b.Run(mode, func(b *testing.B) {
							staleIndex := -1
							if scenario == "one-stale" {
								staleIndex = width / 3
							}
							benchmarkNativeRowCAS(b, endpoint, width, staleIndex, mode == "row-cas")
						})
					}
				})
			}
		})
	}
}

type rowBenchTraffic struct {
	ranges, txns int
}

type rowBenchTransport struct {
	transport http.RoundTripper
	traffic   rowBenchTraffic
}

func (m *rowBenchTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	switch request.URL.Path {
	case txnPath:
		m.traffic.txns++
	case rangePath:
		m.traffic.ranges++
	}
	return m.transport.RoundTrip(request)
}

func benchmarkNativeRowCAS(b *testing.B, endpoint string, width, staleIndex int, nested bool) {
	b.Helper()
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		b.Fatal(err)
	}
	prefix := fmt.Sprintf("row-cas-bench/%x/", suffix)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	counted := &rowBenchTransport{transport: transport}
	etcd, err := NewEtcd([]string{endpoint}, &http.Client{Transport: counted})
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]string, 2+width)
	keys[0], keys[1] = prefix+"member", prefix+"topology"
	for i := range width {
		keys[i+2] = fmt.Sprintf("%srecords/%03d", prefix, i)
	}
	seed := make([]Write, len(keys))
	for i, key := range keys {
		seed[i] = Write{Key: key, Data: rowBenchPayload("initial", 0, i)}
	}
	seed[0].Data = seed[0].Data[:128]  // Member control record.
	seed[1].Data = seed[1].Data[:1024] // Multi-cell topology control record.
	commitRowBenchFixture(b, ctx, etcd, nil, seed)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for i, key := range keys {
			seed[i] = Write{Key: key, Delete: true}
		}
		if ok, err := etcd.Transact(cleanup, nil, seed); !ok || err != nil {
			b.Errorf("clean up isolated benchmark prefix: committed=%t err=%v", ok, err)
		}
	}()

	plans := make([]RowCAS, width)
	ack := make([]int64, width)
	wantSplits, wantTxns, wantRanges := 0, 1, 0
	if staleIndex >= 0 && !nested {
		wantSplits = rowBenchStaleDepth(width, staleIndex)
		// Each failed node visits two children except the leaf. Matching
		// the Worker, every false CAS rechecks both outer fences.
		wantTxns = 2*wantSplits + 1
		wantRanges = 2 * (wantSplits + 1)
	}
	var staleRevision int64
	var staleData []byte
	var totalWrites, totalSplits int
	var totalTraffic rowBenchTraffic
	b.ReportAllocs()
	b.ResetTimer()
	for round := range b.N {
		snapshot := readRowBenchSnapshot(b, ctx, etcd, keys)
		fences := [2]Check{{Key: keys[0], Revision: snapshot[0].Revision}, {Key: keys[1], Revision: snapshot[1].Revision}}
		for i, value := range snapshot[2:] {
			plans[i] = RowCAS{Key: value.Key, Revision: value.Revision, Data: rowBenchPayload("motion", round, i)}
		}
		if staleIndex >= 0 {
			stale := plans[staleIndex]
			staleData = rowBenchPayload("intervening", round, staleIndex)
			staleRevision = commitRowBenchFixture(b, ctx, etcd,
				[]Check{{Key: stale.Key, Revision: stale.Revision}},
				[]Write{{Key: stale.Key, Data: staleData}},
			)
		}
		clear(ack)
		before := counted.traffic
		b.StartTimer()
		splits := 0
		if nested {
			var result RowCASResult
			result, err = etcd.CompareAndPutRows(ctx, fences, plans)
			if err == nil && result.FencesMatched && len(result.Applied) == width && result.Revision > 0 {
				for i, applied := range result.Applied {
					if applied {
						ack[i] = result.Revision
					}
				}
			}
		} else {
			splits, err = settleRowBenchFlat(ctx, etcd, fences, plans, ack)
		}
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		txns := counted.traffic.txns - before.txns
		ranges := counted.traffic.ranges - before.ranges
		if splits != wantSplits || txns != wantTxns || ranges != wantRanges {
			b.Fatalf("round=%d splits=%d txn HTTP=%d range HTTP=%d, want %d/%d/%d", round, splits, txns, ranges, wantSplits, wantTxns, wantRanges)
		}
		totalSplits += splits
		totalTraffic.txns += txns
		totalTraffic.ranges += ranges
		current := readRowBenchSnapshot(b, ctx, etcd, keys)
		for i, fence := range fences {
			if current[i].Revision != fence.Revision || !bytes.Equal(current[i].Data, snapshot[i].Data) {
				b.Fatalf("round=%d shared fence %q changed", round, fence.Key)
			}
		}
		for i, value := range current[2:] {
			wantData, wantRevision := plans[i].Data, ack[i]
			if i == staleIndex {
				if ack[i] != 0 {
					b.Fatalf("round=%d acknowledged stale row %q", round, value.Key)
				}
				wantData, wantRevision = staleData, staleRevision
			} else {
				if ack[i] <= plans[i].Revision {
					b.Fatalf("round=%d no new acknowledged revision for %q", round, value.Key)
				}
				totalWrites++
			}
			if value.Revision != wantRevision || !bytes.Equal(value.Data, wantData) {
				b.Fatalf("round=%d incorrect persisted row %q revision=%d want=%d", round, value.Key, value.Revision, wantRevision)
			}
		}
	}
	b.ReportMetric(float64(totalWrites)/float64(b.N), "motion_rows/op")
	b.ReportMetric(float64(totalSplits)/float64(b.N), "splits/op")
	b.ReportMetric(float64(totalTraffic.txns)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(totalTraffic.ranges)/float64(b.N), "range_http/op")
}

func settleRowBenchFlat(ctx context.Context, etcd *Etcd, fences [2]Check, rows []RowCAS, revisions []int64) (int, error) {
	checks := make([]Check, 2, len(rows)+2)
	copy(checks, fences[:])
	writes := make([]Write, 0, len(rows))
	for _, row := range rows {
		checks = append(checks, Check{Key: row.Key, Revision: row.Revision})
		writes = append(writes, Write{Key: row.Key, Data: row.Data})
	}
	ok, revision, err := etcd.TransactRevision(ctx, checks, writes)
	if err != nil {
		return 0, err
	}
	if ok {
		for i := range revisions {
			revisions[i] = revision
		}
		return 0, nil
	}
	for _, fence := range fences {
		live, found, err := etcd.Get(ctx, fence.Key)
		if err != nil {
			return 0, err
		}
		if !found || live.Revision != fence.Revision {
			return 0, fmt.Errorf("fixture lost shared fence %q", fence.Key)
		}
	}
	if len(rows) == 1 {
		return 0, nil // Known row conflict, leave it untouched.
	}
	mid := len(rows) / 2
	left, err := settleRowBenchFlat(ctx, etcd, fences, rows[:mid], revisions[:mid])
	if err != nil {
		return 0, err
	}
	right, err := settleRowBenchFlat(ctx, etcd, fences, rows[mid:], revisions[mid:])
	return 1 + left + right, err
}

func rowBenchStaleDepth(width, index int) int {
	depth := 0
	for width > 1 {
		mid := width / 2
		if index < mid {
			width = mid
		} else {
			index -= mid
			width -= mid
		}
		depth++
	}
	return depth
}

func rowBenchPayload(operation string, round, row int) []byte {
	// Approximately the canonical row size of the earlier mixed read/CAS
	// benchmark with private state. Identity and version differ by write.
	data := make([]byte, 1536)
	copy(data, fmt.Sprintf("%s round=%012d row=%03d", operation, round, row))
	for i, b := range data {
		if b == 0 {
			data[i] = 'v'
		}
	}
	return data
}

func commitRowBenchFixture(b *testing.B, ctx context.Context, etcd *Etcd, checks []Check, writes []Write) int64 {
	b.Helper()
	ok, revision, err := etcd.TransactRevision(ctx, checks, writes)
	if !ok || revision <= 0 || err != nil {
		b.Fatalf("fixture commit ok=%t revision=%d err=%v", ok, revision, err)
	}
	return revision
}

func readRowBenchSnapshot(b *testing.B, ctx context.Context, etcd *Etcd, keys []string) []Value {
	b.Helper()
	rows, err := etcd.GetMany(ctx, keys)
	if err != nil || len(rows) != len(keys) {
		b.Fatalf("fixture exact snapshot rows=%d want=%d err=%v", len(rows), len(keys), err)
	}
	for i, value := range rows {
		if value.Key != keys[i] || value.Revision <= 0 {
			b.Fatalf("fixture snapshot bad row %q at revision %d", value.Key, value.Revision)
		}
	}
	return rows
}
