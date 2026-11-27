package authoritykv

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"
)

type hintedReadBytes struct {
	http.RoundTripper
	request, response, calls int64
}

func (t *hintedReadBytes) RoundTrip(request *http.Request) (*http.Response, error) {
	t.calls++
	t.request += request.ContentLength
	reply, err := t.RoundTripper.RoundTrip(request)
	if err == nil {
		reply.Body = hintedResponseBody{ReadCloser: reply.Body, count: &t.response}
	}
	return reply, err
}

type hintedResponseBody struct {
	io.ReadCloser
	count *int64
}

func (body hintedResponseBody) Read(dst []byte) (int, error) {
	n, err := body.ReadCloser.Read(dst)
	*body.count += int64(n)
	return n, err
}

// With DWE_BENCH_ETCD set to the leader of a dedicated native fixture, compare
// current fused reads and revision hints after acknowledging 37 motion rows.
func BenchmarkNativeRevisionHintedExact(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at the leader of an isolated fixture")
	}
	for _, test := range []struct {
		name    string
		changed bool
		hinted  bool
	}{
		{name: "stable37/full"},
		{name: "stable37/hinted", hinted: true},
		{name: "one-newer37/full", changed: true},
		{name: "one-newer37/hinted", changed: true, hinted: true},
	} {
		b.Run(test.name, func(b *testing.B) { benchmarkHintedExact(b, endpoint, test.changed, test.hinted) })
	}
}

func benchmarkHintedExact(b *testing.B, endpoint string, changed, hinted bool) {
	b.Helper()
	b.StopTimer()
	const (
		markers = 512
		hot     = 37
		rowSize = 1180
		page    = 1024
	)
	scope := fmt.Sprintf("revision-exact/%d/", time.Now().UnixNano())
	prefix := scope + "work/"
	transport := &hintedReadBytes{RoundTripper: http.DefaultTransport}
	kv, err := NewEtcd([]string{endpoint}, &http.Client{Transport: transport})
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	controlKeys := []string{scope + "member", scope + "topology"}
	keys := make([]string, hot+len(controlKeys))
	hints := make([]ExactRevisionHint, len(keys))
	writes := make([]Write, 0, markers+len(keys))
	for i := range markers {
		writes = append(writes, Write{Key: fmt.Sprintf("%s%016x", prefix, i+1), Data: []byte{1}})
	}
	for i := range hot {
		keys[i] = fmt.Sprintf("%srecords/%016x", scope, i+1)
		writes = append(writes, Write{Key: keys[i], Data: bytes.Repeat([]byte{'0'}, rowSize)})
	}
	copy(keys[hot:], controlKeys)
	for _, key := range controlKeys {
		writes = append(writes, Write{Key: key, Data: []byte("observed-control")})
	}
	for i, key := range keys {
		hints[i].Key = key
	}
	b.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for start := 0; start < len(writes); start += 64 {
			var batch []Write
			for _, row := range writes[start:min(start+64, len(writes))] {
				batch = append(batch, Write{Key: row.Key, Delete: true})
			}
			if ok, err := kv.Transact(cleanup, nil, batch); err != nil || !ok {
				b.Errorf("delete benchmark fixture: %t %v", ok, err)
			}
		}
	})
	for start := 0; start < len(writes); start += 64 {
		if ok, err := kv.Transact(ctx, nil, writes[start:min(start+64, len(writes))]); err != nil || !ok {
			b.Fatalf("prepare benchmark fixture: %t %v", ok, err)
		}
	}

	positions := make([]byte, rowSize)
	motion := make([]Write, hot)
	for i, key := range keys[:hot] {
		motion[i] = Write{Key: key, Data: positions}
	}
	_, initial, _, err := kv.ListWithExact(ctx, prefix, page, keys)
	if err != nil || len(initial) != len(keys) {
		b.Fatalf("read initial benchmark rows: %d %v", len(initial), err)
	}
	checks := make([]Check, len(keys))
	for i, row := range initial {
		checks[i] = Check{Key: row.Key, Revision: row.Revision}
	}
	var requests, replies int64
	b.ReportAllocs()
	b.ResetTimer()
	for step := range b.N {
		binary.LittleEndian.PutUint64(positions, uint64(step+1))
		ok, ack, err := kv.TransactRevision(ctx, checks, motion)
		if err != nil || !ok || ack <= checks[0].Revision {
			b.Fatalf("advance motion at step %d: %t %d %v", step, ok, ack, err)
		}
		for i := range hot {
			hints[i].Revision, checks[i].Revision = ack, ack
		}
		changedRevision := int64(0)
		if changed {
			// A guarded command committed after the acknowledged motion
			// revision for one row. Keep the original hint for that row.
			next := bytes.Clone(positions)
			next[8] = 1
			ok, changedRevision, err = kv.TransactRevision(ctx, checks[:1], []Write{{Key: keys[0], Data: next}})
			if !ok || err != nil || changedRevision <= ack {
				b.Fatalf("change one row at step %d: %t %d %v", step, ok, changedRevision, err)
			}
			checks[0].Revision = changedRevision
		}

		beforeCalls, beforeRequest, beforeReply := transport.calls, transport.request, transport.response
		b.StartTimer()
		var observed RevisionExactSnapshot
		if hinted {
			observed, err = kv.ListWithRevisionHints(ctx, prefix, page, hints)
		} else {
			observed.Prefix, observed.Rows, observed.Revision, err = kv.ListWithExact(ctx, prefix, page, keys)
		}
		b.StopTimer()
		if err != nil || len(observed.Prefix) != markers || observed.Revision < max(ack, changedRevision) ||
			observed.UsedHints != hinted || transport.calls != beforeCalls+1 {
			b.Fatalf("incomplete sample at step %d: %+v %v", step, observed, err)
		}
		wantCached := 0
		if hinted {
			wantCached = hot
			if changed {
				wantCached--
			}
		}
		if len(observed.Unchanged) != wantCached || len(observed.Rows) != len(keys)-wantCached {
			b.Fatalf("step %d: unchanged=%d values=%d want %d/%d", step,
				len(observed.Unchanged), len(observed.Rows), wantCached, len(keys)-wantCached)
		}
		for _, checked := range observed.Unchanged {
			if checked.Revision != ack || (changed && checked.Key == keys[0]) {
				b.Fatalf("step %d reused a changed value: %+v", step, checked)
			}
		}
		for i, row := range observed.Rows {
			expectedKey := keys[i]
			if hinted && !(changed && i == 0) {
				index := i
				if changed {
					index--
				}
				expectedKey = controlKeys[index]
			}
			if row.Key != expectedKey || (row.Key == keys[0] && row.Revision != checks[0].Revision) {
				b.Fatalf("step %d lost exact value %d: %+v", step, i, row)
			}
			if row.Key == keys[0] && changed && (len(row.Data) != rowSize || row.Data[8] != 1) {
				b.Fatalf("step %d lost newer bytes", step)
			}
		}
		requests += transport.request - beforeRequest
		replies += transport.response - beforeReply
	}
	b.ReportMetric(float64(requests)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(replies)/float64(b.N), "response_B/op")
	b.ReportMetric(1, "txn_http/op")
}
