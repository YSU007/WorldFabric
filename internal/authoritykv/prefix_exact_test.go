package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
)

func testMixedReadReply() readTxnResponse {
	reply := readTxnResponse{Header: responseHeader{Revision: 7}, Succeeded: true}
	for _, rows := range [][]wireValue{
		{
			{Key: []byte("p/a"), Data: []byte{1}, Revision: 2},
			{Key: []byte("p/b"), Data: []byte{2}, Revision: 7},
		},
		{{Key: []byte("z"), Data: []byte("current"), Revision: 7, LeaseID: 5}},
		nil,
		{{Key: []byte("a"), Data: []byte("early"), Revision: 4}},
	} {
		reply.Responses = append(reply.Responses, wireReadResult{Range: &rangeResponse{Values: rows}})
	}
	return reply
}

func mixedHTTPReply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

func TestEtcdListWithExactUsesOneUnconditionalRead(t *testing.T) {
	ctx := context.Background()
	keys := []string{"z", "missing", "a"}
	calls := 0
	transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
		calls++
		var request struct {
			Compare []wireCompare `json:"compare"`
			Success []struct {
				Range *struct {
					rangeRequest
					Serializable bool `json:"serializable"`
				} `json:"request_range"`
				Put    *putRequest   `json:"request_put"`
				Delete *rangeRequest `json:"request_delete_range"`
			} `json:"success"`
			Failure []wireOperation `json:"failure"`
		}
		if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		if req.Method != http.MethodPost || req.URL.Path != txnPath || len(request.Compare)+len(request.Failure) != 0 ||
			len(request.Success) != 1+len(keys) || req.GetBody != nil {
			t.Fatalf("not one unconditional read transaction: %v %+v", req, request)
		}
		wantKeys := append([]string{"p/"}, keys...)
		for i, operation := range request.Success {
			wantEnd, wantLimit := "", 0
			if i == 0 {
				wantEnd, wantLimit = "p0", 2
			}
			r := operation.Range
			if operation.Put != nil || operation.Delete != nil || r == nil || r.Serializable || r.Revision != 0 ||
				r.MinModRevision != 0 || r.Order != "" || string(r.Key) != wantKeys[i] ||
				string(r.End) != wantEnd || r.Limit != wantLimit {
				t.Fatalf("unexpected read operation %d: %+v", i, operation)
			}
		}
		reply := testMixedReadReply()
		reply.Responses[0].Range.Header.Revision = 7
		raw, err := json.Marshal(reply)
		if err != nil {
			t.Fatal(err)
		}
		return mixedHTTPReply(http.StatusOK, string(raw)), nil
	})
	kv, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	prefix, exact, rev, err := kv.ListWithExact(ctx, "p/", 2, keys)
	if err != nil || calls != 1 || rev != 7 || len(prefix) != 2 || len(exact) != 2 ||
		prefix[0].Key != "p/a" || prefix[1].Key != "p/b" || exact[0].Key != "z" || exact[1].Key != "a" ||
		exact[0].LeaseID != 5 || string(exact[0].Data) != "current" || exact[1].Revision != 4 {
		t.Fatalf("mixed read calls=%d revision=%d prefix=%+v exact=%+v err=%v", calls, rev, prefix, exact, err)
	}
}

func TestEtcdListWithExactReadLimitsDoNotReturnPartialResultsOrRetry(t *testing.T) {
	for _, tc := range []struct {
		name string
		res  func() *http.Response
		want error
	}{
		{
			name: "more", want: ErrReadLimit,
			res: func() *http.Response {
				reply := testMixedReadReply()
				reply.Responses[0].Range.More = true
				raw, _ := json.Marshal(reply)
				return mixedHTTPReply(http.StatusOK, string(raw))
			},
		},
		{
			name: "response budget", want: ErrReadLimit,
			res: func() *http.Response { return &http.Response{StatusCode: http.StatusOK, Body: rangeOverLimitBody{}} },
		},
		{
			name: "backend op limit", want: ErrTransactionLimit,
			res: func() *http.Response {
				return mixedHTTPReply(http.StatusBadRequest, `{"code":3,"message":"etcdserver: too many operations in txn request"}`)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			transport := scriptedEtcdRange(func(*http.Request) (*http.Response, error) {
				calls++
				return tc.res(), nil
			})
			kv, err := NewEtcd([]string{"http://127.0.0.1:1", "http://127.0.0.1:2"}, &http.Client{Transport: transport})
			if err != nil {
				t.Fatal(err)
			}
			prefix, exact, rev, err := kv.ListWithExact(context.Background(), "p/", 2, []string{"z", "missing", "a"})
			if !errors.Is(err, tc.want) || errors.Is(err, ErrResultUnknown) ||
				calls != 1 || prefix != nil || exact != nil || rev != 0 {
				t.Fatalf("partial, retried or wrong limit: calls=%d prefix=%+v exact=%+v rev=%d err=%v", calls, prefix, exact, rev, err)
			}
		})
	}
}

func TestEtcdListWithExactRetriesMalformedReadOnlyResponses(t *testing.T) {
	valid, err := json.Marshal(testMixedReadReply())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*readTxnResponse)
	}{
		{name: "unsuccessful", change: func(r *readTxnResponse) { r.Succeeded = false }},
		{name: "absent horizon", change: func(r *readTxnResponse) { r.Header.Revision = 0 }},
		{name: "missing operation", change: func(r *readTxnResponse) { r.Responses = r.Responses[:3] }},
		{name: "nil prefix operation", change: func(r *readTxnResponse) { r.Responses[0].Range = nil }},
		{name: "out of prefix", change: func(r *readTxnResponse) { r.Responses[0].Range.Values[0].Key = []byte("q/a") }},
		{name: "duplicate prefix", change: func(r *readTxnResponse) { r.Responses[0].Range.Values[1].Key = []byte("p/a") }},
		{name: "unordered prefix", change: func(r *readTxnResponse) { r.Responses[0].Range.Values[1].Key = []byte("p/0") }},
		{name: "revision beyond horizon", change: func(r *readTxnResponse) { r.Responses[0].Range.Values[1].Revision = 8 }},
		{name: "unexpected exact key", change: func(r *readTxnResponse) { r.Responses[1].Range.Values[0].Key = []byte("x") }},
		{name: "unrevisioned exact row", change: func(r *readTxnResponse) { r.Responses[1].Range.Values[0].Revision = 0 }},
		{name: "unexpected exact continuation", change: func(r *readTxnResponse) { r.Responses[1].Range.More = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := testMixedReadReply()
			tc.change(&reply)
			bad, err := json.Marshal(reply)
			if err != nil {
				t.Fatal(err)
			}
			for _, recover := range []bool{false, true} {
				var hosts []string
				transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
					hosts = append(hosts, req.URL.Host)
					if len(hosts) == 2 && recover {
						return mixedHTTPReply(http.StatusOK, string(valid)), nil
					}
					return mixedHTTPReply(http.StatusOK, string(bad)), nil
				})
				kv, err := NewEtcd([]string{"http://127.0.0.1:1", "http://127.0.0.1:2"}, &http.Client{Transport: transport})
				if err != nil {
					t.Fatal(err)
				}
				prefix, exact, rev, err := kv.ListWithExact(context.Background(), "p/", 2, []string{"z", "missing", "a"})
				if !slices.Equal(hosts, []string{"127.0.0.1:1", "127.0.0.1:2"}) {
					t.Fatalf("malformed read did not consume the same read-only endpoint fallback: %v", hosts)
				}
				if recover {
					if len(prefix) != 2 || len(exact) != 2 || rev != 7 || err != nil {
						t.Fatalf("read fallback did not return the alternate snapshot: %+v %+v %d %v", prefix, exact, rev, err)
					}
				} else if prefix != nil || exact != nil || rev != 0 || !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrReadLimit) {
					t.Fatalf("malformed reads returned partial results or a capacity signal: %+v %+v %d %v", prefix, exact, rev, err)
				}
			}
		})
	}
}

func TestPrefixExactReadCountsRangeAgainstTransactionLimit(t *testing.T) {
	keys := make([]string, MaxReadBatch)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%03d", i)
	}
	calls := 0
	transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
		calls++
		var request txnRequest
		if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		if len(request.Success) != MaxReadBatch {
			t.Fatalf("transaction operations = %d, want %d", len(request.Success), MaxReadBatch)
		}
		reply := readTxnResponse{Header: responseHeader{Revision: 3}, Succeeded: true, Responses: make([]wireReadResult, len(request.Success))}
		for i := range reply.Responses {
			reply.Responses[i].Range = &rangeResponse{}
		}
		raw, err := json.Marshal(reply)
		if err != nil {
			t.Fatal(err)
		}
		return mixedHTTPReply(http.StatusOK, string(raw)), nil
	})
	native, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range []PrefixExactStore{native, NewMemory()} {
		for _, tc := range []struct {
			limit int
			keys  []string
		}{
			{limit: 0}, {limit: maxRangePageSize + 1}, {limit: 1, keys: keys},
			{limit: 1, keys: []string{"key", "key"}}, {limit: 1, keys: []string{""}},
		} {
			prefix, exact, rev, err := kv.ListWithExact(context.Background(), "p/", tc.limit, tc.keys)
			if prefix != nil || exact != nil || rev != 0 || !errors.Is(err, ErrInvalid) {
				t.Fatalf("%T accepted invalid input: %+v %+v %d %v", kv, prefix, exact, rev, err)
			}
		}
		prefix, exact, _, err := kv.ListWithExact(context.Background(), "p/", 1, keys[:MaxReadBatch-1])
		if len(prefix) != 0 || len(exact) != 0 || err != nil {
			t.Fatalf("%T rejected max-size read: %+v %+v %v", kv, prefix, exact, err)
		}
	}
	if calls != 1 {
		t.Fatalf("invalid inputs sent native requests: %d", calls)
	}
}

func TestMemoryListWithExactSnapshotOrderAndIsolation(t *testing.T) {
	ctx := context.Background()
	kv := NewMemory()
	updates := []Write{{Key: "p/z", Data: []byte("z")}, {Key: "p/a", Data: []byte("a")}, {Key: "exact", Data: []byte("v")}}
	_, revision, err := kv.TransactRevision(ctx, nil, updates)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"exact", "missing", "p/a"}
	prefix, exact, rev, err := kv.ListWithExact(ctx, "p/", 2, keys)
	if err != nil || revision != rev || len(prefix) != 2 || len(exact) != 2 ||
		prefix[0].Key != "p/a" || prefix[1].Key != "p/z" || exact[0].Key != "exact" || exact[1].Key != "p/a" {
		t.Fatalf("mixed read: %+v %+v revision=%d err=%v", prefix, exact, rev, err)
	}
	prefix[0].Data[0] = 'X'
	if string(exact[1].Data) != "a" {
		t.Fatal("prefix and exact values alias")
	}
	prefix, exact, rev, err = kv.ListWithExact(ctx, "p/", 1, keys)
	if !errors.Is(err, ErrReadLimit) || prefix != nil || exact != nil || rev != 0 {
		t.Fatalf("limit returned partial results: %+v %+v %d %v", prefix, exact, rev, err)
	}
	prefix, exact, rev, err = kv.ListWithExact(ctx, "", 3, nil)
	if err != nil || revision != rev || len(prefix) != 3 || len(exact) != 0 || string(prefix[1].Data) != "a" {
		t.Fatalf("empty exact and full prefix read: %+v %+v %d %v", prefix, exact, rev, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	prefix, exact, rev, err = kv.ListWithExact(cancelled, "p/", 2, keys)
	if !errors.Is(err, context.Canceled) || prefix != nil || exact != nil || rev != 0 {
		t.Fatalf("canceled request returned partial results: %+v %+v %d %v", prefix, exact, rev, err)
	}
}

func TestMemoryListWithExactUsesTheSameRevisionDuringWrites(t *testing.T) {
	ctx := context.Background()
	kv := NewMemory()
	write := func(i int) error {
		value := []byte(fmt.Sprint(i))
		_, _, err := kv.TransactRevision(ctx, nil, []Write{{Key: "p/a", Data: value}, {Key: "exact", Data: value}})
		return err
	}
	if err := write(0); err != nil {
		t.Fatal(err)
	}
	var concurrent sync.WaitGroup
	concurrent.Add(1)
	defer concurrent.Wait()
	go func() {
		defer concurrent.Done()
		for i := range 100 {
			if err := write(i); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for range 100 {
		prefix, exact, rev, err := kv.ListWithExact(ctx, "p/", 1, []string{"exact"})
		if err != nil || len(prefix) != 1 || len(exact) != 1 || prefix[0].Revision != rev || exact[0].Revision != rev ||
			string(prefix[0].Data) != string(exact[0].Data) {
			t.Fatalf("mixed read crossed revisions: %+v %+v %d %v", prefix, exact, rev, err)
		}
	}
}
