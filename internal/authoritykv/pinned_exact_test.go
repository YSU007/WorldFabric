package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestEtcdPinnedExactReadKeepsOneHistoricalRevision(t *testing.T) {
	const revision = 12
	keys := []string{"entity/b", "entity/absent", "entity/a"}
	calls := 0
	transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
		calls++
		var request txnRequest
		if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		if req.URL.Path != txnPath || len(request.Compare) != 0 || len(request.Failure) != 0 ||
			len(request.Success) != len(keys) || req.GetBody != nil {
			t.Fatalf("unexpected transaction request: %+v", request)
		}
		for i, operation := range request.Success {
			want := &rangeRequest{Key: []byte(keys[i]), Revision: revision}
			if !reflect.DeepEqual(operation, wireOperation{Range: want}) {
				t.Fatalf("range %d did not pin revision %d: %+v", i, revision, operation)
			}
		}
		ops := []revisionExactOperation{
			hintedRangeFixture(1, wireValue{Key: []byte(keys[0]), Data: []byte("prior"), Revision: revision, LeaseID: 9}),
			hintedRangeFixture(0),
			hintedRangeFixture(1, wireValue{Key: []byte(keys[2]), Data: []byte("older"), Revision: 3}),
		}
		ops[0].Range.Header.Revision = 15
		ops[1].Range.Header.Revision = revision
		raw, err := json.Marshal(map[string]any{
			"header": responseHeader{Revision: 15}, "succeeded": true, "responses": ops,
		})
		if err != nil {
			t.Fatal(err)
		}
		return mixedHTTPReply(http.StatusOK, string(raw)), nil
	})
	kv, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	got, err := kv.GetManyAtRevision(context.Background(), keys, revision)
	want := []Value{
		{Key: keys[0], Data: []byte("prior"), Revision: revision, LeaseID: 9},
		{Key: keys[2], Data: []byte("older"), Revision: 3},
	}
	if err != nil || calls != 1 || !reflect.DeepEqual(got, want) {
		t.Fatalf("pinned read = %+v, %d calls, %v, want %+v", got, calls, err, want)
	}
}

func TestEtcdPinnedExactReadRejectsPartialOrInvalidEvidence(t *testing.T) {
	const revision = 12
	keys := []string{"a", "b"}
	for _, tc := range []struct {
		name   string
		mutate func(*responseHeader, *bool, *[]revisionExactOperation)
	}{
		{"regressed head", func(header *responseHeader, _ *bool, _ *[]revisionExactOperation) {
			header.Revision = revision - 1
		}},
		{"false transaction", func(_ *responseHeader, succeeded *bool, _ *[]revisionExactOperation) {
			*succeeded = false
		}},
		{"missing range operation", func(_ *responseHeader, _ *bool, ops *[]revisionExactOperation) {
			*ops = (*ops)[:1]
		}},
		{"contradictory absence", func(_ *responseHeader, _ *bool, ops *[]revisionExactOperation) {
			(*ops)[1] = hintedRangeFixture(1)
		}},
		{"partial page", func(_ *responseHeader, _ *bool, ops *[]revisionExactOperation) {
			(*ops)[1].Range.More = true
		}},
		{"later row", func(_ *responseHeader, _ *bool, ops *[]revisionExactOperation) {
			(*ops)[1].Range.Values[0].Revision = revision + 1
		}},
		{"wrong row", func(_ *responseHeader, _ *bool, ops *[]revisionExactOperation) {
			(*ops)[1].Range.Values[0].Key = []byte("a")
		}},
		{"bad range header", func(_ *responseHeader, _ *bool, ops *[]revisionExactOperation) {
			(*ops)[1].Range.Header.Revision = revision - 1
		}},
		{"mixed operation", func(_ *responseHeader, _ *bool, ops *[]revisionExactOperation) {
			(*ops)[1].Put = json.RawMessage("{}")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header, succeeded := responseHeader{Revision: 18}, true
			ops := []revisionExactOperation{
				hintedRangeFixture(1, wireValue{Key: []byte(keys[0]), Revision: 10}),
				hintedRangeFixture(1, wireValue{Key: []byte(keys[1]), Revision: 9}),
			}
			tc.mutate(&header, &succeeded, &ops)
			raw, err := json.Marshal(map[string]any{"header": header, "succeeded": succeeded, "responses": ops})
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodePinnedExactRead(raw, keys, revision)
			if got != nil || !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrSnapshotCompacted) ||
				errors.Is(err, ErrSnapshotFuture) {
				t.Fatalf("unexpected result from invalid reply: %+v, %v", got, err)
			}
		})
	}
}

func TestEtcdPinnedExactReadDistinguishesRejectedSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		body string
		want error
	}{
		{"compacted", http.StatusBadRequest, `{"code":11,"message":"etcdserver: mvcc: required revision has been compacted"}`, ErrSnapshotCompacted},
		{"future", http.StatusBadRequest, `{"code":11,"message":"etcdserver: mvcc: required revision is a future revision"}`, ErrSnapshotFuture},
		{"operation limit", http.StatusBadRequest, `{"code":3,"message":"etcdserver: too many operations in txn request"}`, ErrTransactionLimit},
		{"unrelated rejection", http.StatusBadRequest, `{"code":11,"message":"some other reason"}`, ErrRejected},
		{"unavailable", http.StatusServiceUnavailable, `{"code":11,"message":"etcdserver: mvcc: required revision has been compacted"}`, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := scriptedEtcdRange(func(*http.Request) (*http.Response, error) {
				return mixedHTTPReply(tc.code, tc.body), nil
			})
			kv, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
			if err != nil {
				t.Fatal(err)
			}
			got, err := kv.GetManyAtRevision(context.Background(), []string{"a"}, 4)
			if got != nil || !errors.Is(err, tc.want) ||
				errors.Is(err, ErrSnapshotCompacted) != (tc.want == ErrSnapshotCompacted) ||
				errors.Is(err, ErrSnapshotFuture) != (tc.want == ErrSnapshotFuture) {
				t.Fatalf("pinned read = %+v, %v, want %v", got, err, tc.want)
			}
		})
	}
}

func TestEtcdPinnedExactReadHonorsBoundsAndContext(t *testing.T) {
	calls := 0
	transport := scriptedEtcdRange(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("transport failure")
	})
	kv, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	tooMany := make([]string, MaxReadBatch+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("records/%d", i)
	}
	ctx := context.Background()
	for _, tc := range []struct {
		keys     []string
		revision int64
		want     error
	}{
		{[]string{"a"}, 0, ErrInvalid},
		{[]string{"a", "a"}, 4, ErrInvalid},
		{tooMany, 4, ErrInvalid},
		{[]string{"a", strings.Repeat("b", maxBoundedReadKeyBytes)}, 4, ErrReadLimit},
	} {
		if got, err := kv.GetManyAtRevision(ctx, tc.keys, tc.revision); got != nil || !errors.Is(err, tc.want) {
			t.Fatalf("invalid input = %+v, %v, want %v", got, err, tc.want)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := kv.GetManyAtRevision(canceled, []string{"a"}, 4); got != nil || !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("canceled read = %+v, %v, calls %d", got, err, calls)
	}
	if got, err := kv.GetManyAtRevision(ctx, []string{"a"}, 4); got != nil || !errors.Is(err, ErrUnavailable) ||
		errors.Is(err, ErrSnapshotCompacted) || errors.Is(err, ErrSnapshotFuture) || calls != 1 {
		t.Fatalf("failed transport = %+v, %v, calls %d", got, err, calls)
	}
}
