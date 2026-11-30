package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestEtcdDoesNotReplayAmbiguousTransaction(t *testing.T) {
	var transmitted atomic.Bool
	var fallback atomic.Int32
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != txnPath {
			http.NotFound(w, r)
			return
		}
		transmitted.Store(true)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallback.Add(1)
		if r.URL.Path != rangePath || !transmitted.Load() {
			http.Error(w, "unexpected request", http.StatusInternalServerError)
			return
		}
		fmt.Fprint(w, `{"header":{"revision":"2"},"kvs":[{"key":"aw==","value":"dg==","mod_revision":"2"}]}`)
	}))
	defer second.Close()
	e, err := NewEtcd([]string{first.URL, second.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}

	ok, err := e.Transact(context.Background(), nil, []Write{{Key: "k", Data: []byte("v")}})
	if ok || !errors.Is(err, ErrResultUnknown) || !transmitted.Load() || fallback.Load() != 0 {
		t.Fatalf("ambiguous write = %v, %v with %d fallback requests", ok, err, fallback.Load())
	}
	value, exists, err := e.Get(context.Background(), "k")
	if err != nil || !exists || string(value.Data) != "v" {
		t.Fatalf("linearizable lookup of uncertain commit = %+v, %v, %v", value, exists, err)
	}
}

func TestEtcdDistinguishesGatewayRejection(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   error
	}{
		{status: http.StatusBadRequest, body: `{"code":3,"message":"rejected"}`, want: ErrRejected},
		{status: http.StatusRequestTimeout, body: "{}", want: ErrResultUnknown},
		{status: http.StatusServiceUnavailable, body: "unavailable", want: ErrResultUnknown},
		{status: http.StatusOK, body: "{}", want: ErrResultUnknown},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer h.Close()
			e, err := NewEtcd([]string{h.URL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			ok, err := e.Transact(context.Background(), nil, []Write{{Key: "k", Data: []byte("v")}})
			if ok || !errors.Is(err, tc.want) {
				t.Fatalf("Transact = %v, %v; want %v", ok, err, tc.want)
			}
		})
	}
}

func TestEtcdClusterTransactionRequiresIdentifiedAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		applied     bool
		cause       error
	}{
		{name: "committed", reply: `{"header":{"cluster_id":"111","revision":"48"},"succeeded":true,"responses":[{}]}`, applied: true},
		{name: "known_reject", reply: `{"header":{"cluster_id":"111","revision":"48"}}`},
		{name: "cluster_changed", reply: `{"header":{"cluster_id":"222","revision":"48"},"succeeded":true,"responses":[{}]}`, cause: ErrClusterChanged},
		{name: "foreign_reject", reply: `{"header":{"cluster_id":"222","revision":"48"}}`, cause: ErrClusterChanged},
		{name: "missing_cluster", reply: `{"header":{"revision":"48"},"succeeded":true,"responses":[{}]}`, cause: ErrResultUnknown},
		{name: "unidentified_reject", reply: `{"header":{"revision":"48"}}`, cause: ErrResultUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, tc.reply)
			}))
			defer h.Close()
			other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("transaction was retried on an alternate endpoint")
				http.NotFound(w, r)
			}))
			defer other.Close()
			e, err := NewEtcd([]string{h.URL, other.URL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			ok, revision, err := e.TransactRevisionForCluster(context.Background(), 111,
				[]Check{{Key: "fence", Revision: 47}}, []Write{{Key: "target", Data: []byte("value")}})
			if ok != tc.applied || (revision == 48) != tc.applied || !errors.Is(err, tc.cause) ||
				errors.Is(err, ErrResultUnknown) != (tc.cause != nil) {
				t.Fatalf("identified transaction = %t, %d, %v", ok, revision, err)
			}
		})
	}
}

func TestEtcdRecognizesOnlyExplicitTransactionCapacityRejections(t *testing.T) {
	const operationLimit = "etcdserver: too many operations in txn request"
	for _, tc := range []struct {
		name    string
		status  int
		code    int
		message string
		cause   error
	}{
		{"operations", http.StatusBadRequest, 3, operationLimit, ErrTransactionLimit},
		{"request_size", http.StatusBadRequest, 3, "etcdserver: request is too large", ErrTransactionLimit},
		{"authentication", http.StatusBadRequest, 3, "etcdserver: authentication failed, invalid user ID or password", ErrRejected},
		{"no_space", http.StatusTooManyRequests, 8, "etcdserver: mvcc: database space exceeded", ErrRejected},
		{"unknown_failure", http.StatusServiceUnavailable, 3, operationLimit, ErrResultUnknown},
		{"wrong_grpc_code", http.StatusBadRequest, 8, operationLimit, ErrRejected},
		{"different_message", http.StatusBadRequest, 3, operationLimit + " (proxy)", ErrRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				if err := json.NewEncoder(w).Encode(map[string]any{"code": tc.code, "message": tc.message}); err != nil {
					t.Error(err)
				}
			}))
			defer h.Close()
			e, err := NewEtcd([]string{h.URL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			ok, revision, err := e.TransactRevision(context.Background(), nil, []Write{{Key: "k", Data: []byte("v")}})
			wantLimit := tc.cause == ErrTransactionLimit
			if ok || revision != 0 || !errors.Is(err, tc.cause) || errors.Is(err, ErrTransactionLimit) != wantLimit ||
				errors.Is(err, ErrRejected) != (tc.cause != ErrResultUnknown) {
				t.Fatalf("TransactRevision = %t, %d, %v, want %v", ok, revision, err, tc.cause)
			}
		})
	}
}

func TestEtcdListPinsFirstRevision(t *testing.T) {
	testEtcdListPages(t, defaultRangeSize, func(e *Etcd) ([]Value, error) {
		return e.List(context.Background(), "p/")
	})
}

func TestEtcdListWithLargerPagesPinsFirstRevision(t *testing.T) {
	const pageSize = 2048
	testEtcdListPages(t, pageSize, func(e *Etcd) ([]Value, error) {
		values, revision, err := e.ListRevisionWithPageSize(context.Background(), "p/", pageSize)
		if err == nil && revision != 2 {
			t.Fatalf("snapshot revision = %d, want 2", revision)
		}
		return values, err
	})
}

type scriptedEtcdRange func(*http.Request) (*http.Response, error)

func (f scriptedEtcdRange) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type rangeOverLimitBody struct{}

func (rangeOverLimitBody) Read([]byte) (int, error) { return 0, errResponseLimit }
func (rangeOverLimitBody) Close() error             { return nil }

func TestEtcdListShrinksPageAtPinnedRevision(t *testing.T) {
	calls := 0
	transport := scriptedEtcdRange(func(request *http.Request) (*http.Response, error) {
		const pageSize = 2048
		var wire rangeRequest
		if err := json.NewDecoder(request.Body).Decode(&wire); err != nil {
			return nil, err
		}
		calls++
		key, limit, revision := "p/", pageSize, int64(0)
		var body io.ReadCloser
		switch calls {
		case 1:
			body = io.NopCloser(strings.NewReader(`{"header":{"revision":"2"},"more":true,"kvs":[{"key":"cC9h","mod_revision":"2"}]}`))
		case 2:
			key, revision = "p/a\x00", 2
			body = rangeOverLimitBody{}
		case 3:
			key, revision, limit = "p/a\x00", 2, pageSize/2
			body = io.NopCloser(strings.NewReader(`{"header":{"revision":"3"},"kvs":[{"key":"cC9i","mod_revision":"2"}]}`))
		default:
			return nil, errors.New("unexpected extra page")
		}
		if string(wire.Key) != key || string(wire.End) != "p0" || wire.Revision != revision || wire.Limit != limit {
			return nil, fmt.Errorf("page %d did not preserve cursor and revision: %+v", calls, wire)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
	})
	e, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	rows, revision, err := e.ListRevisionWithPageSize(context.Background(), "p/", 2048)
	if err != nil || calls != 3 || revision != 2 || len(rows) != 2 || rows[0].Key != "p/a" || rows[1].Key != "p/b" {
		t.Fatalf("list read %d pages at revision %d with rows %+v, error %v", calls, revision, rows, err)
	}
}

func testEtcdListPages(t *testing.T, pageSize int, list func(*Etcd) ([]Value, error)) {
	t.Helper()
	var page atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			rangeRequest
			Serializable bool `json:"serializable"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Serializable {
			t.Errorf("range request was invalid or not linearizable: %+v, %v", request, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if request.Limit != pageSize {
			t.Errorf("page limit = %d, want %d", request.Limit, pageSize)
		}
		switch page.Add(1) {
		case 1:
			if string(request.Key) != "p/" || string(request.End) != "p0" || request.Revision != 0 {
				t.Errorf("initial request = %+v", request)
			}
			fmt.Fprint(w, `{"header":{"revision":"2"},"more":true,"kvs":[{"key":"cC9h","mod_revision":"2"}]}`)
		case 2:
			if string(request.Key) != "p/a\x00" || request.Revision != 2 {
				t.Errorf("follow-up request = %+v", request)
			}
			fmt.Fprint(w, `{"header":{"revision":"3"},"kvs":[{"key":"cC9i","mod_revision":"2"}]}`)
		default:
			t.Error("unexpected continuation")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer h.Close()
	e, err := NewEtcd([]string{h.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	values, err := list(e)
	if err != nil || len(values) != 2 || values[0].Key != "p/a" || values[1].Key != "p/b" {
		t.Fatalf("list = %+v, %v", values, err)
	}
}

func TestEtcdListRejectsUnboundedPageSize(t *testing.T) {
	e, err := NewEtcd([]string{"http://127.0.0.1:1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{0, maxRangePageSize + 1} {
		if _, _, err := e.ListRevisionWithPageSize(context.Background(), "p/", size); !errors.Is(err, ErrInvalid) {
			t.Fatalf("size %d: %v", size, err)
		}
	}
}
