package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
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
	const pageSize = 1024
	testEtcdListPages(t, pageSize, func(e *Etcd) ([]Value, error) {
		values, revision, err := e.ListRevisionWithPageSize(context.Background(), "p/", pageSize)
		if err == nil && revision != 2 {
			t.Fatalf("snapshot revision = %d, want 2", revision)
		}
		return values, err
	})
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
