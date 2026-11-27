package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestNativeEtcdPrefixChangesAtOneRevision(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a standalone etcd")
	}
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	addresses := reserveLocalAddresses(t, 2)
	clientURL, peerURL := "http://"+addresses[0], "http://"+addresses[1]
	startNativeEtcd(t, binary, t.TempDir(), clientURL, peerURL)
	calls := 0
	transport := scriptedEtcdRange(func(request *http.Request) (*http.Response, error) {
		calls++
		return http.DefaultTransport.RoundTrip(request)
	})
	store, err := NewEtcd([]string{clientURL}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	exercisePrefixChanges(t, store, func() int { return calls })
}

func TestMemoryPrefixChangesSameSnapshotAndOrder(t *testing.T) {
	exercisePrefixChanges(t, NewMemory(), nil)
}

func exercisePrefixChanges(t *testing.T, store interface {
	RevisionStore
	PrefixChangesStore
}, httpCalls func() int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	commit := func(writes ...Write) int64 {
		t.Helper()
		ok, revision, err := store.TransactRevision(ctx, nil, writes)
		if !ok || err != nil || revision < 1 {
			t.Fatalf("fixture transaction: committed=%t revision=%d err=%v", ok, revision, err)
		}
		return revision
	}
	read := func(prefix string, after int64, limit int, revision, total int64, complete bool, wanted ...string) []Value {
		t.Helper()
		before := 0
		if httpCalls != nil {
			before = httpCalls()
		}
		rows, at, count, full, err := store.ListPrefixChanges(ctx, prefix, after, limit)
		if err != nil || at != revision || count != total || full != complete || !slices.Equal(keys(rows), wanted) {
			t.Fatalf("changes for %q after %d limit %d: keys=%q at=%d count=%d complete=%t err=%v, want %q at=%d count=%d complete=%t",
				prefix, after, limit, keys(rows), at, count, full, err, wanted, revision, total, complete)
		}
		if httpCalls != nil && httpCalls() != before+1 {
			t.Fatalf("expected a single native range snapshot, got %d HTTP requests", httpCalls()-before)
		}
		return rows
	}
	start := commit(
		Write{Key: "p/c", Data: []byte("old-c")},
		Write{Key: "p/a", Data: []byte("old-a")},
		Write{Key: "p/b", Data: []byte("old-b")},
		Write{Key: "p0/", Data: []byte("outside prefix")},
		Write{Key: "\x00", Data: []byte("first key")},
		Write{Key: "\xff"},
		Write{Key: "\xff\x00"},
	)
	read("p/", 0, 2, start, 3, false, "p/a", "p/b")
	read("p/", start, 1, start, 3, true)
	changed := commit(Write{Key: "p/b", Data: []byte("new-b")}, Write{Key: "p0/", Data: []byte("new outside")})
	rows := read("p/", start, 1, changed, 3, true, "p/b")
	if rows[0].Revision != changed || string(rows[0].Data) != "new-b" {
		t.Fatalf("snapshot returned a stale update: %+v", rows[0])
	}
	rows[0].Data[0] = 'M'
	if latest := read("p/", start, 1, changed, 3, true, "p/b"); string(latest[0].Data) != "new-b" {
		t.Fatal("caller changed the persisted value")
	}
	swapped := commit(Write{Key: "p/a", Delete: true}, Write{Key: "p/d", Data: []byte("new-d")})
	read("p/", changed, 1, swapped, 3, true, "p/d")
	read("p/", start, 1, swapped, 3, false, "p/b")
	read("p/", start, 2, swapped, 3, true, "p/b", "p/d")
	deleted := commit(Write{Key: "p/c", Delete: true})
	read("p/", swapped, 2, deleted, 2, true)
	empty := commit(Write{Key: "p/b", Delete: true}, Write{Key: "p/d", Delete: true})
	read("p/", deleted, 2, empty, 0, true)
	read("\xff", 0, 8, empty, 2, true, "\xff", "\xff\x00")
	read("", 0, 8, empty, 4, true, "\x00", "p0/", "\xff", "\xff\x00")
	if rows, at, total, full, err := store.ListPrefixChanges(ctx, "p/", empty+1, 1); !errors.Is(err, ErrUnavailable) ||
		rows != nil || at != 0 || total != 0 || full {
		t.Fatalf("future cursor returned a snapshot proof: %+v at=%d total=%d complete=%t err=%v", rows, at, total, full, err)
	}
}

func TestEtcdPrefixChangesUsesInclusiveWireFilterWithoutPagination(t *testing.T) {
	calls := 0
	transport := scriptedEtcdRange(func(r *http.Request) (*http.Response, error) {
		calls++
		var wire struct {
			rangeRequest
			Serializable bool `json:"serializable"`
			CountOnly    bool `json:"count_only"`
		}
		if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
			return nil, err
		}
		if r.Method != http.MethodPost || r.URL.Path != rangePath || wire.Serializable || wire.CountOnly ||
			wire.Revision != 0 || wire.MinModRevision != 6 || wire.Limit != 2 || string(wire.Key) != "p/" || string(wire.End) != "p0" {
			t.Fatalf("unexpected wire request: method=%s path=%s range=%+v", r.Method, r.URL.Path, wire)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: rangeOverLimitBody{}}, nil
	})
	store, err := NewEtcd([]string{"http://unused.invalid"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, tc := range []struct {
		after int64
		limit int
	}{
		{5, 0}, {-1, 2}, {math.MaxInt64, 2}, {5, maxRangePageSize + 1},
	} {
		if _, _, _, _, err := store.ListPrefixChanges(ctx, "p/", tc.after, tc.limit); !errors.Is(err, ErrInvalid) || calls != 0 {
			t.Fatalf("invalid read reached HTTP or unsupported error: calls=%d err=%v", calls, err)
		}
	}
	if _, _, _, _, err := store.ListPrefixChanges(ctx, "p/", 5, 2); !errors.Is(err, ErrReadLimit) || calls != 1 {
		t.Fatalf("oversized response retried or lost its limit error: calls=%d err=%v", calls, err)
	}
}

func TestEtcdPrefixChangesRejectsInconsistentProofs(t *testing.T) {
	ctx := context.Background()
	a := wireValue{Key: []byte("p/a"), Revision: 6}
	b := wireValue{Key: []byte("p/b"), Revision: 7}
	c := wireValue{Key: []byte("p/c"), Revision: 7}
	for _, tc := range []struct {
		name  string
		at    int64
		count int64
		more  bool
		rows  []wireValue
	}{
		{"stale snapshot", 4, 2, false, nil},
		{"negative count", 8, -1, false, nil},
		{"count below rows", 8, 0, false, []wireValue{a}},
		{"limit exceeded", 8, 3, false, []wireValue{a, b, c}},
		{"more with short page", 8, 3, true, []wireValue{a}},
		{"more with no remaining count", 8, 2, true, []wireValue{a, b}},
		{"duplicate keys", 8, 2, false, []wireValue{a, a}},
		{"out of order", 8, 2, false, []wireValue{b, a}},
		{"outside prefix", 8, 1, false, []wireValue{{Key: []byte("p0"), Revision: 6}}},
		{"old boundary row", 8, 1, false, []wireValue{{Key: a.Key, Revision: 5}}},
		{"future row", 8, 1, false, []wireValue{{Key: a.Key, Revision: 9}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply, err := json.Marshal(rangeResponse{
				Header: responseHeader{Revision: tc.at}, Count: tc.count, More: tc.more, Values: tc.rows,
			})
			if err != nil {
				t.Fatal(err)
			}
			transport := scriptedEtcdRange(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(reply)))}, nil
			})
			store, err := NewEtcd([]string{"http://unused.invalid"}, &http.Client{Transport: transport})
			if err != nil {
				t.Fatal(err)
			}
			rows, at, count, complete, err := store.ListPrefixChanges(ctx, "p/", 5, 2)
			if !errors.Is(err, ErrUnavailable) || rows != nil || at != 0 || count != 0 || complete {
				t.Fatalf("accepted inconsistent proof: rows=%+v at=%d count=%d complete=%t err=%v", rows, at, count, complete, err)
			}
		})
	}
}
