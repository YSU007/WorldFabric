package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLeaderWritePreferenceRefreshAndExpiration(t *testing.T) {
	ctx := context.Background()
	status := func(cluster, member, term, leader int) string {
		return fmt.Sprintf(`{"header":{"cluster_id":"%d","member_id":"%d","raft_term":"%d"},"leader":"%d"}`,
			cluster, member, term, leader)
	}
	statuses := map[string]string{
		"a": status(1, 1, 1, 2),
		"b": status(1, 2, 1, 2),
		"c": status(1, 3, 1, 2),
	}
	var attempts []string
	e := newLeaderReadTestClient(t, func(request *http.Request) (*http.Response, error) {
		if request.URL.Path == readLeaderStatusPath {
			return leaderReadResponse(http.StatusOK, statuses[request.URL.Host])
		}
		attempts = append(attempts, request.URL.Host)
		var txn txnRequest
		if err := json.NewDecoder(request.Body).Decode(&txn); err != nil {
			t.Fatal(err)
		}
		if request.URL.Path != txnPath || len(txn.Compare) != 2 ||
			txn.Compare[0].Target != "MOD" || txn.Compare[0].ModRevision != "4" ||
			txn.Compare[1].Target != "VALUE" || string(txn.Compare[1].Value) != "owner" ||
			len(txn.Success) != 1 || txn.Success[0].Put == nil ||
			string(txn.Success[0].Put.Data) != "next" || txn.Success[0].Put.LeaseID != 12 {
			t.Fatalf("write preference changed compare or write: %+v", txn)
		}
		return leaderReadResponse(http.StatusOK, `{"header":{"revision":"9"},"succeeded":true,"responses":[{}]}`)
	})
	now := time.Unix(10, 0)
	p := &leaderReadPreference{preferWrites: true, now: func() time.Time { return now }}
	e.readLeader.Store(p)
	var wantAcks uint64
	write := func(want string, active bool) {
		t.Helper()
		e.next.Store(0) // All unhinted operations must start at a.
		attempts = nil
		ok, revision, err := e.TransactValueRevision(ctx, []Check{{Key: "fence", Revision: 4}},
			[]ValueCheck{{Key: "owner", Data: []byte("owner")}}, []Write{{Key: "row", Data: []byte("next"), LeaseID: 12}})
		if err != nil || !ok || revision != 9 || !slices.Equal(attempts, []string{want}) || e.LeaderWriteHintActive() != active {
			t.Fatalf("write preference active=%t attempts=%v result=(%t,%d,%v), want active=%t attempt=%q",
				e.LeaderWriteHintActive(), attempts, ok, revision, err, active, want)
		}
		if active {
			wantAcks++
		}
		if got := e.LeaderPreferredWriteAcks(); got != wantAcks {
			t.Fatalf("preferred write acknowledgements = %d, want %d", got, wantAcks)
		}
	}
	write("a", false)
	p.refresh(ctx, e)
	write("b", true)
	now = now.Add(readLeaderTTL)
	write("a", false)

	// A lone report in a newer term invalidates the prior majority.
	statuses["c"] = status(1, 3, 2, 3)
	p.refresh(ctx, e)
	write("a", false)
	// Agreement with the new leader moves the next operation to c.
	statuses["a"] = status(1, 1, 2, 3)
	p.refresh(ctx, e)
	write("c", true)

	statuses["a"] = status(1, 3, 2, 3) // Two addresses for the same voter.
	p.refresh(ctx, e)
	write("a", false)
	statuses["a"] = status(1, 1, 2, 3)
	statuses["b"] = status(2, 2, 2, 3) // Mixed cluster identities.
	p.refresh(ctx, e)
	write("a", false)
}

func TestLeaderWritePreferenceFallbackUsesOnlyDefiniteDialFailure(t *testing.T) {
	handler := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != txnPath {
			t.Errorf("unexpected request %s", request.URL.Path)
		}
		_, _ = io.WriteString(response, `{"header":{"revision":"9"},"succeeded":true,"responses":[{}]}`)
	}))
	defer handler.Close()

	for _, variant := range []struct {
		name    string
		start   uint64
		attempt []string
	}{
		{"rotation before leader", 0, []string{"b:80", "a:80", "c:80"}},
		{"rotation starts at leader", 1, []string{"b:80", "c:80"}},
		{"rotation after leader", 2, []string{"b:80", "c:80"}},
	} {
		t.Run(variant.name, func(t *testing.T) {
			var mu sync.Mutex
			var dialed []string
			transport := &http.Transport{
				DisableKeepAlives: true,
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					mu.Lock()
					dialed = append(dialed, addr)
					mu.Unlock()
					if addr != "c:80" {
						return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("test connection refused")}
					}
					var dialer net.Dialer
					return dialer.DialContext(ctx, network, strings.TrimPrefix(handler.URL, "http://"))
				},
			}
			e, err := NewEtcd([]string{"http://a", "http://b", "http://b/", "http://c"}, &http.Client{Transport: transport})
			if err != nil || e.ValidateLeaderReadPreference() != nil {
				t.Fatalf("repeated URL did not normalize to three voters: %v", err)
			}
			now := time.Unix(10, 0)
			p := &leaderReadPreference{preferWrites: true, now: func() time.Time { return now }}
			p.hint.Store(&readLeaderHint{index: 1, expires: now.Add(readLeaderTTL)})
			e.readLeader.Store(p)
			e.next.Store(variant.start)
			ok, revision, err := e.TransactRevision(context.Background(), nil, []Write{{Key: "k", Data: []byte("v")}})
			mu.Lock()
			defer mu.Unlock()
			if err != nil || !ok || revision != 9 || !slices.Equal(dialed, variant.attempt) {
				t.Fatalf("got %t/%d/%v with dial attempts %v, want %v", ok, revision, err, dialed, variant.attempt)
			}
			if got := e.LeaderPreferredWriteAcks(); got != 0 {
				t.Fatalf("fallback acknowledgements inflated preferred counter: %d", got)
			}
		})
	}
}

func TestLeaderWritePreferenceNeverReplaysAmbiguousWrite(t *testing.T) {
	for _, variant := range []struct {
		name        string
		status      int
		body        string
		responseErr error
		wantErr     error
	}{
		{name: "lost ack", responseErr: io.ErrUnexpectedEOF, wantErr: ErrResultUnknown},
		{name: "timeout", responseErr: context.DeadlineExceeded, wantErr: ErrResultUnknown},
		{name: "server error", status: http.StatusInternalServerError, wantErr: ErrResultUnknown},
		{name: "request timeout", status: http.StatusRequestTimeout, wantErr: ErrResultUnknown},
		{name: "invalid ack", status: http.StatusOK, body: `{"succeeded":true}`, wantErr: ErrResultUnknown},
		{name: "compare rejection", status: http.StatusOK, body: `{"header":{"revision":"9"},"succeeded":false,"responses":[]}`},
		{name: "forbidden", status: http.StatusForbidden, wantErr: ErrRejected},
	} {
		t.Run(variant.name, func(t *testing.T) {
			var attempts []string
			e := newLeaderReadTestClient(t, func(request *http.Request) (*http.Response, error) {
				attempts = append(attempts, request.URL.Host)
				if request.Method != http.MethodPost || request.URL.Path != txnPath || request.GetBody != nil {
					t.Fatal("transport received a replayable or wrong write")
				}
				if variant.responseErr != nil {
					return nil, variant.responseErr
				}
				return leaderReadResponse(variant.status, variant.body)
			})
			now := time.Unix(10, 0)
			p := &leaderReadPreference{preferWrites: true, now: func() time.Time { return now }}
			p.hint.Store(&readLeaderHint{index: 1, expires: now.Add(readLeaderTTL)})
			e.readLeader.Store(p)
			ok, revision, err := e.TransactRevision(context.Background(), []Check{{Key: "k", Revision: 1}},
				[]Write{{Key: "k", Data: []byte("v")}})
			if ok || revision != 0 || !errors.Is(err, variant.wantErr) || !slices.Equal(attempts, []string{"b"}) {
				t.Fatalf("got %t/%d/%v with attempts %v, want false/0/%v and b only",
					ok, revision, err, attempts, variant.wantErr)
			}
			if got := e.LeaderPreferredWriteAcks(); got != 0 {
				t.Fatalf("unapplied or invalid acknowledgement inflated preferred counter: %d", got)
			}
		})
	}
}

func TestLeaderPreferredWriteAcksRequiresMutationFromExpectedCluster(t *testing.T) {
	for _, variant := range []struct {
		name    string
		writes  []Write
		body    string
		wantErr error
	}{
		{name: "comparison only", body: `{"header":{"cluster_id":"1","revision":"9"},"succeeded":true,"responses":[]}`},
		{name: "wrong cluster", writes: []Write{{Key: "k", Data: []byte("v")}}, wantErr: ErrClusterChanged,
			body: `{"header":{"cluster_id":"2","revision":"9"},"succeeded":true,"responses":[{}]}`},
	} {
		t.Run(variant.name, func(t *testing.T) {
			e := newLeaderReadTestClient(t, func(request *http.Request) (*http.Response, error) {
				if request.URL.Host != "b" || request.URL.Path != txnPath {
					t.Fatalf("unexpected write target %s", request.URL)
				}
				return leaderReadResponse(http.StatusOK, variant.body)
			})
			now := time.Unix(10, 0)
			p := &leaderReadPreference{preferWrites: true, now: func() time.Time { return now }}
			p.hint.Store(&readLeaderHint{index: 1, expires: now.Add(readLeaderTTL)})
			e.readLeader.Store(p)
			ok, _, err := e.TransactRevisionForCluster(context.Background(), 1, []Check{{Key: "k", Revision: 1}}, variant.writes)
			if ok != (variant.wantErr == nil) || !errors.Is(err, variant.wantErr) {
				t.Fatalf("transaction applied=%t error=%v, want error=%v", ok, err, variant.wantErr)
			}
			if got := e.LeaderPreferredWriteAcks(); got != 0 {
				t.Fatalf("non-mutating or unidentified acknowledgement inflated preferred counter: %d", got)
			}
		})
	}
}
