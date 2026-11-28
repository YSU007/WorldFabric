package authoritykv

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

type leaderReadTransport func(*http.Request) (*http.Response, error)

func (f leaderReadTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	defer request.Body.Close()
	return f(request)
}

func leaderReadResponse(status int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func newLeaderReadTestClient(t *testing.T, transport leaderReadTransport) *Etcd {
	t.Helper()
	e, err := NewEtcd([]string{"http://a", "http://b", "http://c"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestLeaderReadPreferenceKeepsWriteRoutingAndReadFallback(t *testing.T) {
	ctx := context.Background()
	var attempted []string
	var failPreferred bool
	e := newLeaderReadTestClient(t, func(request *http.Request) (*http.Response, error) {
		raw, err := io.ReadAll(request.Body)
		if err != nil {
			return nil, err
		}
		if strings.Contains(string(raw), `"serializable"`) {
			t.Fatal("endpoint hint changed consistency mode")
		}
		attempted = append(attempted, request.URL.Host+request.URL.Path)
		switch request.URL.Path {
		case rangePath:
			if request.URL.Host == "b" && failPreferred {
				return leaderReadResponse(http.StatusServiceUnavailable, "{}")
			}
			return leaderReadResponse(http.StatusOK, `{"header":{"revision":"9"},"kvs":[{"key":"aw==","value":"dg==","mod_revision":"8"}]}`)
		case txnPath:
			switch {
			case strings.Contains(string(raw), `"request_put"`):
				return nil, io.ErrUnexpectedEOF
			case strings.Contains(string(raw), `"request_range"`):
				if request.URL.Host == "b" && failPreferred {
					return leaderReadResponse(http.StatusServiceUnavailable, "{}")
				}
				return leaderReadResponse(http.StatusOK, `{"header":{"revision":"9"},"succeeded":true,"responses":[{"response_range":{"kvs":[{"key":"aw==","value":"dg==","mod_revision":"8"}]}}]}`)
			}
		}
		return leaderReadResponse(http.StatusBadRequest, "{}")
	})
	now := time.Unix(10, 0)
	p := &leaderReadPreference{now: func() time.Time { return now }}
	e.readLeader.Store(p)
	p.hint.Store(&readLeaderHint{index: 1, expires: now.Add(readLeaderTTL)})
	row, found, err := e.Get(ctx, "k")
	if err != nil || !found || string(row.Data) != "v" || row.Revision != 8 {
		t.Fatalf("point read: %+v found=%t, %v", row, found, err)
	}
	rows, err := e.GetMany(ctx, []string{"k"})
	if err != nil || len(rows) != 1 || rows[0].Revision != row.Revision || string(rows[0].Data) != string(row.Data) {
		t.Fatalf("exact read: %+v %v", rows, err)
	}
	applied, err := e.Transact(ctx, []Check{{Key: "k", Revision: row.Revision}}, []Write{{Key: "k", Data: []byte("next")}})
	if applied || !errors.Is(err, ErrResultUnknown) {
		t.Fatalf("lost write acknowledgment = %t, %v", applied, err)
	}
	failPreferred = true
	if _, found, err := e.Get(ctx, "k"); err != nil || !found {
		t.Fatalf("read after the preferred endpoint failed: %t, %v", found, err)
	}
	if rows, err := e.GetMany(ctx, []string{"k"}); err != nil || len(rows) != 1 {
		t.Fatalf("exact read after the preferred endpoint failed: %+v, %v", rows, err)
	}
	// Expiration restores the original start at c despite the stored hint.
	now = now.Add(readLeaderTTL)
	if _, found, err := e.Get(ctx, "k"); err != nil || !found {
		t.Fatalf("read after hint expiration: %t, %v", found, err)
	}
	want := []string{
		"b" + rangePath, "b" + txnPath, "c" + txnPath,
		"b" + rangePath, "a" + rangePath, "b" + txnPath, "c" + txnPath, "c" + rangePath,
	}
	if !slices.Equal(attempted, want) {
		t.Fatalf("attempted routes %v, want %v", attempted, want)
	}
}

func TestLeaderReadPreferenceRefreshNeedsCurrentVotingAgreement(t *testing.T) {
	const leader = "9007199254740997"
	status := func(cluster, self, candidate string, term int) string {
		return fmt.Sprintf(`{"header":{"cluster_id":%q,"member_id":%s,"raft_term":%q},"leader":%q}`,
			cluster, self, fmt.Sprint(term), candidate)
	}
	statuses := map[string]string{
		"a": status("9007199254740999", "2", leader, 1),
		"b": status("9007199254740999", leader, leader, 1),
		"c": status("9007199254740999", "3", leader, 1),
	}
	e := newLeaderReadTestClient(t, func(request *http.Request) (*http.Response, error) {
		if request.URL.Path != readLeaderStatusPath {
			return leaderReadResponse(http.StatusNotFound, "{}")
		}
		body, ok := statuses[request.URL.Host]
		if !ok {
			return leaderReadResponse(http.StatusServiceUnavailable, "{}")
		}
		return leaderReadResponse(http.StatusOK, body)
	})
	now := time.Unix(10, 0)
	p := &leaderReadPreference{now: func() time.Time { return now }}
	e.readLeader.Store(p)
	expect := func(want int) {
		t.Helper()
		p.refresh(context.Background(), e)
		if preferred := e.preferredReadIndex(); preferred != want {
			t.Fatalf("preferred index = %d, want %d", preferred, want)
		}
		if e.next.Load() != 0 {
			t.Fatal("election observation advanced write round-robin")
		}
	}
	expect(1)
	// Seeing a higher term without agreement invalidates an old majority.
	statuses["c"] = status("9007199254740999", "3", "3", 2)
	expect(-1)
	// The remaining voters agree and include the leader's own endpoint.
	delete(statuses, "b")
	statuses["a"] = status("9007199254740999", "2", "3", 2)
	expect(2)
	statuses["b"] = status("9007199254741000", leader, leader, 3)
	expect(-1)
	delete(statuses, "b")
	statuses["a"] = status("9007199254740999", "3", "3", 2)
	expect(-1)
	statuses["a"] = strings.ReplaceAll(status("9007199254740999", "2", "3", 2), `"leader"`, `"is_learner":true,"leader"`)
	expect(-1)
	delete(statuses, "a")
	expect(-1)
}

func TestLeaderReadPreferenceCancellationStopsBoundedPolling(t *testing.T) {
	entered := make(chan struct{}, 3)
	e := newLeaderReadTestClient(t, func(request *http.Request) (*http.Response, error) {
		if request.URL.Path != readLeaderStatusPath {
			return leaderReadResponse(http.StatusNotFound, "{}")
		}
		entered <- struct{}{}
		<-request.Context().Done()
		return nil, request.Context().Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.RunLeaderReadPreference(ctx) }()
	for range 3 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("missing concurrent election probe")
		}
	}
	if err := e.RunLeaderReadPreference(ctx); !errors.Is(err, ErrInvalid) {
		t.Fatalf("second poller: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || e.readLeader.Load() != nil {
			t.Fatalf("poller returned %v and retained a hint: %v", err, e.readLeader.Load() != nil)
		}
	case <-time.After(time.Second):
		t.Fatal("election poll did not stop on cancellation")
	}
}
