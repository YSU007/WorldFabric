package authoritykv

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestEtcdKeepAliveFallsBackWhenEndpointDoesNotRespond(t *testing.T) {
	var calls []string
	client := &http.Client{Transport: leaseTestTransport(func(request *http.Request) (*http.Response, error) {
		calls = append(calls, request.URL.Host)
		if request.URL.Path != "/v3/lease/keepalive" {
			t.Fatalf("unexpected endpoint path: %s", request.URL.Path)
		}
		if request.URL.Host == "slow.test" {
			<-request.Context().Done()
			return nil, request.Context().Err()
		}
		if err := request.Context().Err(); err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(
			`{"result":{"header":{"revision":"1"},"ID":"42","TTL":"3"}}`))}, nil
	})}
	kv, err := NewEtcd([]string{"https://slow.test", "https://ready.test"}, client)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := kv.KeepAlive(ctx, 42); err != nil {
		t.Fatalf("healthy endpoint never got time to renew the same lease: calls=%v error=%v", calls, err)
	}
	if len(calls) != 2 || calls[0] != "slow.test" || calls[1] != "ready.test" {
		t.Fatalf("unexpected keepalive destinations: %v", calls)
	}
}

func TestEtcdLeaseLeaderRouting(t *testing.T) {
	for _, test := range []struct {
		name  string
		calls []string
		err   error
	}{
		{name: "healthy", calls: []string{"leader.test"}},
		{name: "stale_hint", calls: []string{"first.test"}},
		{name: "fallback", calls: []string{"leader.test", "first.test", "last.test"}},
		{name: "expired", calls: []string{"leader.test"}, err: ErrLeaseExpired},
		{name: "cancelled", calls: []string{"leader.test"}, err: context.Canceled},
		{name: "grant", calls: []string{"first.test"}},
		{name: "grant_unknown", calls: []string{"first.test"}, err: ErrResultUnknown},
	} {
		t.Run(test.name, func(t *testing.T) {
			const total = 900 * time.Millisecond
			started := time.Now()
			ctx, cancel := context.WithDeadline(context.Background(), started.Add(total))
			defer cancel()
			grant := strings.HasPrefix(test.name, "grant")
			var calls []string
			client := &http.Client{Transport: leaseTestTransport(func(request *http.Request) (*http.Response, error) {
				endpoint := request.URL.Host
				calls = append(calls, endpoint)
				data, err := io.ReadAll(request.Body)
				request.Body.Close()
				if err != nil {
					return nil, err
				}
				if grant {
					if request.URL.Path != "/v3/lease/grant" || string(data) != `{"TTL":"3"}` {
						t.Fatalf("wrong lease grant request: %s %s", request.URL, data)
					}
					if test.name == "grant_unknown" {
						return nil, io.ErrUnexpectedEOF
					}
					return leaderReadResponse(http.StatusOK, `{"header":{"revision":"1"},"ID":"42","TTL":"3"}`)
				}
				if request.URL.Path != "/v3/lease/keepalive" || string(data) != `{"ID":"42"}` {
					t.Fatalf("wrong keepalive request: %s %s", request.URL, data)
				}
				deadline, bounded := request.Context().Deadline()
				if !bounded || deadline.After(started.Add(total)) {
					t.Fatalf("renewal attempt exceeded the caller deadline: %v", deadline)
				}
				if test.name == "healthy" {
					budget := deadline.Sub(started)
					if budget < total/2 || budget > 3*total/4 {
						t.Fatalf("leader attempt did not get approximately two thirds of the budget: %v", budget)
					}
				}
				if test.name == "stale_hint" && deadline.Sub(started) > total/2 {
					t.Fatal("an expired leader hint changed the fallback budget")
				}
				switch test.name {
				case "fallback":
					if endpoint == "leader.test" {
						<-request.Context().Done()
						return nil, request.Context().Err()
					}
					if endpoint == "first.test" {
						return leaderReadResponse(http.StatusServiceUnavailable, `{}`)
					}
					if err := request.Context().Err(); err != nil {
						return nil, err
					}
				case "expired":
					return leaderReadResponse(http.StatusOK, `{"result":{"header":{"revision":"1"},"ID":"42","TTL":"0"}}`)
				case "cancelled":
					cancel()
					return nil, request.Context().Err()
				}
				return leaderReadResponse(http.StatusOK, `{"result":{"header":{"revision":"1"},"ID":"42","TTL":"3"}}`)
			})}
			kv, err := NewEtcd([]string{"https://first.test", "https://leader.test", "https://last.test"}, client)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Unix(100, 0)
			expires := now.Add(readLeaderTTL)
			if test.name == "stale_hint" {
				expires = now
			}
			preference := &leaderReadPreference{now: func() time.Time { return now }}
			preference.hint.Store(&readLeaderHint{index: 1, expires: expires})
			kv.readLeader.Store(preference)
			if grant {
				var lease Lease
				lease, err = kv.GrantLease(ctx, 3)
				if err == nil && lease != (Lease{ID: 42, TTLSeconds: 3}) {
					t.Fatalf("grant returned %+v", lease)
				}
			} else {
				err = kv.KeepAlive(ctx, 42)
			}
			if !errors.Is(err, test.err) || !slices.Equal(calls, test.calls) {
				t.Fatalf("attempts %v and error %v, want %v and %v", calls, err, test.calls, test.err)
			}
		})
	}
}

type leaseTestTransport func(*http.Request) (*http.Response, error)

func (transport leaseTestTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func TestEtcdNativeKeepAliveDoesNotRewriteMembership(t *testing.T) {
	if testing.Short() {
		t.Skip("starts native etcd and waits for a real lease to expire")
	}
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	addresses := reserveLocalAddresses(t, 2)
	endpoint, peer := "http://"+addresses[0], "http://"+addresses[1]
	startNativeEtcd(t, binary, t.TempDir(), endpoint, peer)
	kv, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	lease, err := kv.GrantLease(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := kv.Transact(ctx, nil, []Write{
		{Key: "member", Data: []byte("one"), LeaseID: lease.ID},
		{Key: "retired", Data: []byte("one")},
	}); !ok || err != nil {
		t.Fatalf("bind the server lease: %t, %v", ok, err)
	}
	before, found, err := kv.Get(ctx, "member")
	if err != nil || !found || before.LeaseID != lease.ID {
		t.Fatalf("initial lease-bearing value: %+v %t %v", before, found, err)
	}
	rows, err := kv.GetMany(ctx, []string{"member", "retired"})
	if err != nil || len(rows) != 2 || rows[0].LeaseID != lease.ID || rows[1].LeaseID != 0 {
		t.Fatalf("scoped read discarded lease metadata: %+v, %v", rows, err)
	}
	if err := kv.KeepAlive(ctx, lease.ID); err != nil {
		t.Fatal(err)
	}
	after, found, err := kv.Get(ctx, "member")
	if err != nil || !found || after.Revision != before.Revision || after.LeaseID != lease.ID {
		t.Fatalf("keepalive rewrote membership: %+v %t %v", after, found, err)
	}
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		_, found, err := kv.Get(ctx, "member")
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
	if err := kv.KeepAlive(ctx, lease.ID); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expired lease renewal: %v", err)
	}
	retired, found, err := kv.Get(ctx, "retired")
	if err != nil || !found || retired.LeaseID != 0 || retired.Revision != before.Revision {
		t.Fatalf("lease expiry removed an unleased record: %+v %t %v", retired, found, err)
	}
}
