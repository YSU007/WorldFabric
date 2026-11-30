package authoritykv

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os/exec"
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
