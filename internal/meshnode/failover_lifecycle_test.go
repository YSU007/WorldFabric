package meshnode

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
)

type leaseMemberRead struct {
	key    string
	resume chan error
}

type leaseLifecycleStore struct {
	*authoritykv.Memory
	memberReads  chan leaseMemberRead
	tickStarted  chan struct{}
	tickCanceled chan error
}

func (s *leaseLifecycleStore) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if s.memberReads == nil || !strings.Contains(key, "/members/") {
		return s.Memory.Get(ctx, key)
	}
	read := leaseMemberRead{key: key, resume: make(chan error, 1)}
	select {
	case s.memberReads <- read:
	case <-ctx.Done():
		return authoritykv.Value{}, false, ctx.Err()
	}
	select {
	case err := <-read.resume:
		if err != nil {
			return authoritykv.Value{}, false, err
		}
		return s.Memory.Get(ctx, key)
	case <-ctx.Done():
		return authoritykv.Value{}, false, ctx.Err()
	}
}

func (s *leaseLifecycleStore) ListRevision(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
	if !strings.HasSuffix(prefix, "/records/") {
		return s.Memory.ListRevision(ctx, prefix)
	}
	select {
	case s.tickStarted <- struct{}{}:
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
	<-ctx.Done()
	s.tickCanceled <- context.Cause(ctx)
	return nil, 0, ctx.Err()
}

func TestLeaseExpiryRequiresMemberConfirmationAndCancelsTick(t *testing.T) {
	store := &leaseLifecycleStore{
		Memory:       authoritykv.NewMemory(),
		tickStarted:  make(chan struct{}),
		tickCanceled: make(chan error, 1),
	}
	n := newTickFixture(t, store)
	store.memberReads = make(chan leaseMemberRead)
	client := &http.Client{Transport: readyTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/v3/lease/keepalive" {
			return nil, errors.New("unexpected lease request")
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(
			`{"result":{"header":{"revision":"1"},"ID":"42","TTL":"0"}}`))}, nil
	})}
	backend, err := authoritykv.NewEtcd([]string{"http://lease.test"}, client)
	if err != nil {
		t.Fatal(err)
	}
	n.membership = &leaseMembership{kv: backend, lease: authoritykv.Lease{ID: 42}, interval: 100 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = n.Run(ctx)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("worker did not stop after test cancellation")
		}
	}()
	select {
	case <-store.tickStarted:
	case <-done:
		t.Fatalf("worker exited before Tick started: %v", runErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	awaitMemberRead := func() leaseMemberRead {
		t.Helper()
		select {
		case read := <-store.memberReads:
			return read
		case <-done:
			t.Fatalf("worker exited before member absence was confirmed: %v", runErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return leaseMemberRead{}
	}

	// Expiry replies alone do not terminate the Worker when the member
	// record still exists or the confirmation read cannot reach storage.
	awaitMemberRead().resume <- nil
	awaitMemberRead().resume <- authoritykv.ErrUnavailable
	confirmed := awaitMemberRead()
	if applied, err := store.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: confirmed.key, Delete: true}}); err != nil || !applied {
		t.Fatalf("remove fixture membership: applied=%t error=%v", applied, err)
	}
	confirmed.resume <- nil

	select {
	case <-done:
		if !errors.Is(runErr, authoritykv.ErrLeaseExpired) {
			t.Fatalf("worker Run returned %v", runErr)
		}
	case <-ctx.Done():
		t.Fatal("worker did not exit after confirmed lease expiry")
	}
	select {
	case cause := <-store.tickCanceled:
		if !errors.Is(cause, authoritykv.ErrLeaseExpired) {
			t.Fatalf("Tick cancellation cause = %v", cause)
		}
	default:
		t.Fatal("worker returned before canceling its running Tick")
	}
}
