package meshnode

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestDueReadySourceReconcilesOriginalMigrations(t *testing.T) {
	for _, test := range []struct {
		name        string
		result      dueReadyResult
		scalar      int
		unsupported bool
	}{
		{"acknowledged", dueReadyAcknowledged, 0, false},
		{"missing_route", dueReadyUnsupported, 4, true},
		{"lost_ACK", dueReadyReconcile, 0, false},
		{"malformed_OK", dueReadyReconcile, 0, false},
		{"already_committed_and_pending", dueReadyReconcile, 3, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			verifyDueReadySource(t, authoritykv.NewMemory(), test.name, test.result, test.scalar, test.unsupported)
		})
	}
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native_lost_ACK", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyDueReadySource(t, backend, "lost_ACK", dueReadyReconcile, 0, false)
		})
	}
}

func verifyDueReadySource(t *testing.T, kv authoritykv.Store, test string, result dueReadyResult, wantScalar int, unsupported bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	const width = 4
	f, _, before := sealDueReadyCohort(t, ctx, kv, width)
	source, target := f.nodes[0], f.nodes[1]
	target.config.DurableEventTimerReadyBatch = !unsupported
	client := *source.http
	base := client.Transport
	var scalar, batch atomic.Int32
	client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/internal/v2/ready":
			scalar.Add(1)
		case readyDueTimersPath:
			batch.Add(1)
			if test == "already_committed_and_pending" {
				row := before[0]
				ready, err := target.store.AdvanceFrom(request.Context(), target.identity(), row, authority.TargetReady)
				if err != nil {
					return nil, err
				}
				if _, err := target.store.AdvanceFrom(request.Context(), target.identity(), ready, authority.Committed); err != nil {
					return nil, err
				}
			}
			reply, err := base.RoundTrip(request)
			if err != nil || reply.StatusCode != http.StatusOK {
				return reply, err
			}
			switch test {
			case "lost_ACK":
				_ = reply.Body.Close()
				return nil, io.ErrUnexpectedEOF
			case "malformed_OK":
				_ = reply.Body.Close()
				reply.Body = io.NopCloser(strings.NewReader("null"))
				reply.ContentLength = 4
			}
			return reply, err
		}
		return base.RoundTrip(request)
	})
	source.http = &client
	// Fill the exact cohort independently of scheduler jitter. A separate
	// full Tick drives the real configured formation interval.
	cohorts := &dueReadyCohorts{width: width, window: 500 * time.Millisecond}
	ctx = context.WithValue(ctx, dueReadyTickKey{}, cohorts)
	var jobs sync.WaitGroup
	outcomes := make([]error, width)
	for i, row := range before {
		jobs.Add(1)
		go func() {
			defer jobs.Done()
			unlock := source.lockAuthorityWrite(row.Authority.Entity, false)
			defer unlock()
			_, outcomes[i] = source.driveMigration(ctx, row)
		}()
	}
	jobs.Wait()
	for _, err := range outcomes {
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(cohorts.open) != 0 || batch.Load() != 1 || int(scalar.Load()) != wantScalar {
		t.Fatalf("Ready requests batch=%d scalar=%d want scalar=%d, open=%d", batch.Load(), scalar.Load(), wantScalar, len(cohorts.open))
	}
	metrics := &source.load.dueReadyBatch
	if metrics.attempted[width].Load() != 1 || metrics.results[result].Load() != 1 ||
		(metrics.acknowledged[width].Load() == 1) != (result == dueReadyAcknowledged) ||
		metrics.waitCount.Load() != 1 || metrics.waitNanos.Load() < 0 {
		t.Fatal("coalescing widths, wait or result were not reported")
	}
	for _, row := range before {
		assertReadySourceSettled(t, ctx, target, row)
	}
}

func assertReadySourceSettled(t *testing.T, ctx context.Context, target *Node, sealed authority.Record) {
	t.Helper()
	current, err := target.store.Get(ctx, sealed.Authority.Entity)
	if err != nil || !target.owns(current) || current.Migration == nil || current.Migration.ID != sealed.Migration.ID ||
		current.Authority.Epoch != sealed.Authority.Epoch+1 || current.Fencing == sealed.Fencing ||
		current.State.Version != sealed.Migration.Destination.Version || current.State.Position != sealed.Migration.Destination.Position ||
		len(current.Timers) != len(sealed.Migration.Timers) {
		t.Fatalf("original timer did not settle once: row=%+v err=%v", current, err)
	}
	if hit, err := target.store.LookupReceipt(ctx, sealed.Authority.Entity, *sealed.Migration.Key); !hit || err != nil {
		t.Fatalf("migration did not preserve the original timer receipt: hit=%t err=%v", hit, err)
	}
}

func TestDueReadySourceTickCreatesAndReleasesCohorts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f, _, before := sealDueReadyCohort(t, ctx, authoritykv.NewMemory(), 4)
	source, target := f.nodes[0], f.nodes[1]
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	for _, row := range before {
		assertReadySourceSettled(t, ctx, target, row)
	}
	metrics := &source.load.dueReadyBatch
	var offered uint64
	for width := 1; width <= authority.MaxHandoffBatch; width++ {
		offered += uint64(width) * metrics.attempted[width].Load()
	}
	if offered != uint64(len(before)) {
		t.Fatalf("full Tick offered %d gated Ready rows", offered)
	}
	var body bytes.Buffer
	metrics.writeMetrics(&body)
	for _, sample := range []string{"dwe_world_due_ready_cohort_width_total", "dwe_world_due_ready_formation_seconds_count"} {
		if !strings.Contains(body.String(), sample) {
			t.Fatalf("missing %s", sample)
		}
	}
}

func TestDueReadySourceSingletonAndCancellation(t *testing.T) {
	f, notice, rows := sealDueReadyCohort(t, context.Background(), authoritykv.NewMemory(), 1)
	source := f.nodes[0]
	move := rows[0].Migration
	route := dueReadyRoute{move.Target, move.GeometryVersion}
	q := &dueReadyCohorts{width: 4, window: dueReadyBatchWindow}
	result, err := q.ask(context.Background(), source, route, notice.Moves[0])
	if err != nil || result != dueReadySingleton || len(q.open) != 0 || f.peerRequests.Load() != 0 {
		t.Fatalf("singleton should fall back without a peer request: result=%d err=%v", result, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q = &dueReadyCohorts{width: 4, window: time.Second}
	done := make(chan error, 1)
	go func() {
		result, err := q.ask(ctx, source, route, notice.Moves[0])
		if result != dueReadyCanceled {
			t.Errorf("canceled cohort result=%d", result)
		}
		done <- err
	}()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		q.mu.Lock()
		opened := len(q.open) != 0
		q.mu.Unlock()
		if opened {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("cohort was never opened")
		case <-poll.C:
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) || len(q.open) != 0 || f.peerRequests.Load() != 0 {
		t.Fatalf("canceled cohort leaked or contacted a peer: err=%v", err)
	}
}
