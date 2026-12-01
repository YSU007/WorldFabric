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

	"distributed_world_engine/engine/foundation"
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
		{"scalar_control", dueReadySingleton, 4, false},
		{"acknowledged", dueReadyAcknowledged, 0, false},
		{"missing_route", dueReadyUnsupported, 4, true},
		{"lost_ACK", dueReadyReconcile, 0, false},
		{"malformed_OK", dueReadyReconcile, 0, false},
		{"already_committed_and_pending", dueReadyReconcile, 3, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			verifyDueReadySource(t, authoritykv.NewMemory(), test.name, test.result, test.scalar, test.unsupported, false)
		})
	}
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		for _, tc := range []struct {
			name, scenario string
			result         dueReadyResult
			scalar         int
			deadline       bool
		}{
			{"native_scalar_control", "scalar_control", dueReadySingleton, 4, false},
			{"native_lost_ACK", "lost_ACK", dueReadyReconcile, 0, false},
			{"native_v5_scalar_control", "scalar_control", dueReadySingleton, 4, true},
			{"native_v5_lost_ACK", "lost_ACK", dueReadyReconcile, 0, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
				if err != nil {
					t.Fatal(err)
				}
				verifyDueReadySource(t, backend, tc.scenario, tc.result, tc.scalar, false, tc.deadline)
			})
		}
	}
}

func verifyDueReadySource(t *testing.T, kv authoritykv.Store, test string, result dueReadyResult, wantScalar int, unsupported, deadline bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	const width = 4
	f, _, before := sealDueReadyCohortWithDeadline(t, ctx, kv, width, deadline)
	source, target := f.nodes[0], f.nodes[1]
	source.config.DurableEventTimerReadyBatch = test != "scalar_control"
	target.config.DurableEventTimerReadyBatch = !unsupported && test != "scalar_control"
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
	totals := source.load.dueReadyBatch.snapshot()
	wantBatch := 0
	if source.config.DurableEventTimerReadyBatch {
		wantBatch = 1
	}
	if len(cohorts.open) != 0 || int(batch.Load()) != wantBatch || int(scalar.Load()) != wantScalar ||
		totals.attempted[width] != uint64(wantBatch) || totals.results[result] != uint64(wantBatch) ||
		(totals.acknowledged[width] == 1) != (result == dueReadyAcknowledged) ||
		totals.waitCount != uint64(wantBatch) || totals.waitNanos < 0 {
		t.Fatalf("Ready attempt/telemetry mismatch: batch %d/%d scalar %d/%d, open %d, totals %+v",
			batch.Load(), wantBatch, scalar.Load(), wantScalar, len(cohorts.open), totals)
	}
	journal := make(map[foundation.EntityID]int, width)
	if _, err := target.store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		for _, row := range before {
			if entry.Entity == row.Authority.Entity && entry.ID == row.Migration.Key.ID {
				if entry.Digest != row.Migration.Key.Digest || entry.Outcome != authority.Applied || entry.Owner != target.member.Node ||
					entry.Epoch != row.Authority.Epoch+1 || entry.Version != row.Migration.Destination.Version ||
					entry.Effect == nil || entry.Effect.Vector != row.Migration.Effect.Vector {
					t.Fatalf("wrong receipt/effect for settled timer: %+v", entry)
				}
				journal[entry.Entity]++
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, row := range before {
		assertReadySourceSettled(t, ctx, target, row)
		if count := journal[row.Authority.Entity]; count != 1 {
			t.Fatalf("timer %d has %d journal effects", row.Authority.Entity, count)
		}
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

func TestDueReadyBatchPreservesV5RecoveryAndActivation(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		verifyV5ReadyBatch(t, authoritykv.NewMemory())
	})
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native_etcd", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyV5ReadyBatch(t, backend)
		})
	}
}

func verifyV5ReadyBatch(t *testing.T, kv authoritykv.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	const width = 4
	fixture, notice, sealed := sealDueReadyCohortWithDeadline(t, ctx, kv, width, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	checkRecovery := func(node *Node, count int, stage authority.Stage) {
		t.Helper()
		candidates, err := node.workIndex.ListEventCandidates(ctx, node.identity(), time.Now())
		if err != nil || candidates.RecoveryRows != count || len(candidates.Records) != count || candidates.DeadlineRows != 0 {
			t.Fatalf("%s V5 recovery: records=%d recovery=%d deadlines=%d err=%v", node.member.Node,
				len(candidates.Records), candidates.RecoveryRows, candidates.DeadlineRows, err)
		}
		for _, row := range candidates.Records {
			if row.Migration == nil || row.Migration.Stage != stage || !source.owns(row) {
				t.Fatalf("premature authority transfer at %s: %+v", node.member.Node, row)
			}
		}
	}
	checkRecovery(source, width, authority.Transferring)
	checkRecovery(target, 0, authority.Transferring)
	if err := mesh.Call(ctx, source.http, target.member.Endpoint, readyDueTimersPath, source.config.Secret, notice, nil); err != nil {
		t.Fatal(err)
	}
	checkRecovery(source, width, authority.TargetReady)
	checkRecovery(target, width, authority.TargetReady)
	for _, row := range sealed {
		if hit, err := source.store.LookupReceipt(ctx, row.Authority.Entity, *row.Migration.Key); hit || err != nil {
			t.Fatalf("Ready settled timer %d: hit=%t err=%v", row.Authority.Entity, hit, err)
		}
	}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	checkRecovery(source, 0, authority.Committed)
	checkRecovery(target, 0, authority.Committed)
	for _, row := range sealed {
		assertReadySourceSettled(t, ctx, target, row)
		if !target.hasLocalReplica(row.Authority.Entity) {
			t.Fatalf("read-only activation did not publish timer target %d", row.Authority.Entity)
		}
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
	totals := metrics.snapshot()
	var offered uint64
	for width := 1; width <= authority.MaxHandoffBatch; width++ {
		offered += uint64(width) * totals.attempted[width]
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
