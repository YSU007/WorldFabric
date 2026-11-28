package meshnode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestDueTimerReadOnlyActivation(t *testing.T) {
	for _, mode := range []string{"delivered", "missing_route", "application_404", "lost_notice", "lost_ack"} {
		t.Run(mode, func(t *testing.T) {
			verifyReadOnlyTimerActivation(t, authoritykv.NewMemory(), mode)
		})
	}
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native_lost_ack", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyReadOnlyTimerActivation(t, backend, "lost_ack")
		})
	}
}

func verifyReadOnlyTimerActivation(t *testing.T, backend prepareTestBackend, mode string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: backend}
	fixture, before, key := crossCellTimerFixture(t, ctx, kv, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.DurableEventTimerActivation = true
	readOnly, legacy := 0, 0
	client := *source.http
	base := client.Transport
	client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/internal/v2/activate":
			legacy++
		case activateTimerPath:
			readOnly++
			switch mode {
			case "missing_route":
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{
					"Content-Type": {"text/plain; charset=utf-8"},
				}, Body: io.NopCloser(strings.NewReader("404 page not found\n"))}, nil
			case "application_404":
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{
					"Content-Type": {"application/json"},
				}, Body: io.NopCloser(strings.NewReader(`{"code":"entity_not_found","message":"no row"}`))}, nil
			case "lost_notice":
				return nil, io.ErrUnexpectedEOF
			}
		}
		reply, err := base.RoundTrip(request)
		if err == nil && request.URL.Path == activateTimerPath && mode == "lost_ack" {
			_ = reply.Body.Close()
			if reply.StatusCode != http.StatusOK {
				return nil, fmt.Errorf("expected successful target proof, got %d", reply.StatusCode)
			}
			return nil, io.ErrUnexpectedEOF
		}
		return reply, err
	})
	source.http = &client

	if mode != "missing_route" {
		// Read-only publication must complete during a sibling motion CAS.
		target.motionMu.Lock()
		defer target.motionMu.Unlock()
	}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	final, err := source.store.Get(ctx, before.Authority.Entity)
	if err != nil || !target.owns(final) || final.Authority.Epoch != before.Authority.Epoch+1 ||
		final.Fencing == before.Fencing || len(final.Timers) != 1 ||
		final.Migration == nil || final.Migration.Key == nil || *final.Migration.Key != key ||
		string(final.State.Components["march"].Data) != "arrived" {
		t.Fatalf("ownership and original timer did not commit: %+v error=%v", final, err)
	}
	wantStages := []authority.Stage{authority.Transferring, authority.TargetReady, authority.Committing, authority.Committed}
	wantLegacy := 0
	if mode == "missing_route" {
		wantStages = append(wantStages, authority.Forwarding)
		wantLegacy = 1
	}
	if !slices.Equal(kv.stages, wantStages) || readOnly != 1 || legacy != wantLegacy {
		t.Fatalf("stages=%v want=%v notifications=%d/%d", kv.stages, wantStages, readOnly, legacy)
	}
	if hit, err := source.store.LookupReceipt(ctx, final.Authority.Entity, key); err != nil || !hit {
		t.Fatalf("original timer receipt missing: hit=%t error=%v", hit, err)
	}
	if _, err := source.store.Commit(ctx, source.identity(), before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("source retained write authority: %v", err)
	}
	delivered := mode != "application_404" && mode != "lost_notice"
	if visible := target.localReplicas(fixture.bounds[1]); (len(visible) == 1) != delivered {
		t.Fatalf("target visibility after activation %s: %+v", mode, visible)
	}
	if !delivered {
		// Run the recovering sample after releasing the motion lock. The
		// complete work index must discover the committed destination.
		target.motionMu.Unlock()
		err := target.runTick(ctx, tickEvents)
		target.motionMu.Lock()
		if err != nil {
			t.Fatal(err)
		}
		if views := target.localReplicas(fixture.bounds[1]); len(views) != 1 || views[0].Epoch != final.Authority.Epoch {
			t.Fatalf("target did not recover projection after a lost activation: %+v", views)
		}
	}
	notice := mesh.MigrationNotice{Entity: final.Authority.Entity, MigrationID: final.Migration.ID}
	if err := target.acceptTimerActivation(ctx, notice); err != nil {
		t.Fatalf("repeated activation rejected: %v", err)
	}
	current, err := target.store.Get(ctx, final.Authority.Entity)
	if err != nil {
		t.Fatal(err)
	}
	if delivered && current.Revision != final.Revision {
		t.Fatalf("repeat activation wrote durable revision %d after %d", current.Revision, final.Revision)
	}
	notice.MigrationID = "stale-move"
	if err := target.acceptTimerActivation(ctx, notice); !errors.Is(err, authority.ErrConflict) {
		t.Fatalf("stale migration accepted: %v", err)
	}
	notice.MigrationID = final.Migration.ID
	if err := replaceTimerTransferMember(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := target.acceptTimerActivation(ctx, notice); !errors.Is(err, authority.ErrNoMember) && !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("retired target accepted activation: %v", err)
	}
}

func TestDueTimerReadOnlyActivationRejectsPrematureNotice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: authoritykv.NewMemory()}
	fixture, before, _ := crossCellTimerFixture(t, ctx, kv, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.DurableEventTimerActivation = true
	var attempt error
	kv.afterBegin = func() error {
		row, err := source.store.Get(ctx, before.Authority.Entity)
		if err != nil {
			return err
		}
		attempt = target.acceptTimerActivation(ctx, mesh.MigrationNotice{Entity: row.Authority.Entity, MigrationID: row.Migration.ID})
		if views := target.localReplicas(fixture.bounds[1]); len(views) != 0 {
			return fmt.Errorf("uncommitted target projected %d rows", len(views))
		}
		return nil
	}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(attempt, authority.ErrConflict) {
		t.Fatalf("Transferring target was accepted: %v", attempt)
	}
}

func BenchmarkNativeDueTimerActivation(b *testing.B) {
	if os.Getenv("DWE_BENCH_ETCD") == "" {
		b.Skip("requires native etcd")
	}
	for _, enabled := range []bool{false, true} {
		b.Run(fmt.Sprintf("read-only=%t", enabled), func(b *testing.B) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			b.StopTimer()
			kv, requests := controlledHandoffBackend(b)
			fixture := newControlledHandoffCohort(b, ctx, kv, 4, false, 4)
			for _, node := range fixture.nodes {
				node.config.SimulationMode = simulation.EventDriven
				node.config.DurableEventTimerTransfer = true
				node.config.DurableEventTimerActivation = enabled
			}
			var storeHTTP, peerHTTP uint64
			b.ReportAllocs()
			b.ResetTimer()
			for step := range b.N {
				source, target := fixture.nodes[step%2], fixture.nodes[(step+1)%2]
				x := float64(1 - 2*(step%2))
				for i, id := range fixture.ids {
					row, err := source.store.Get(ctx, id)
					if err != nil {
						b.Fatal(err)
					}
					command := entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: x, Y: float64(i)}}
					_, err = source.store.Commit(ctx, source.identity(), row, authority.Update{
						State: row.State, Timers: []authority.Timer{{
							ID: fmt.Sprintf("activation-%d", step), At: time.Now().Add(-time.Second), Command: command,
						}},
					})
					if err != nil {
						b.Fatal(err)
					}
				}
				storeBefore, peerBefore := requests.Load(), fixture.peerRequests.Load()
				b.StartTimer()
				err := source.runTick(ctx, tickEvents)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				storeHTTP += requests.Load() - storeBefore
				peerHTTP += fixture.peerRequests.Load() - peerBefore
				for _, id := range fixture.ids {
					row, err := target.store.Get(ctx, id)
					if err != nil || !target.owns(row) || len(row.Timers) != 0 || row.Migration == nil ||
						(row.Migration.Stage == authority.Committed) != enabled || !target.hasLocalReplica(id) {
						b.Fatalf("crossing %d is unresolved: %+v error=%v", id, row, err)
					}
				}
			}
			b.ReportMetric(float64(storeHTTP)/float64(b.N), "kv_http/op")
			b.ReportMetric(float64(peerHTTP)/float64(b.N), "peer_http/op")
			b.ReportMetric(float64(len(fixture.ids)), "crossings/op")
		})
	}
}
