package distributed_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestStudioReportsNativeFusedVelocityReceipts(t *testing.T) {
	t.Run("acknowledged", func(t *testing.T) { testStudioNativeFusedVelocityReceipts(t, false) })
	t.Run("lost_ack", func(t *testing.T) { testStudioNativeFusedVelocityReceipts(t, true) })
}

func testStudioNativeFusedVelocityReceipts(t *testing.T, lost bool) {
	t.Helper()
	const maxAttempts = 8
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.DurableStickyOwnership = true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		config.StickyMotionPages, config.StickyMotionMarkerDelta = true, true
		setGuardedMotionPageV2(config, true)
		config.StickyMotionLargePageGuardBatch, config.StickyMotionWidePages = true, true
		config.StickyMotionGuardedStopBatch, config.StickyMotionScalarColdInventory = true, true
		config.StickyMotionRosterStamp, config.StickyMotionAckRosterStamp = true, true
		config.StickyMotionColdVelocityBatch, config.StickyMotionColdGuardRebase = true, true
		config.StickyMotionTickVelocityLimit = mesh.ExtendedWideTickVelocityLimit
		config.StickyMotionTickVelocityCohorts, config.StickyMotionFuseColdVelocity = true, true
		config.TickInterval, config.StickyMotionTickVelocityMaxWait = 200*time.Millisecond, time.Second
	})
	addresses := authorityAddresses(t, 2)
	c.westProcess.stop()
	store := c.store
	if lost {
		keys := make(map[string]struct{}, maxAttempts)
		for attempt := range maxAttempts {
			id := fmt.Sprintf("%scold-%d", authority.ClientOperationPrefix, attempt)
			keys[base64.RawURLEncoding.EncodeToString([]byte(id))] = struct{}{}
		}
		gate := startMatchingEtcdPutGate(t, c.store, func(key string) bool {
			// Guarded cold commits persist the canonical receipt under this suffix.
			_, found := keys[key[strings.LastIndex(key, "/")+1:]]
			return strings.Contains(key, "/receipts/") && found
		}, 0, true)
		gate.armed.Store(true)
		store = gate.endpoint
	}
	c.westProcess = c.startWorkerAtStore("fused-observed-west", "west", store, "-management-listen", addresses[0],
		"-management-traces", "-ops-listen", addresses[1])
	api, err := v1.NewClient("http://"+addresses[0], c.client)
	if err != nil {
		t.Fatal(err)
	}
	spawn := func(x, speed float64) mesh.Authority {
		t.Helper()
		spec := entity.Spec{Kind: "mover", Position: foundation.Vec2{X: x}, Velocity: foundation.Vec2{X: speed},
			Components: map[string]entity.Component{"can-move": {Public: true, Data: []byte("1")}},
		}
		var actor mesh.Authority
		if err := c.call(c.ctx, c.west, "/v1/spawn", spec, &actor); err != nil {
			t.Fatal(err)
		}
		return actor
	}
	warm := spawn(-12, 0.1)
	velocity := func(id foundation.EntityID, name string, speed float64) mesh.GuardedVelocityRequest {
		return mesh.GuardedVelocityRequest{
			CommandRequest: mesh.CommandRequest{ID: name, Command: entity.Command{
				Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: speed},
			}},
			Condition: entity.PublicUintCondition{Kind: "mover", Key: "can-move", NonZero: true},
		}
	}
	waitFor(t, c.ctx, "West Tick moves the already moving input target", func(ctx context.Context) error {
		row, err := api.Entity(ctx, c.config.World, c.config.Space, warm.Entity)
		if err != nil || row.Position.X <= -12 || row.Velocity == nil || row.Velocity.X != 0.1 {
			return fmt.Errorf("warm mover has not crossed a Tick: %+v %v", row, err)
		}
		return nil
	})

	fusionOutcome := `dwe_world_motion_cold_fusion_total{outcome="committed"}`
	if lost {
		fusionOutcome = `dwe_world_motion_cold_fusion_total{outcome="unknown"}`
	}
	metrics := func(ctx context.Context) (uint64, error) {
		return nativeMotionStat(ctx, c.client, "http://"+addresses[1], fusionOutcome)
	}
	receipt := func(ctx context.Context, input mesh.GuardedVelocityRequest) (v1.Receipt, error) {
		row, err := api.Receipt(ctx, c.config.World, c.config.Space, input.Command.Target, input.ID)
		if err != nil || !row.Found || row.Revision <= 0 {
			return row, fmt.Errorf("no canonical receipt for %s: %+v %v", input.ID, row, err)
		}
		return row, nil
	}
	for attempt := range maxAttempts {
		baseline, err := api.Events(c.ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space, Type: "command.committed"})
		if err != nil {
			t.Fatal(err)
		}
		cold := spawn(-11, 0)
		warmInput := velocity(warm.Entity, fmt.Sprintf("warm-%d", attempt), 0.2+float64(attempt)/100)
		coldInput := velocity(cold.Entity, fmt.Sprintf("cold-%d", attempt), 0.3)
		before, err := metrics(c.ctx)
		if err != nil {
			t.Fatal(err)
		}
		begin := make(chan struct{})
		done := make(chan error, 2)
		for _, input := range []mesh.GuardedVelocityRequest{warmInput, coldInput} {
			go func() {
				<-begin
				var output mesh.Authority
				err := mesh.Call(c.ctx, c.client, c.east, mesh.RoutedGuardedVelocityPath, c.config.Secret, input, &output)
				if err == nil && (output.Entity != input.Command.Target || output.Node != "west") {
					err = fmt.Errorf("wrong authoritative result: %+v", output)
				}
				done <- err
			}()
		}
		close(begin)
		var unavailable int
		for range 2 {
			if err := <-done; err != nil {
				if !lost || !httpStatus(err, http.StatusServiceUnavailable) {
					t.Fatal(err)
				}
				unavailable++
			}
		}
		warmed, err := receipt(c.ctx, warmInput)
		if err != nil {
			t.Fatal(err)
		}
		started, err := receipt(c.ctx, coldInput)
		if err != nil {
			t.Fatal(err)
		}
		after, err := metrics(c.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if after != before+1 || warmed.Revision != started.Revision {
			t.Logf("attempt %d did not fuse both inputs: count %d to %d, revisions %d and %d", attempt, before, after, warmed.Revision, started.Revision)
			continue
		}
		if lost && unavailable != 2 {
			t.Fatalf("both callers should see the unknown fused result, got %d unavailable responses", unavailable)
		}
		for _, match := range []struct {
			input   mesh.GuardedVelocityRequest
			receipt v1.Receipt
		}{{warmInput, warmed}, {coldInput, started}} {
			row := match.receipt
			var replay mesh.Authority
			if err := mesh.Call(c.ctx, c.client, c.east, mesh.RoutedGuardedVelocityPath, c.config.Secret, match.input, &replay); err != nil {
				t.Fatalf("guarded replay failed for %s: %v", row.ID, err)
			}
			target := match.input.Command.Target
			requireAuthority(t, replay, target, row.Owner, row.Epoch)
			replayed, err := receipt(c.ctx, match.input)
			if err != nil || !replayed.SameOutcome(row) {
				t.Fatalf("guarded replay modified the original receipt: %+v %+v %v", row, replayed, err)
			}
			page, err := api.Events(c.ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space,
				Entity: target, CommandID: row.ID, Type: "command.committed", After: baseline.Next})
			if lost {
				if err != nil || len(page.Events) != 0 || !slices.Contains(page.Gap, "capture_incomplete") || page.Next.Dropped <= baseline.Next.Dropped {
					t.Fatalf("an unknown result escaped the capture gap: %+v %v", page, err)
				}
				t.Logf("real fused command %s persisted receipt version %d at etcd revision %d with a reported capture gap", row.ID, row.Version, row.Revision)
				continue
			}
			if err != nil || len(page.Events) != 1 {
				t.Fatalf("expected one native commit for %s: %+v %v", row.ID, page, err)
			}
			event := page.Events[0]
			payload, _ := event.Payload.(map[string]any)
			if event.StateVersion != row.Version || event.Epoch != row.Epoch || event.SourceID != "west" ||
				event.EventOrigin != v1.NativeRuntimeEvent || event.TraceID == "" || event.SpanID == "" ||
				event.CommandID != row.ID || payload["reason"] != "guarded_tick_receipt_confirmed" || payload["revision"] != strconv.FormatInt(row.Revision, 10) {
				t.Fatalf("fused receipt differs from native event: %+v, %+v", row, event)
			}
			t.Logf("real fused command %s published native receipt version %d at etcd revision %d", row.ID, row.Version, row.Revision)
		}
		return
	}
	t.Fatal("ready warm and cold inputs did not share an observed fused Tick transaction")
}
