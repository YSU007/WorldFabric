package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
)

func TestSLGMarchRedirectAndRecoverOwner(t *testing.T) {
	cluster := startAuthorityCluster(t)
	runtime, err := profilemesh.New(cluster.config, []string{cluster.west, cluster.east}, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = cluster.config.Bounds, cluster.config.ChunkSize
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := authoritykv.NewEtcd([]string{cluster.store}, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("%d:%s:%s", len(cluster.config.World), cluster.config.World, cluster.config.Space)
	store, err := authority.New(kv, namespace)
	if err != nil {
		t.Fatal(err)
	}

	const alliance = "north"
	start := foundation.Vec2{X: -4, Y: 1}
	boundary := foundation.Vec2{Y: 1}
	firstDestination := foundation.Vec2{X: 20, Y: 1}
	newDestination := foundation.Vec2{X: 12, Y: 1}
	troop, err := game.AddTroop(cluster.ctx, alliance, "Scouts", start, 25)
	if err != nil {
		t.Fatal(err)
	}
	initial := slgRecord(t, cluster.ctx, store, troop)
	if initial.Authority.Node != "west" || initial.State.Position != start {
		t.Fatalf("unexpected initial authority or position: %+v", initial.Authority)
	}

	if err := game.March(cluster.ctx, alliance, slg.MarchRequest{
		ID: "original", Troop: troop, Speed: 8,
		Waypoints: []foundation.Vec2{boundary, firstDestination},
	}); err != nil {
		t.Fatal(err)
	}
	original, err := game.Troop(cluster.ctx, alliance, troop)
	if err != nil || original.Status != slg.Marching {
		t.Fatalf("start march: state=%+v error=%v", original, err)
	}
	var crossed authority.Record
	waitFor(t, cluster.ctx, "troop handoff to the east worker at waypoint", func(ctx context.Context) error {
		record, err := store.Get(ctx, troop)
		if err != nil {
			return err
		}
		if record.Authority.Node != "east" || record.Authority.Cell != "east" ||
			record.Authority.Epoch != initial.Authority.Epoch+1 || record.State.Position != boundary {
			return fmt.Errorf("authority=%+v committed=%+v", record.Authority, record.State.Position)
		}
		crossed = record
		return nil
	})

	redirect := slg.MarchRequest{
		ID: "redirected", Troop: troop, Speed: 2,
		Waypoints: []foundation.Vec2{newDestination},
	}
	if err := game.Redirect(cluster.ctx, alliance, redirect); err != nil {
		t.Fatal(err)
	}
	redirected, err := game.Troop(cluster.ctx, alliance, troop)
	observationDeadline := original.ArrivalAt.Add(3 * cluster.config.TickInterval)
	if err != nil || redirected.Status != slg.Marching || redirected.Version != original.Version+1 ||
		!redirected.ArrivalAt.After(observationDeadline) || !time.Now().Before(original.ArrivalAt) {
		t.Fatalf("redirect before original arrival: original=%+v redirected=%+v error=%v", original, redirected, err)
	}
	waitFor(t, cluster.ctx, "superseded arrival deadline passed", func(ctx context.Context) error {
		if time.Now().Before(observationDeadline) {
			return fmt.Errorf("waiting until %s", observationDeadline)
		}
		return ctx.Err()
	})
	pending, err := game.Troop(cluster.ctx, alliance, troop)
	if err != nil || pending.Status != slg.Marching || pending.Version != redirected.Version ||
		pending.StoredPosition == firstDestination || !pending.ArrivalAt.Equal(redirected.ArrivalAt) {
		t.Fatalf("superseded arrival modified the troop: state=%+v error=%v", pending, err)
	}
	beforeCrash := slgRecord(t, cluster.ctx, store, troop)
	for _, timer := range beforeCrash.Timers {
		if timer.At.Equal(original.ArrivalAt) {
			t.Fatalf("superseded arrival is still scheduled: %+v", timer)
		}
	}
	if len(beforeCrash.Timers) != 1 || !beforeCrash.Timers[0].At.Equal(redirected.ArrivalAt) {
		t.Fatalf("expected the redirected arrival timer: %+v", beforeCrash.Timers)
	}

	cluster.eastProcess.stop()
	waitFor(t, cluster.ctx, "redirected arrival became due while its owner was stopped", func(ctx context.Context) error {
		if time.Now().Before(redirected.ArrivalAt.Add(cluster.config.TickInterval)) {
			return fmt.Errorf("waiting until %s", redirected.ArrivalAt)
		}
		return ctx.Err()
	})
	overdue := slgRecord(t, cluster.ctx, store, troop)
	if overdue.Authority != beforeCrash.Authority || overdue.State.Version != beforeCrash.State.Version ||
		len(overdue.Timers) != 1 || overdue.Timers[0].ID != beforeCrash.Timers[0].ID {
		t.Fatalf("a live worker consumed a stopped owner's timer: %+v", overdue)
	}

	east := cluster.startWorker("east-restarted", "east")
	var arrived slg.TroopState
	waitFor(t, cluster.ctx, "recovered owner applies the overdue redirected arrival", func(ctx context.Context) error {
		state, err := game.Troop(ctx, alliance, troop)
		if err != nil {
			return err
		}
		if state.Status != slg.Arrived || state.StoredPosition != newDestination || state.Position != newDestination ||
			state.Version != redirected.Version || state.ID != troop || state.Units != 25 {
			return fmt.Errorf("unexpected arrival state: %+v", state)
		}
		arrived = state
		return nil
	})
	final := slgRecord(t, cluster.ctx, store, troop)
	if final.Authority.Entity != troop || final.Authority.Node != "east" ||
		final.Authority.Cell != "east" || final.Authority.Epoch != crossed.Authority.Epoch+1 ||
		final.Authority.Incarnation == crossed.Authority.Incarnation || final.Fencing == crossed.Fencing ||
		len(final.Timers) != 0 || final.State.ViewVersion != overdue.State.ViewVersion+1 ||
		final.State.ViewVersion != arrived.ViewVersion {
		t.Fatalf("expected one durable arrival under the recovered authority: %+v", final)
	}

	waitFor(t, cluster.ctx, "western camera receives the arrived troop exactly once", func(ctx context.Context) error {
		scene, err := game.Camera(ctx, alliance, slg.Camera{Bounds: cluster.config.Bounds, Zoom: 0})
		if err != nil {
			return err
		}
		count := 0
		for _, view := range scene.Entities {
			if view.ID == troop && view.Position == newDestination && view.Version == arrived.ViewVersion {
				count++
			}
		}
		if len(scene.Entities) != 1 || count != 1 {
			return fmt.Errorf("unexpected camera entities: %+v", scene.Entities)
		}
		return nil
	})

	// A replacement game adapter knows only the persisted route receipt.
	reconnected, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconnected.Redirect(cluster.ctx, alliance, redirect); err != nil {
		t.Fatalf("replay the redirect after arrival: %v", err)
	}
	conflicting := redirect
	conflicting.Speed++
	if err := reconnected.Redirect(cluster.ctx, alliance, conflicting); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("reuse the redirect ID for a different speed: %v", err)
	}

	east.stop()
	cluster.startWorker("east-restarted-again", "east")
	waitFor(t, cluster.ctx, "another restart does not apply the arrival twice", func(ctx context.Context) error {
		replayed, err := store.Get(ctx, troop)
		if err != nil {
			return err
		}
		if replayed.Authority.Incarnation == final.Authority.Incarnation {
			return fmt.Errorf("worker has not recovered the troop")
		}
		if replayed.State.ViewVersion != final.State.ViewVersion || replayed.State.Version != final.State.Version ||
			replayed.State.Position != newDestination || len(replayed.Timers) != 0 {
			return fmt.Errorf("arrival reprocessed: %+v", replayed)
		}
		return nil
	})
}

func slgRecord(t *testing.T, ctx context.Context, store *authority.Store, id foundation.EntityID) authority.Record {
	t.Helper()
	record, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return record
}
