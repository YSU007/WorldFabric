package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeSLGMarchPauseResumeAndAcceleration(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
	})
	store := geometryAuthorityStore(c)
	runtime, err := profilemesh.New(c.config, []string{c.west, c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	config := slg.DefaultConfig()
	config.Bounds, config.ChunkSize = c.config.Bounds, c.config.ChunkSize
	// Freeze the Profile clock at exact checkpoints. Workers use their real
	// clocks throughout, including when a canceled timer would have been due.
	clock := time.Now().UTC()
	config.Now = func() time.Time { return clock }
	game, err := slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	awaitDeadline := func(label string, at time.Time) {
		t.Helper()
		waitFor(t, c.ctx, label, func(ctx context.Context) error {
			if time.Now().Before(at) {
				return fmt.Errorf("waiting until %s", at)
			}
			return ctx.Err()
		})
	}

	const alliance = "blue"
	start := foundation.Vec2{X: -12}
	checkpoint := foundation.Vec2{X: -3}
	destination := foundation.Vec2{X: 6}
	troop, err := game.AddTroop(c.ctx, alliance, "Scouts", start, 12)
	if err != nil {
		t.Fatal(err)
	}
	// Leave time for live Worker and etcd requests under CI contention.
	// The exact profile times below still verify interpolation and deadlines.
	departure := time.Now().UTC().Add(time.Second)
	clock = departure
	if err := game.March(c.ctx, alliance, slg.MarchRequest{
		ID: "native-original", Troop: troop, Speed: 2, Waypoints: []foundation.Vec2{checkpoint, destination},
	}); err != nil {
		t.Fatal(err)
	}
	original := slgRecord(t, c.ctx, store, troop)
	requireAuthority(t, original.Authority, troop, "west", 1)
	checkMarchControlTimers(t, original.Timers, checkpoint, destination, departure.Add(4500*time.Millisecond), departure.Add(9*time.Second), nil)

	pauseAt := departure.Add(500 * time.Millisecond)
	awaitDeadline("march is in progress on the live Workers", pauseAt)
	clock = pauseAt
	pause := slg.MarchControlRequest{ID: "native-pause", Troop: troop}
	if err := game.Pause(c.ctx, "rival", pause); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("rival paused the troop: %v", err)
	}
	if err := game.Pause(c.ctx, alliance, pause); err != nil {
		t.Fatal(err)
	}
	frozen := foundation.Vec2{X: -11}
	paused := slgRecord(t, c.ctx, store, troop)
	if paused.Authority != original.Authority || paused.Fencing != original.Fencing ||
		paused.State.Position != frozen || paused.State.ViewVersion != original.State.ViewVersion+1 || len(paused.Timers) != 0 {
		t.Fatalf("pause must commit interpolated state and clear its timers atomically: %+v", paused)
	}

	c.westProcess.stop()
	c.westProcess = c.startWorker("west-restarted-while-march-paused", "west")
	awaitDeadline("original march definitely passed its canceled deadlines", original.Timers[1].At.Add(2*c.config.TickInterval))
	clock = time.Now().UTC()
	var recovered authority.Record
	waitFor(t, c.ctx, "paused march persisted across restart and both old deadlines", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, troop)
		if err != nil {
			return err
		}
		if row.Authority.Incarnation == paused.Authority.Incarnation {
			return fmt.Errorf("awaiting recovered western authority")
		}
		if !reflect.DeepEqual(row.State, paused.State) || len(row.Timers) != 0 || row.Fencing == paused.Fencing {
			return fmt.Errorf("restart or superseded deadline changed the frozen troop: %+v", row)
		}
		recovered = row
		return nil
	})
	requireAuthority(t, recovered.Authority, troop, "west", paused.Authority.Epoch+1)
	game, err = slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	beforeResume, err := game.Troop(c.ctx, alliance, troop)
	if err != nil || beforeResume.Status != slg.Paused || !beforeResume.ArrivalAt.IsZero() ||
		beforeResume.Position != frozen || beforeResume.StoredPosition != frozen || beforeResume.Units != 12 {
		t.Fatalf("reconnected Profile did not see the frozen march: %+v, %v", beforeResume, err)
	}

	restartAt := time.Now().UTC().Add(time.Second)
	clock = restartAt
	if err := game.Resume(c.ctx, alliance, slg.MarchControlRequest{ID: "native-resume", Troop: troop}); err != nil {
		t.Fatal(err)
	}
	resumed := slgRecord(t, c.ctx, store, troop)
	if resumed.Authority != recovered.Authority || resumed.State.Position != frozen ||
		resumed.State.ViewVersion != recovered.State.ViewVersion+1 {
		t.Fatalf("resume changed the frozen anchor or authority: %+v", resumed)
	}
	checkMarchControlTimers(t, resumed.Timers, checkpoint, destination, restartAt.Add(4*time.Second), restartAt.Add(8500*time.Millisecond),
		original.Timers)
	resumeView, err := game.Troop(c.ctx, alliance, troop)
	if err != nil || resumeView.Status != slg.Marching || resumeView.Version != beforeResume.Version+1 ||
		resumeView.Position != frozen || !resumeView.ArrivalAt.Equal(resumed.Timers[1].At) {
		t.Fatalf("resumed view did not use newly persisted deadlines: %+v, %v", resumeView, err)
	}

	accelerationAt := restartAt.Add(250 * time.Millisecond)
	awaitDeadline("resumed march started moving from its frozen anchor", accelerationAt)
	clock = accelerationAt
	speed := slg.MarchSpeedRequest{ID: "native-acceleration", Troop: troop, Speed: 3}
	if err := game.ChangeSpeed(c.ctx, alliance, speed); err != nil {
		t.Fatal(err)
	}
	accelerated := slgRecord(t, c.ctx, store, troop)
	if accelerated.Authority != resumed.Authority || accelerated.State.Position != (foundation.Vec2{X: -10.5}) ||
		accelerated.State.ViewVersion != resumed.State.ViewVersion+1 {
		t.Fatalf("speed change did not anchor at the resumed path's current position: %+v", accelerated)
	}
	checkMarchControlTimers(t, accelerated.Timers, checkpoint, destination, accelerationAt.Add(2500*time.Millisecond),
		accelerationAt.Add(5500*time.Millisecond), resumed.Timers)

	var arrived authority.Record
	waitFor(t, c.ctx, "the accelerated plan settles across Workers", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, troop)
		if err != nil {
			return err
		}
		if row.Authority.Node != "east" || row.State.Position != destination || len(row.Timers) != 0 {
			return fmt.Errorf("awaiting final authority, state and empty timer queue: %+v", row)
		}
		arrived = row
		return nil
	})
	requireAuthority(t, arrived.Authority, troop, "east", recovered.Authority.Epoch+1)
	if arrived.Fencing == accelerated.Fencing || arrived.State.ViewVersion != accelerated.State.ViewVersion+2 {
		t.Fatalf("expected exactly one update per surviving deadline and a fresh east fencing token: %+v", arrived)
	}
	awaitDeadline("the superseded resume deadlines also expired", resumed.Timers[1].At.Add(2*c.config.TickInterval))
	clock = time.Now().UTC()
	view, err := game.Troop(c.ctx, alliance, troop)
	if err != nil || view.Status != slg.Arrived || view.Units != 12 || view.Position != destination ||
		view.StoredPosition != destination || view.Version != resumeView.Version+1 || !view.ArrivalAt.Equal(accelerated.Timers[1].At) {
		t.Fatalf("superseded deadlines changed the final state: %+v, %v", view, err)
	}
	game, err = slg.New(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := game.ChangeSpeed(c.ctx, alliance, speed); err != nil {
		t.Fatalf("replay speed change after settlement: %v", err)
	}
	speed.Speed++
	if err := game.ChangeSpeed(c.ctx, alliance, speed); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("same command ID with different speed did not conflict: %v", err)
	}
	final := slgRecord(t, c.ctx, store, troop)
	if final.Authority != arrived.Authority || final.Fencing != arrived.Fencing ||
		!reflect.DeepEqual(final.State, arrived.State) || len(final.Timers) != 0 {
		t.Fatalf("expired timers or replay changed the settled authority: %+v", final)
	}
	verifyMarchControlJournal(t, c.ctx, store, original.Revision, accelerated, arrived)
}

func checkMarchControlTimers(t *testing.T, timers []authority.Timer, checkpoint, destination foundation.Vec2,
	checkpointAt, arrivalAt time.Time, replaced []authority.Timer,
) {
	t.Helper()
	if len(timers) != 2 || timers[0].Group == "" || timers[0].Group != timers[1].Group ||
		timers[0].Command.Vector != checkpoint || timers[1].Command.Vector != destination ||
		!timers[0].At.Equal(checkpointAt) || !timers[1].At.Equal(arrivalAt) {
		t.Fatalf("expected pending checkpoint %v at %s and arrival %v at %s: %+v",
			checkpoint, checkpointAt, destination, arrivalAt, timers)
	}
	for _, current := range timers {
		for _, old := range replaced {
			if old.ID == current.ID || old.Group != current.Group {
				t.Fatalf("old and new timers must have distinct IDs within one replaced group: %+v, %+v", old, current)
			}
		}
	}
}

func verifyMarchControlJournal(t *testing.T, ctx context.Context, store *authority.Store, since int64, planned, arrived authority.Record) {
	t.Helper()
	owners := []mesh.Authority{planned.Authority, arrived.Authority}
	count := 0
	_, err := store.ReplayJournal(ctx, since, func(entry authority.JournalEntry) error {
		if entry.Entity != arrived.Authority.Entity || !strings.HasPrefix(entry.ID, "fire-plan:") {
			return nil
		}
		if count >= len(planned.Timers) {
			return fmt.Errorf("extra fire receipt %+v", entry)
		}
		timer := planned.Timers[count]
		key, err := timer.FiringKey()
		if err != nil {
			return err
		}
		if entry.ID != key.ID || entry.Digest != key.Digest || entry.Outcome != authority.Applied ||
			entry.Owner != owners[count].Node || entry.Epoch != owners[count].Epoch ||
			entry.ViewVersion != planned.State.ViewVersion+foundation.Version(count+1) || !reflect.DeepEqual(entry.Effect, &timer.Command) {
			return fmt.Errorf("unexpected fire receipt, want %+v at owner %s: %+v", key, owners[count].Node, entry)
		}
		count++
		return nil
	})
	if err != nil || count != len(planned.Timers) {
		t.Fatalf("only the two accelerated timers may settle, got %d applied receipts: %v", count, err)
	}
}
