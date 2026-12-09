package sandbox

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	v1 "distributed_world_engine/management/v1"
)

func TestManagedLiveWorldCapacity(t *testing.T) {
	if testing.Short() || os.Getenv("WF_LIVE_WORLD_PLAYERS") == "" {
		t.Skip("set WF_LIVE_WORLD_PLAYERS=1000 or 10000 to run the managed capacity experiment")
	}
	config := DefaultLiveWorldConfig()
	config.Map = LiveMaps()[2]
	config.Workers = 4
	config.CellLayout = "grid"
	if count := os.Getenv("WF_LIVE_WORLD_WORKERS"); count != "" {
		workers, conversionErr := strconv.Atoi(count)
		if conversionErr != nil {
			t.Fatal(conversionErr)
		}
		config.Workers = workers
	}
	players, err := strconv.Atoi(os.Getenv("WF_LIVE_WORLD_PLAYERS"))
	if err != nil || (players != 1000 && players != 10_000) {
		t.Fatal("WF_LIVE_WORLD_PLAYERS must be 1000 or 10000")
	}
	config.Players, config.Movers = players, players
	config.StartMoving = os.Getenv("WF_LIVE_WORLD_START_MOVING") == "1"
	if value := os.Getenv("WF_LIVE_WORLD_TICK_MS"); value != "" {
		config.TickMS, err = strconv.Atoi(value)
		if err != nil {
			t.Fatal(err)
		}
	}
	if value := os.Getenv("WF_LIVE_WORLD_OBSERVERS"); value != "" {
		config.Observers, err = strconv.Atoi(value)
		if err != nil {
			t.Fatal(err)
		}
	}
	duration := 10 * time.Second
	if value := os.Getenv("WF_LIVE_WORLD_DURATION"); value != "" {
		duration, err = time.ParseDuration(value)
		if err != nil || duration < time.Second || duration > 65*time.Minute {
			t.Fatal("WF_LIVE_WORLD_DURATION must be at least a second and no more than 65 minutes")
		}
	}
	binaries, err := OpenBinaries(os.Getenv("WF_STUDIO_CHAOS_BINARIES"))
	if err != nil {
		t.Fatal(err)
	}
	data := t.TempDir()
	t.Setenv("TMPDIR", data)
	ctx, cancel := context.WithTimeout(context.Background(), duration+33*time.Minute)
	defer cancel()
	started := time.Now()
	updates := make(chan LiveWorldProgress, 1)
	world, err := binaries.StartLiveWorld(ctx, config, func(value LiveWorldProgress) {
		if value.State == "running" {
			select {
			case updates <- value:
			default:
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	t.Logf("provisioned %d real MMO Players, %d Workers, %d Player Observers, %d ms tick after %v", players, config.Workers,
		config.Observers, config.TickMS, time.Since(started))
	client := world.Sources()[0].(*v1.Client)
	caps, err := client.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	query := v1.TileQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Committed: true, GroupCells: true, Width: 1, Height: 1}
	if config.StartMoving {
		page, err := client.SpatialTiles(ctx, query)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("initial authoritative population %d, coverage %s, committed movers %v", page.LogicalCount,
			page.Coverage, publishedMoverCount(page))
	}
	selectedPlayer := world.population.PlayerByJoinOrder(players - 1)
	if err := world.EnsurePlayerObservation(ctx, selectedPlayer, "capacity-verifier"); err != nil {
		t.Fatal(err)
	}
	defer world.ReleasePlayerObservation(selectedPlayer, "capacity-verifier")
	renew := time.NewTicker(45 * time.Second)
	defer renew.Stop()
	opened := config.Observers
	if config.Observers < players {
		opened++
	}
	var rounds uint64
	testEnd := time.Now().Add(duration)
	steadySince := time.Time{}
	for rounds < 2 || time.Now().Before(testEnd) || !steadySince.IsZero() && time.Since(steadySince) < duration {
		select {
		case <-ctx.Done():
			t.Fatalf("capacity experiment reached timeout after %d full input rounds", rounds)
		case <-world.Done():
			t.Fatal("managed world ended before capacity experiment")
		case <-renew.C:
			if err := world.EnsurePlayerObservation(ctx, selectedPlayer, "capacity-verifier"); err != nil {
				t.Fatal(err)
			}
		case update := <-updates:
			if update.PlayersJoined != players {
				t.Fatalf("partial population: %+v", update)
			}
			if update.Rounds <= rounds {
				continue
			}
			rounds = update.Rounds
			t.Logf("input round %d: %d accepted cumulatively (%s)", rounds, update.AcceptedInput, update.Health)
			if update.AcceptedInput != rounds*uint64(players) {
				t.Fatalf("input errors during capacity test: %+v", update)
			}
			sampled := time.Now()
			root, err := client.SpatialTiles(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			if root.Coverage != v1.TileCoverageComplete || root.LogicalCount != uint64(players) {
				t.Fatalf("invalid committed population: %d with coverage %q", root.LogicalCount, root.Coverage)
			}
			movers := "unavailable"
			if root.CommittedMovers != nil {
				movers = fmt.Sprint(*root.CommittedMovers)
			}
			t.Logf("management root population %d, committed movers %s, read %v", root.LogicalCount, movers, time.Since(sampled))
			if steadySince.IsZero() {
				steadySince = time.Now()
			}
		}
	}
	frame, found := world.PlayerFrame(caps.WorldID, caps.Spaces[0].ID, selectedPlayer)
	if !found || frame.Sequence < 2 || time.Since(frame.SampledAt) > 5*time.Second {
		t.Fatalf("selected Player %d lacks a fresh actual MMO observation at measured load (sequence %d)", selectedPlayer, frame.Sequence)
	}
	t.Logf("selected Player %d has actual observation sequence %d, age %v", selectedPlayer, frame.Sequence, time.Since(frame.SampledAt))
	if sampled, recent := world.SampledPlayerObservers(time.Now()); sampled != opened {
		t.Fatalf("actual observations sampled %d of %d opened; %d recent", sampled, opened, recent)
	} else {
		t.Logf("actual observations sampled %d of %d opened; %d samples in the last 5 s", sampled, opened, recent)
	}
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}
	if items, err := os.ReadDir(data); err != nil || len(items) != 0 {
		t.Fatalf("managed world left resources: %+v, %v", items, err)
	}
}

func publishedMoverCount(page v1.SpatialTilePage) string {
	if page.CommittedMovers == nil {
		return "unavailable"
	}
	return fmt.Sprint(*page.CommittedMovers)
}
