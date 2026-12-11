package sandbox

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/workload"
	"distributed_world_engine/management/hostedplayer"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
)

func TestLiveWorldConfigLimits(t *testing.T) {
	config := DefaultLiveWorldConfig()
	if err := config.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*LiveWorldConfig){
		func(c *LiveWorldConfig) { c.Workers = 9 },
		func(c *LiveWorldConfig) { c.Players = 10_001 },
		func(c *LiveWorldConfig) { c.Movers = c.Players + 1 },
		func(c *LiveWorldConfig) { c.Origin.X = 1e30 },
		func(c *LiveWorldConfig) { c.InputIntervalMS = 20 },
		func(c *LiveWorldConfig) { c.MinSpeed = 13 },
		func(c *LiveWorldConfig) { c.Map.ID = "" },
		func(c *LiveWorldConfig) { c.Map.Name = "invalid\nmap" },
		func(c *LiveWorldConfig) { c.Seed = 1 << 53 },
	} {
		bad := config
		change(&bad)
		if err := bad.Validate(); err == nil {
			t.Fatalf("accepted over-budget configuration: %+v", bad)
		}
	}
}

func TestManagedLiveWorldSpawnsContinuouslyMovingMMOPlayers(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("provide real Sandbox binaries via make studio-chaos-test")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	data := t.TempDir()
	t.Setenv("TMPDIR", data)
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()

	config := DefaultLiveWorldConfig()
	config.Origin = foundation.Vec2{X: -200, Y: -64}
	config.Map.Height = 192
	updates := make(chan LiveWorldProgress, 128)
	world, err := binaries.StartLiveWorld(ctx, config, func(value LiveWorldProgress) {
		select {
		case updates <- value:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	sources := world.Sources()
	if len(sources) != config.Workers {
		t.Fatalf("expected %d Workers, got %d", config.Workers, len(sources))
	}
	caps, err := sources[0].Capabilities(ctx)
	if err != nil || caps.Mode != "durable-mesh" || len(caps.Spaces) != 1 || string(caps.WorldID) != "live-"+world.ID() {
		t.Fatalf("unexpected live Management capability: %+v, %v", caps, err)
	}
	firstPosition := make(map[foundation.EntityID]foundation.Vec2)
	var joined, changed int
	var rounds uint64
	readyCounts := make(map[int]bool)
	spawnCounts := make(map[int]bool)
	for changed < config.Players || rounds < 2 {
		select {
		case update := <-updates:
			switch update.State {
			case "starting":
				readyCounts[update.WorkersReady] = true
			case "spawning":
				spawnCounts[update.PlayersJoined] = true
			}
			joined = update.PlayersJoined
			if update.Rounds == 0 {
				continue
			}
			rounds = update.Rounds
			seen := make(map[foundation.EntityID]bool)
			changed = 0
			for _, source := range sources {
				snapshot, err := source.Snapshot(ctx, v1.Query{World: caps.WorldID, Space: caps.Spaces[0].ID, Bounds: config.bounds(), Limit: 256})
				if err != nil {
					t.Fatal(err)
				}
				for _, player := range snapshot.Entities {
					if seen[player.ID] || player.Kind != mmo.KindPlayer || player.Epoch == 0 {
						t.Fatalf("unexpected entity in authoritative snapshot: %+v", player)
					}
					seen[player.ID] = true
					if first, ok := firstPosition[player.ID]; !ok {
						firstPosition[player.ID] = player.Position
					} else if first != player.Position {
						changed++
					}
				}
			}
		case <-ctx.Done():
			t.Fatalf("timed out after %d rounds: %d joined, %d changed", rounds, joined, changed)
		}
	}
	if joined != config.Players || len(firstPosition) != config.Players {
		t.Fatalf("joined %d, observed %d, requested %d", joined, len(firstPosition), config.Players)
	}
	for ready := 1; ready <= config.Workers; ready++ {
		if !readyCounts[ready] {
			t.Fatalf("missing actual readiness progress %d of %d", ready, config.Workers)
		}
	}
	for count := 0; count <= config.Players; count++ {
		if !spawnCounts[count] {
			t.Fatalf("missing actual spawn progress %d of %d", count, config.Players)
		}
	}
	t.Logf("%d Worker readiness changes and %d successful MMO Join progress events", len(readyCounts), len(spawnCounts)-1)

	t.Logf("%d MMO Players changed Runtime position across %d managed Workers", changed, len(sources))
	if err := world.Close(); err != nil {
		t.Fatal(err)
	}
	if items, err := os.ReadDir(data); err != nil || len(items) != 0 {
		t.Fatalf("managed world left resources: %+v, %v", items, err)
	}
}

func TestManagedLiveWorldMovesPlayerAcrossPersistentAuthority(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("provide real Sandbox binaries via make studio-chaos-test")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	config := DefaultLiveWorldConfig()
	config.Scenario, config.Players, config.Movers, config.Observers = LiveCrossCell, 2, 2, 2
	world, err := binaries.StartLiveWorld(ctx, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()

	const player foundation.EntityID = 2
	left, right := world.Sources()[0].(*v1.Client), world.Sources()[1].(*v1.Client)
	caps, err := left.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	space := caps.Spaces[0].ID
	written := time.NewTicker(50 * time.Millisecond)
	defer written.Stop()
	for {
		detail, err := right.Entity(ctx, caps.WorldID, space, player)
		if err == nil && detail.Kind == mmo.KindPlayer && detail.Epoch == 2 &&
			detail.SpatialCell == "cell-1" && detail.AuthorityWorker == "node-1" && detail.Position.X >= config.Map.Width/2 {
			page, err := left.Events(ctx, v1.EventQuery{World: caps.WorldID, Space: space, Entity: player,
				Worker: "node-0", Type: runtimeevents.HandoffStage})
			if err != nil {
				t.Fatal(err)
			}
			for _, event := range page.Events {
				if event.EntityID == player && event.MigrationID != "" && event.Epoch == detail.Epoch &&
					event.EventOrigin == v1.NativeRuntimeEvent {
					t.Logf("Player %d crossed cell-0 → cell-1 with authority node-1, Epoch %d, native migration %s", player, detail.Epoch, event.MigrationID)
					return
				}
			}
		}
		select {
		case <-written.C:
		case <-ctx.Done():
			t.Fatalf("no matching real handoff and authoritative state: detail=%+v error=%v", detail, err)
		}
	}
}

func TestManagedLiveWorldProtocolBotConsumesActualGatewayAOI(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("provide real Sandbox binaries via make studio-chaos-test")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	config := DefaultLiveWorldConfig()
	config.Players, config.Movers, config.Observers, config.GatewayPlayers = 2, 2, 2, 1
	config.AOIRadius, config.AOIHysteresis, config.AOIMaxEntities = 24, 5, 32
	updates := make(chan LiveWorldProgress, 8)
	world, err := binaries.StartLiveWorld(ctx, config, func(progress LiveWorldProgress) {
		select {
		case updates <- progress:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	if world.gateway == nil || len(world.gateway.bots) != 1 {
		t.Fatal("Gateway Bot session was not created")
	}
	id := world.gateway.bots[0].id
	caps, err := world.Sources()[0].Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var firstPosition foundation.Vec2
	var firstSequence uint64
	type mirroredSample struct {
		first, last uint64
	}
	reads := make(chan mirroredSample, 2)
	for range 2 {
		go func() {
			var sequences mirroredSample
			ticker := time.NewTicker(25 * time.Millisecond)
			defer ticker.Stop()
			// The initial read window can end before the next configured Gateway input.
			// Keep both readers active until they see an advance or the test deadline expires.
			for samples := 0; samples < 40 || sequences.last <= sequences.first; samples++ {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
				sample, present := world.PlayerFrame(caps.WorldID, caps.Spaces[0].ID, id)
				if !present {
					continue
				}
				if sequences.first == 0 {
					sequences.first = sample.Sequence
				}
				sequences.last = sample.Sequence
			}
			reads <- sequences
		}()
	}
	check := time.NewTicker(100 * time.Millisecond)
	defer check.Stop()
	for {
		frame, exists := world.PlayerFrame(caps.WorldID, caps.Spaces[0].ID, id)
		if exists && frame.Configuration.Entity == id && frame.Geometry.Valid() {
			if frame.Geometry.Radius != 24 || frame.Geometry.ExitRadius != 29 ||
				frame.Configuration.Effective.MaxEntities != 32 {
				t.Fatalf("Gateway reports different effective Player AOI geometry or membership cap: %+v", frame)
			}
			if firstSequence == 0 {
				firstPosition, firstSequence = frame.Geometry.Center, frame.Sequence
			}
			report, found, err := world.GatewayPlayerObserver(ctx, id)
			if err != nil || !found {
				t.Fatalf("missing exact Gateway Observer: %v", err)
			}
			if report.Membership != nil && report.Membership.Sequence == frame.Sequence &&
				frame.Sequence > firstSequence && frame.Geometry.Center != firstPosition {
				members := make(map[string]bool, len(report.Membership.Visible))
				for _, observed := range report.Membership.Visible {
					members[observed] = true
				}
				for _, observed := range frame.Visible {
					if !members[strconv.FormatUint(uint64(observed.ID), 10)] {
						t.Fatalf("mirrored entity %d was absent from the real Gateway observation", observed.ID)
					}
				}
				if len(members) != len(frame.Visible) {
					t.Fatalf("mirrored observer retained %d of %d protocol members", len(frame.Visible), len(members))
				}
				for range 2 {
					select {
					case result := <-reads:
						if result.last <= result.first {
							t.Fatalf("concurrent mirror reader did not observe continuing protocol sequence: %+v", result)
						}
					case <-ctx.Done():
						t.Fatal("mirror readers did not complete")
					}
				}
				t.Logf("real Gateway session %d sent a moving Player AOI baseline at sequence %d under two concurrent mirror readers", id, frame.Sequence)
				return
			}
		}
		select {
		case <-check.C:
		case <-ctx.Done():
			t.Fatalf("no continuing protocol sample for Gateway Player %d (first sequence %d)", id, firstSequence)
		}
	}
}

func TestManagedLiveWorldObserverEditsPublishNativeMembershipChanges(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("provide real Sandbox binaries via make studio-chaos-test")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	config := DefaultLiveWorldConfig()
	config.Scenario, config.Players, config.Movers, config.Observers = workload.LiveAOIStress, 10, 10, 10
	config.AOIRadius = 64
	world, err := binaries.StartLiveWorld(ctx, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	id := world.population.PlayerByJoinOrder(2)
	worldID, space := world.cluster.config.World, world.cluster.config.Space
	wait := func(message string, condition func() bool) {
		t.Helper()
		clock := time.NewTicker(100 * time.Millisecond)
		defer clock.Stop()
		for {
			if condition() {
				return
			}
			select {
			case <-clock.C:
			case <-ctx.Done():
				t.Fatal(message)
			}
		}
	}
	wait("Player did not obtain the actual full-radius observation", func() bool {
		frame, ok := world.PlayerFrame(worldID, space, id)
		return ok && len(frame.Visible) > 2
	})
	before, _, err := world.PlayerObservation(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	radius, hysteresis := 0.5, 0.0
	smaller, err := world.ConfigurePlayerObservation(ctx, profile.PlayerObserverConfigurationRequest{Entity: id,
		ExpectedRevision: before.Revision, Override: profile.PlayerAOIOverride{Radius: &radius, Hysteresis: &hysteresis}})
	if err != nil || smaller.Configuration.Revision != before.Revision+1 {
		t.Fatalf("failed to configure actual Profile observation: %+v, %v", smaller, err)
	}
	var left, entered, configs int
	wait("Runtime did not emit an actual AOI Leave for the configured Player", func() bool {
		page, err := world.PlayerObserverEvents(ctx, v1.EventQuery{World: worldID, Space: space, Worker: hostedplayer.EventSource,
			PlayerObserverEntity: id}, world.ID())
		if err != nil {
			t.Fatal(err)
		}
		left, configs = 0, 0
		for _, event := range page.Events {
			if event.EventOrigin != v1.NativeRuntimeEvent {
				t.Fatalf("unexpected event origin: %+v", event)
			}
			switch event.Type {
			case runtimeevents.AOILeft:
				left++
			case runtimeevents.ObserverConfigurationChanged:
				configs++
			}
		}
		return left > 0 && configs == 1
	})
	_, err = world.ConfigurePlayerObservation(ctx, profile.PlayerObserverConfigurationRequest{Entity: id, ExpectedRevision: smaller.Configuration.Revision})
	if err != nil {
		t.Fatal(err)
	}
	wait("Runtime did not emit an actual AOI Enter on resetting the override", func() bool {
		page, err := world.PlayerObserverEvents(ctx, v1.EventQuery{World: worldID, Space: space, Worker: hostedplayer.EventSource,
			PlayerObserverEntity: id}, world.ID())
		if err != nil {
			t.Fatal(err)
		}
		entered = 0
		for _, event := range page.Events {
			if event.EventOrigin == v1.NativeRuntimeEvent && event.Type == runtimeevents.AOIEntered {
				entered++
			}
		}
		return entered > 0
	})
	t.Logf("actual Observer Player %d published %d native Leave and %d native Enter events", id, left, entered)
}

func TestManagedLiveWorldCancelledDuringSpawnCleansAllProcesses(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if testing.Short() || dir == "" {
		t.Skip("provide the real managed sandbox binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	data := t.TempDir()
	t.Setenv("TMPDIR", data)
	history := &ProcessHistory{}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var cancelled bool
	world, err := binaries.WithProcessHistory(history).StartLiveWorld(ctx, DefaultLiveWorldConfig(), func(progress LiveWorldProgress) {
		if progress.PlayersJoined == 1 {
			cancelled = true
			cancel()
		}
	})
	if world != nil {
		world.Close()
		t.Fatal("cancelled world started")
	}
	if !cancelled || err == nil {
		t.Fatalf("expected cancellation after a committed admission, cancelled=%v err=%v", cancelled, err)
	}
	entries, err := os.ReadDir(data)
	if err != nil || len(entries) != 0 {
		t.Fatalf("cancelled world left temporary resources: %v %v", entries, err)
	}
	events, dropped := history.Snapshot()
	if dropped != 0 {
		t.Fatalf("%d process events were lost", dropped)
	}
	started := map[int]bool{}
	exited := map[int]bool{}
	for _, event := range events {
		switch event.State {
		case "started":
			started[event.Ordinal] = true
		case "exited":
			exited[event.Ordinal] = true
		}
	}
	if len(started) != 4 || len(exited) != len(started) {
		t.Fatalf("expected each etcd, Coordinator and Worker process to exit: %+v", events)
	}
	for ordinal := range started {
		if !exited[ordinal] {
			t.Fatalf("owned process %d did not exit: %+v", ordinal, events)
		}
	}
}

func TestManagedLiveWorldCompactsStorageWhilePlayersMove(t *testing.T) {
	if testing.Short() || os.Getenv("WF_LIVE_WORLD_STORAGE_E2E") != "1" {
		t.Skip("enable the managed storage history test")
	}
	binaries, err := OpenBinaries(os.Getenv("WF_STUDIO_CHAOS_BINARIES"))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	config := DefaultLiveWorldConfig()
	config.Players, config.Movers, config.Observers = 100, 100, 64
	progress := make(chan LiveWorldProgress, 1)
	world, err := binaries.StartLiveWorld(ctx, config, func(value LiveWorldProgress) {
		select {
		case progress <- value:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()

	var afterCompaction uint64
	for {
		select {
		case <-ctx.Done():
			t.Fatal("no observed compaction followed by another accepted MMO input round")
		case next := <-progress:
			if next.Rounds == 0 {
				continue
			}
			if afterCompaction > 0 && next.AcceptedInput > afterCompaction {
				t.Logf("compaction observed at %d acknowledged inputs, rising to %d", afterCompaction, next.AcceptedInput)
				return
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+world.cluster.storageAddr+"/metrics", nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := world.cluster.http.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(io.LimitReader(response.Body, 2<<20))
			response.Body.Close()
			if err != nil || response.StatusCode != http.StatusOK {
				t.Fatalf("read etcd metrics: HTTP %d, %v", response.StatusCode, err)
			}
			for _, line := range strings.Split(string(body), "\n") {
				if value, ok := strings.CutPrefix(line, "etcd_debugging_mvcc_db_compaction_last "); ok {
					last, err := strconv.ParseFloat(value, 64)
					if err != nil {
						t.Fatal(err)
					}
					if last > 0 {
						afterCompaction = next.AcceptedInput
					}
					break
				}
			}
		}
	}
}

func TestManagedLiveWorldRestartsOnlyOwnedWorkerAndKeepsPlayerObservation(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if testing.Short() || dir == "" {
		t.Skip("provide the real managed sandbox binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	config := DefaultLiveWorldConfig()
	config.Players, config.Movers, config.Observers = 6, 6, 6
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	history := &ProcessHistory{}
	world, err := binaries.WithProcessHistory(history).StartLiveWorld(ctx, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()

	client := world.Sources()[0].(*v1.Client)
	caps, err := client.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	worldID, spaceID := caps.WorldID, caps.Spaces[0].ID
	const id foundation.EntityID = 1
	before, err := client.Entity(ctx, worldID, spaceID, id)
	if err != nil {
		t.Fatal(err)
	}
	findFrame := func(previous uint64) mmo.PlayerObservationFrame {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			frame, ok := world.PlayerFrame(worldID, spaceID, id)
			if ok && frame.Sequence > previous {
				return frame
			}
			select {
			case <-ctx.Done():
				t.Fatal("actual Player Observer did not advance")
			case <-ticker.C:
			}
		}
	}
	first := findFrame(0)
	if err := world.RestartWorker(ctx, "outside-managed-world"); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("external worker name was not refused: %v", err)
	}
	if err := world.RestartWorker(ctx, before.AuthorityWorker); err != nil {
		t.Fatal(err)
	}
	after := findFrame(first.Sequence)
	current, err := client.Entity(ctx, worldID, spaceID, id)
	if err != nil || before.ID != current.ID || current.Epoch < before.Epoch {
		t.Fatalf("wrong entity after managed Worker restart: before=%+v current=%+v err=%v", before, current, err)
	}
	events, dropped := history.Snapshot()
	if len(events) != 6 || dropped != 0 || events[4].State != "exited" || events[5].State != "started" ||
		events[4].Role != string(before.AuthorityWorker) || events[5].Role != events[4].Role {
		t.Fatalf("expected exactly one same-world Worker replacement: %+v", events)
	}
	t.Logf("same Player %d continued from observation %d to %d after managed %s restart", id, first.Sequence, after.Sequence, before.AuthorityWorker)
}

func TestManagedLiveWorldLeasesARealObserverForAnUnobservedPlayer(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if testing.Short() || dir == "" {
		t.Skip("provide the real managed sandbox binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	config := DefaultLiveWorldConfig()
	config.Players, config.Movers, config.Observers = 6, 6, 0
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	world, err := binaries.StartLiveWorld(ctx, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	id := world.population.PlayerByJoinOrder(4)
	if _, ok := world.PlayerFrame(world.cluster.config.World, world.cluster.config.Space, id); ok {
		t.Fatal("unobserved Player unexpectedly had a retained frame")
	}
	for i := 1; i <= 4; i++ {
		if err := world.EnsurePlayerObservation(ctx, world.population.PlayerByJoinOrder(i), "first"); err != nil {
			t.Fatal(err)
		}
	}
	if err := world.EnsurePlayerObservation(ctx, world.population.PlayerByJoinOrder(5), "first"); !errors.Is(err, profile.ErrCapacity) {
		t.Fatalf("unbounded observer lease: %v", err)
	}
	if err := world.EnsurePlayerObservation(ctx, id, "second"); err != nil {
		t.Fatalf("renewing the existing observer consumed another lease: %v", err)
	}
	world.ReleasePlayerObservation(id, "first")
	if world.PlayerObserverCount() != 4 {
		t.Fatal("releasing one observer consumer discarded the other consumer's projection")
	}
	world.ReleasePlayerObservation(world.population.PlayerByJoinOrder(2), "first")
	if err := world.EnsurePlayerObservation(ctx, world.population.PlayerByJoinOrder(5), "first"); err != nil {
		t.Fatalf("switching away did not release capacity: %v", err)
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		frame, ok := world.PlayerFrame(world.cluster.config.World, world.cluster.config.Space, id)
		if ok && frame.Sequence > 1 && frame.Geometry.Radius > 0 {
			t.Logf("Player %d consumed real observation %d with %d open observers", id, frame.Sequence, world.PlayerObserverCount())
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("leased MMO observer did not produce real frames")
		case <-ticker.C:
		}
	}
}

func TestManagedLiveWorldKeyboardLeaseExcludesBotInputAndExpires(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if testing.Short() || dir == "" {
		t.Skip("provide the real managed sandbox binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	config := DefaultLiveWorldConfig()
	config.Players, config.Movers, config.Observers = 6, 6, 6
	config.InputIntervalMS = 300
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	world, err := binaries.StartLiveWorld(ctx, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	id := world.population.PlayerByJoinOrder(0)
	enter := workload.LivePlayerControl{Player: id, Action: "keyboard-enter"}
	token, err := world.ControlPlayer(ctx, enter)
	if err != nil || token == "" {
		t.Fatalf("keyboard lease could not be granted: %q %v", token, err)
	}
	if _, err := world.ControlPlayer(ctx, enter); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("second keyboard lease should be rejected: %v", err)
	}
	client := world.Sources()[0].(*v1.Client)
	command := workload.LivePlayerControl{Player: id, Action: "keyboard-move", Direction: foundation.Vec2{X: 1},
		Token: token, Sequence: 1}
	if _, err := world.ControlPlayer(ctx, command); err != nil {
		t.Fatal(err)
	}
	if _, err := world.ControlPlayer(ctx, command); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("replayed input sequence should be rejected: %v", err)
	}
	for i := 2; i < 6; i++ {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
		command.Sequence = uint32(i)
		if _, err := world.ControlPlayer(ctx, command); err != nil {
			t.Fatal(err)
		}
		current, err := client.Entity(ctx, world.cluster.config.World, world.cluster.config.Space, id)
		if err != nil || current.Velocity == nil || *current.Velocity != (foundation.Vec2{X: config.MaxSpeed}) {
			t.Fatalf("automatic input overwrote the leased Player or velocity is missing: %+v, %v", current, err)
		}
	}
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(time.Second):
	}
	command.Sequence++
	if _, err := world.ControlPlayer(ctx, command); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("expired keyboard token was accepted: %v", err)
	}
	for {
		current, err := client.Entity(ctx, world.cluster.config.World, world.cluster.config.Space, id)
		if err == nil && current.Velocity != nil && *current.Velocity != (foundation.Vec2{X: config.MaxSpeed}) &&
			*current.Velocity != (foundation.Vec2{}) {
			t.Logf("Player %d returned to real automatic input after the keyboard lease expired", id)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Bot input did not resume: %+v, %v", current, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestManagedLiveWorldPresetsRunOnRealCompatibleMaps(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if testing.Short() || dir == "" {
		t.Skip("provide the real managed sandbox binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	maps := LiveMaps()
	for index, preset := range LivePresets() {
		t.Run(preset.ID, func(t *testing.T) {
			config := DefaultLiveWorldConfig()
			config.Map = maps[index%len(maps)]
			config.Scenario = preset.ID
			config.Players, config.Movers, config.Observers = 10, 10, 4
			config.InputIntervalMS = 400
			if config.Map.ID == "massive-sparse-world" {
				config.Origin = foundation.Vec2{X: -750_000, Y: 250_000}
				config.Map.Height = 640_000
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			progress := make(chan LiveWorldProgress, 8)
			world, err := binaries.StartLiveWorld(ctx, config, func(update LiveWorldProgress) {
				select {
				case progress <- update:
				default:
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			defer world.Close()
			worker := world.Sources()[0].(*v1.Client)
			caps, err := worker.Capabilities(ctx)
			if err != nil || len(caps.Spaces) != 1 || caps.Spaces[0].Bounds != config.bounds() {
				t.Fatalf("map differs from the Runtime state: %+v, %v", caps.Spaces, err)
			}
			for {
				select {
				case <-ctx.Done():
					t.Fatal("no real workload rounds on the configured map")
				case current := <-progress:
					if current.AcceptedInput < 2*uint64(config.Movers) {
						continue
					}
					root, err := worker.SpatialTiles(ctx, v1.TileQuery{
						World: caps.WorldID, Space: caps.Spaces[0].ID, Committed: true, GroupCells: true, Width: 1, Height: 1,
					})
					if err != nil || root.Coverage != v1.TileCoverageComplete || root.LogicalCount != 10 || len(root.CellPopulations) != 2 {
						t.Fatalf("actual committed region differs from the preset configuration: %+v, %v", root, err)
					}
					t.Logf("%s ran with %d real Players, %d accepted inputs and Bounds %+v", preset.ID, root.LogicalCount, current.AcceptedInput, root.WorldBounds)
					return
				}
			}
		})
	}
}

func TestManagedLiveWorldProcessesStayIsolated(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("provide real Sandbox binaries via make studio-live-world-test")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	parent, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	config := DefaultLiveWorldConfig()
	config.Players, config.Movers, config.Observers = 4, 4, 2
	one, err := binaries.StartLiveWorld(parent, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	config.Players, config.Movers, config.Observers = 6, 6, 3
	progress := make(chan LiveWorldProgress, 1)
	two, err := binaries.StartLiveWorld(parent, config, func(update LiveWorldProgress) {
		select {
		case progress <- update:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer two.Close()
	if one.ID() == two.ID() || one.cluster.storageAddr == two.cluster.storageAddr {
		t.Fatal("managed worlds reused a Runtime or its storage endpoint")
	}
	oneCaps, err := one.Sources()[0].Capabilities(parent)
	if err != nil {
		t.Fatal(err)
	}
	client := two.Sources()[0].(*v1.Client)
	twoCaps, err := client.Capabilities(parent)
	if err != nil {
		t.Fatal(err)
	}
	if oneCaps.WorldID == twoCaps.WorldID || oneCaps.InstanceID == twoCaps.InstanceID {
		t.Fatal("managed worlds reused an observation scope")
	}
	if err := one.Close(); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case <-parent.Done():
			t.Fatal("second world stopped producing accepted movement after stopping the first")
		case update := <-progress:
			if update.Rounds < 2 || update.AcceptedInput != uint64(6)*update.Rounds {
				continue
			}
			current, err := client.SpatialTiles(parent, v1.TileQuery{
				World: twoCaps.WorldID, Space: twoCaps.Spaces[0].ID, Committed: true, Width: 1, Height: 1,
			})
			if err != nil || current.LogicalCount != 6 || current.Coverage != v1.TileCoverageComplete {
				t.Fatalf("remaining world lost its independent population: %+v, %v", current, err)
			}
			return
		}
	}
}

func TestManagedLiveWorldCountsPlayersSeparatelyFromRuntimeNPC(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("provide real Sandbox binaries via make studio-live-world-test")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	config := DefaultLiveWorldConfig()
	config.Players, config.Movers, config.Observers = 4, 4, 4
	world, err := binaries.StartLiveWorld(ctx, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer world.Close()
	endpoints := make([]string, 0, len(world.nodes))
	for _, node := range world.nodes {
		endpoints = append(endpoints, "http://"+node.gameAddr)
	}
	runtime, err := profilemesh.New(world.cluster.config, endpoints, world.cluster.http)
	if err != nil {
		t.Fatal(err)
	}
	npc, err := runtime.Spawn(ctx, entity.Spec{Kind: mmo.KindNPC, Position: foundation.Vec2{X: 8, Y: 8}})
	if err != nil || npc == 0 {
		t.Fatalf("actual runtime NPC admission failed: %d, %v", npc, err)
	}
	worldID, spaceID := world.Scope()
	client := world.Sources()[0].(*v1.Client)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		whole := v1.TileQuery{World: worldID, Space: spaceID, Committed: true, Width: 1, Height: 1}
		all, allErr := client.SpatialTiles(ctx, whole)
		whole.Kind = mmo.KindPlayer
		players, playerErr := client.SpatialTiles(ctx, whole)
		if allErr == nil && playerErr == nil && all.LogicalCount == 5 {
			if players.EntityKind != mmo.KindPlayer || players.LogicalCount != 4 || world.PlayerRoster(0, 64).Total != 4 {
				t.Fatalf("NPC changes the separate MMO Player count: %d logical, %d Player", all.LogicalCount, players.LogicalCount)
			}
			t.Logf("complete real population %d includes %d MMO Players and NPC %d", all.LogicalCount, players.LogicalCount, npc)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("count did not include actual NPC: %v, %v", allErr, playerErr)
		case <-ticker.C:
		}
	}
}
