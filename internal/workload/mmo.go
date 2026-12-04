package workload

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

type mmoScenario struct {
	*environment
	game         *mmo.Game
	players      []foundation.EntityID
	observers    []map[foundation.EntityID]struct{}
	baseEdge     crossingEdge
	crossings    []crossingEdge
	velocity     float64
	velocities   []foundation.Vec2
	results      []mmoOperation
	inputStarted []time.Time
	inputPhase   []int64
	observePhase []int64
}

func newMMO(e *environment, owners map[foundation.CellID]foundation.NodeID) (*mmoScenario, error) {
	conf := mmo.DefaultConfig()
	conf.Bounds, conf.TickInterval = e.config.bounds, e.config.tick
	conf.AOIMaxEntities = e.config.AOILimit
	if e.config.MMOAOIRadius > 0 {
		conf.AOIRadius = e.config.MMOAOIRadius
	}
	conf.Visibility = nil // Use the profile's built-in visibility rule.
	game, err := mmo.New(e.runtime, conf)
	if err != nil {
		return nil, err
	}
	var edges []crossingEdge
	if e.config.Distribution == "cross-all" {
		edges = allCrossings(e.config.cells, owners)
	}
	var baseEdge crossingEdge
	if len(edges) == 0 {
		if e.config.BalancedCrossing {
			return nil, errors.New("balanced-crossing requires at least one shared Cell edge")
		}
		baseEdge.center, baseEdge.alongX, baseEdge.span = crossing(conf.Bounds, e.config.cells)
	}
	return &mmoScenario{
		environment: e, game: game,
		players:   make([]foundation.EntityID, max(e.config.Observers, e.config.Movers)),
		observers: make([]map[foundation.EntityID]struct{}, e.config.Observers),
		baseEdge:  baseEdge, crossings: edges, velocity: min(8, 1/e.config.tick.Seconds()),
	}, nil
}

type crossingEdge struct {
	center foundation.Vec2
	alongX bool
	span   float64
	depth  float64 // Smaller cell size perpendicular to the shared edge.
}

func sharedCrossing(a, b foundation.Bounds) (crossingEdge, bool) {
	if a.Max.X == b.Min.X || b.Max.X == a.Min.X {
		lo, hi := max(a.Min.Y, b.Min.Y), min(a.Max.Y, b.Max.Y)
		if lo < hi {
			return crossingEdge{
				center: foundation.Vec2{X: max(a.Min.X, b.Min.X), Y: lo + (hi-lo)/2},
				alongX: true, span: hi - lo, depth: min(a.Max.X-a.Min.X, b.Max.X-b.Min.X),
			}, true
		}
	}
	if a.Max.Y == b.Min.Y || b.Max.Y == a.Min.Y {
		lo, hi := max(a.Min.X, b.Min.X), min(a.Max.X, b.Max.X)
		if lo < hi {
			return crossingEdge{
				center: foundation.Vec2{X: lo + (hi-lo)/2, Y: max(a.Min.Y, b.Min.Y)},
				span:   hi - lo, depth: min(a.Max.Y-a.Min.Y, b.Max.Y-b.Min.Y),
			}, true
		}
	}
	return crossingEdge{}, false
}

// Pick the longest shared edge, which maximizes room to spread the cohort.
func crossing(b foundation.Bounds, cells []partition.Cell) (foundation.Vec2, bool, float64) {
	best, alongX, span := center(b), true, 0.0
	for i, first := range cells {
		for _, second := range cells[i+1:] {
			if edge, ok := sharedCrossing(first.Bounds, second.Bounds); ok && edge.span > span {
				best, alongX, span = edge.center, edge.alongX, edge.span
			}
		}
	}
	if span == 0 {
		span = b.Max.Y - b.Min.Y
	}
	return best, alongX, span
}

// Sort by the pair of Cell IDs so topology serialization order does not
// affect a player's crossing. Prefer boundaries between distinct Workers.
func allCrossings(cells []partition.Cell, owners map[foundation.CellID]foundation.NodeID) []crossingEdge {
	ordered := slices.Clone(cells)
	slices.SortFunc(ordered, func(a, b partition.Cell) int { return cmp.Compare(a.ID, b.ID) })
	var adjacent, distributed []crossingEdge
	for i, first := range ordered {
		for _, second := range ordered[i+1:] {
			edge, ok := sharedCrossing(first.Bounds, second.Bounds)
			if !ok {
				continue
			}
			adjacent = append(adjacent, edge)
			a, b := owners[first.ID], owners[second.ID]
			if a != "" && b != "" && a != b {
				distributed = append(distributed, edge)
			}
		}
	}
	if len(distributed) != 0 {
		return distributed
	}
	return adjacent
}

func (s *mmoScenario) crossingAt(player int) (crossingEdge, float64) {
	if count := len(s.crossings); count != 0 {
		edge := s.crossings[player%count]
		// A fixed step should land within the intended adjacent cell
		// even if either side of its boundary is narrow.
		speed := min(s.velocity, edge.depth/s.config.tick.Seconds())
		// Each full pass over the edges reverses the starting side.
		if s.config.BalancedCrossing && (player/count)%2 != 0 {
			speed = -speed
		}
		return edge, speed
	}
	return s.baseEdge, s.velocity
}

func (s *mmoScenario) seed(ctx context.Context) error {
	spawnNPC := s.game.AddStaticNPC
	if s.config.NPCPatrol {
		spawnNPC = s.game.AddNPC
	}
	serial := s.config.Entities
	var setupRuntime profile.SetupSpawnRuntime
	var setupRun string
	var setupCluster uint64
	if s.config.MMOSetupSpawnBatch {
		var ok bool
		setupRuntime, ok = s.runtime.(profile.SetupSpawnRuntime)
		if !ok {
			return errors.New("ordered batch setup runtime unavailable")
		}
		start := time.Now()
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return err
		}
		setupRun = hex.EncodeToString(nonce[:])
		cluster, err := setupRuntime.PrepareSetupSpawn(ctx, setupRun, len(s.players), s.config.Entities)
		s.setup.record("setup_reservation", time.Since(start), err)
		if err != nil {
			return err
		}
		setupCluster = cluster
		serial = len(s.players)
	}
	for i := range serial {
		if err := ctx.Err(); err != nil {
			return err
		}
		position := s.seedPosition(i)
		name := "bot-" + strconv.Itoa(i)
		if i < len(s.players) {
			id, err := measure(&s.setup, "join_player", func() (foundation.EntityID, error) {
				return s.game.Join(ctx, profile.JoinRequest{Name: name, Position: position})
			})
			if err != nil {
				return err
			}
			if s.config.MMOSetupSpawnBatch && id != foundation.EntityID(i+1) {
				return errors.New("batched setup requires an empty world with one seeding bot")
			}
			s.players[i] = id
			if i < s.config.Movers {
				s.moverIDs = append(s.moverIDs, id)
			}
		} else {
			if _, err := measure(&s.setup, "spawn_npc", func() (foundation.EntityID, error) { return spawnNPC(ctx, name, position) }); err != nil {
				return err
			}
		}
		s.report.Spawned++
	}
	if s.config.MMOSetupSpawnBatch {
		if err := s.seedStaticNPCBatches(ctx, setupRuntime, setupRun, setupCluster); err != nil {
			return err
		}
		if s.config.MMOEstablishedAOI {
			return s.establishAOI(ctx)
		}
	}
	return nil
}

func (s *mmoScenario) seedPosition(i int) foundation.Vec2 {
	position := s.point()
	switch {
	case (s.config.Distribution == "cross" || s.config.Distribution == "cross-all") && i < len(s.players):
		edge, speed := s.crossingAt(i)
		position = edge.center
		spread := (s.random.Float64() - .5) * min(edge.span, 28) * .75
		displacement := speed * s.config.tick.Seconds() / 2
		if edge.alongX {
			position.X -= displacement
			position.Y += spread
		} else {
			position.Y -= displacement
			position.X += spread
		}
		return clip(s.config.bounds, position)
	case s.config.Distribution == "hotspot":
		return s.near(s.baseEdge.center, math.Min(11, s.baseEdge.span/3))
	default:
		return position
	}
}

func (s *mmoScenario) seedStaticNPCBatches(ctx context.Context, runtime profile.SetupSpawnRuntime, run string, clusterID uint64) error {
	after := foundation.EntityID(len(s.players))
	spawns := make([]mmo.StaticSpawn, 0, mesh.MaxSetupSpawnRows)
	var lastRevision int64
	for first := len(s.players); first < s.config.Entities; first += mesh.MaxSetupSpawnRows {
		if err := ctx.Err(); err != nil {
			return err
		}
		spawns = spawns[:0]
		for i := first; i < min(first+mesh.MaxSetupSpawnRows, s.config.Entities); i++ {
			spawns = append(spawns, mmo.StaticSpawn{Name: "bot-" + strconv.Itoa(i), Position: s.seedPosition(i)})
		}
		start := time.Now()
		through, revision, err := s.game.SeedStaticNPCs(ctx, runtime, run, clusterID, after, spawns)
		s.setup.record("spawn_npc_batch", time.Since(start), err)
		if err != nil {
			return err
		}
		after, lastRevision = through, revision
		s.report.Spawned += len(spawns)
	}
	_, err := measure(&s.setup, "setup_projection_barrier", func() (struct{}, error) {
		return struct{}{}, runtime.WaitSetupProjection(ctx, run, clusterID, lastRevision)
	})
	if err == nil {
		s.report.MMOSetupProjectionRevision = lastRevision
	}
	return err
}

func (s *mmoScenario) step(ctx context.Context, round int) {
	s.submitInputs(ctx, round)
	if ctx.Err() != nil {
		return
	}
	start := time.Now()
	err := s.game.Step(ctx)
	s.work.recordMMO("profile_tick", completeMMOOperation(ctx, start, err))
	if len(s.observers) == 0 || ctx.Err() != nil {
		return
	}
	observeStarted := time.Now()
	defer func() {
		s.observePhase = append(s.observePhase, int64(time.Since(observeStarted)))
	}()
	observe := s.game.Observe
	if s.config.BatchAOI {
		start := time.Now()
		frame, err := s.openMeasuredSupplierFrame(ctx, round)
		s.work.recordMMO("observation_frame", completeMMOOperation(ctx, start, err))
		if err != nil {
			return
		}
		observe = frame.Observe
	}
	s.runOperations(ctx, "observe", len(s.observers), func(i int) mmoOperation {
		seen := s.observers[i]
		start := time.Now()
		views, err := observe(ctx, s.players[i], seen)
		outcome := completeMMOOperation(ctx, start, err)
		if err != nil {
			return outcome
		}
		if seen == nil {
			seen = make(map[foundation.EntityID]struct{}, len(views))
			s.observers[i] = seen
		} else {
			clear(seen)
		}
		for _, view := range views {
			seen[view.ID] = struct{}{}
		}
		outcome.visible = len(views)
		return outcome
	}, nil)
}

func (s *mmoScenario) openMeasuredSupplierFrame(ctx context.Context, round int) (*mmo.ObservationFrame, error) {
	if !s.config.mesh.ReplicaSupplierSnapshot {
		return s.openMeasuredFrame(ctx, round)
	}
	var timing [profilemesh.SupplierPhaseCount]time.Duration
	record := func(phase profilemesh.SupplierCapturePhase, elapsed time.Duration) {
		timing[phase] += elapsed
	}
	frame, err := s.openMeasuredFrame(profilemesh.WithSupplierCaptureTiming(ctx, record), round)
	for phase, path := range [...]string{"supplier_manifest", "supplier_pull", "supplier_assemble", "supplier_confirm"} {
		if elapsed := timing[phase]; elapsed > 0 {
			// These measurements are stage elapsed time. The parent frame
			// owns the outcome because confirm may invalidate a full capture.
			s.work.record(path, elapsed, nil)
		}
	}
	return frame, err
}

func (s *mmoScenario) submitInputs(ctx context.Context, round int) {
	if len(s.moverIDs) == 0 || ctx.Err() != nil {
		return
	}
	start := time.Now()
	recovery := s.report.MMORoundRecovery
	preset := recovery != nil || min(s.config.Parallelism, len(s.moverIDs)) > 1
	if preset {
		if s.velocities == nil {
			s.velocities = make([]foundation.Vec2, len(s.moverIDs))
		}
		// Match the serial random stream in mover order before dispatch.
		for i := range s.velocities {
			s.velocities[i] = s.velocityAt(round, i)
		}
	}
	requestID := intent("input", round)
	apply := func(attemptCtx context.Context, i int) mmoOperation {
		var velocity foundation.Vec2
		if preset {
			velocity = s.velocities[i]
		} else {
			velocity = s.velocityAt(round, i)
		}
		input := profile.InputRequest{ID: requestID, Velocity: velocity}
		start := time.Now()
		err := s.game.Input(attemptCtx, s.moverIDs[i], input)
		return completeMMOOperation(attemptCtx, start, err)
	}
	initial := func(i int) mmoOperation { return apply(ctx, i) }
	var beforeRecord func([]mmoOperation)
	if recovery != nil {
		if len(s.inputStarted) != len(s.moverIDs) {
			s.inputStarted = make([]time.Time, len(s.moverIDs))
		}
		initial = func(i int) mmoOperation {
			s.inputStarted[i] = time.Now()
			return apply(ctx, i)
		}
		beforeRecord = func(results []mmoOperation) {
			retryCtx := ctx
			if deadline, limited := ctx.Deadline(); limited && len(s.observers) > 0 {
				// Leave time for the original observation phase in the slot.
				reserve := min(250*time.Millisecond, s.config.roundInterval/10)
				var cancel context.CancelFunc
				retryCtx, cancel = context.WithDeadline(ctx, deadline.Add(-reserve))
				defer cancel()
			}
			replayed, recovered := replayMMOInputs(retryCtx, results, s.config.Parallelism, s.inputStarted, apply)
			recovery.InputReplays += replayed
			recovery.InputsRecovered += recovered
		}
	}
	s.runOperations(ctx, "input", len(s.moverIDs), initial, beforeRecord)
	s.inputPhase = append(s.inputPhase, int64(time.Since(start)))
}

func (s *mmoScenario) velocityAt(round, player int) foundation.Vec2 {
	switch s.config.Distribution {
	case "cross", "cross-all":
		edge, v := s.crossingAt(player)
		if round%2 == 1 {
			v = -v
		}
		if edge.alongX {
			return foundation.Vec2{X: v}
		}
		return foundation.Vec2{Y: v}
	case "walk", "hotspot":
		direction := s.random.Float64() * 2 * math.Pi
		sin, cos := math.Sincos(direction)
		return foundation.Vec2{X: cos * s.velocity, Y: sin * s.velocity}
	default:
		return foundation.Vec2{X: 2}
	}
}
