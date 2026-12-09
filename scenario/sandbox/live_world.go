package sandbox

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/internal/workload"
	"distributed_world_engine/management/hostedplayer"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

const (
	LiveRandomWalk = workload.LiveRandomWalk
	LiveCrossCell  = workload.LiveCrossCell
)

type LivePreset struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

func LivePresets() []LivePreset {
	return []LivePreset{
		{LiveRandomWalk, "Multi-worker Random Walk"},
		{LiveCrossCell, "Cross-cell Traffic"},
		{workload.LiveDynamicHotspots, "Dynamic Hotspots"},
		{workload.LiveCityMigration, "City Migration"},
		{workload.LiveAOIStress, "AOI Stress World"},
		{workload.LiveLivingMMO, "Living MMO World"},
	}
}

var ErrLiveWorldConfig = errors.New("invalid live world configuration")

type LiveMap struct {
	ID        string  `json:"id"`
	Name      string  `json:"name"`
	Width     float64 `json:"width"`
	Height    float64 `json:"height"`
	ChunkSize float64 `json:"chunkSize"`
}

func LiveMaps() []LiveMap {
	return []LiveMap{
		{ID: "small-arena", Name: "Small Arena", Width: 256, Height: 256, ChunkSize: 16},
		{ID: "multi-cell-town", Name: "Multi-cell Town", Width: 1000, Height: 1000, ChunkSize: 16},
		{ID: "open-world", Name: "Open World", Width: 10_000, Height: 10_000, ChunkSize: 32},
		{ID: "large-continent", Name: "Large Continent", Width: 100_000, Height: 100_000, ChunkSize: 64},
		{ID: "massive-sparse-world", Name: "Massive Sparse World", Width: 1_000_000, Height: 1_000_000, ChunkSize: 128},
	}
}

type LiveWorldConfig struct {
	Name            string          `json:"name"`
	LeaseMinutes    int             `json:"leaseMinutes"`
	Map             LiveMap         `json:"map"`
	Origin          foundation.Vec2 `json:"origin"`
	Scenario        string          `json:"scenario"`
	Workers         int             `json:"workers"`
	CellLayout      string          `json:"cellLayout"`
	Observers       int             `json:"observers"`
	AOIRadius       float64         `json:"aoiRadius"`
	AOIHysteresis   float64         `json:"aoiHysteresis"`
	AOIMaxEntities  int             `json:"aoiMaxEntities"`
	GatewayPlayers  int             `json:"gatewayPlayers"`
	Players         int             `json:"players"`
	Movers          int             `json:"movers"`
	Seed            int64           `json:"seed"`
	MinSpeed        float64         `json:"minSpeed"`
	MaxSpeed        float64         `json:"maxSpeed"`
	StartMoving     bool            `json:"startMoving"`
	TickMS          int             `json:"tickMs"`
	InputIntervalMS int             `json:"inputIntervalMs"`
}

func DefaultLiveWorldConfig() LiveWorldConfig {
	return LiveWorldConfig{Name: "Live World", LeaseMinutes: 240, Map: LiveMaps()[0], Scenario: LiveRandomWalk, Workers: 2, CellLayout: "striped",
		Players: 100, Movers: 100, Observers: 100, AOIRadius: 18, AOIHysteresis: 3, AOIMaxEntities: 128, Seed: 42, MinSpeed: 2, MaxSpeed: 8, TickMS: 50, InputIntervalMS: 2000}
}

func (c LiveWorldConfig) RequiresHighLoadConfirmation() bool {
	return c.Players >= 1000 || c.Workers > 2 || c.Observers > 256
}

func (c LiveWorldConfig) bounds() foundation.Bounds {
	return foundation.Bounds{Min: c.Origin, Max: foundation.Vec2{X: c.Origin.X + c.Map.Width, Y: c.Origin.Y + c.Map.Height}}
}

func (c LiveWorldConfig) Validate() error {
	switch c.Workers {
	case 2, 4, 8:
	default:
		return ErrLiveWorldConfig
	}
	const maxSafeSeed = int64(1<<53 - 1)
	if !validLiveLabel(c.Name, 64) || !validLiveLabel(c.Map.ID, 64) || !validLiveLabel(c.Map.Name, 128) ||
		c.Seed < -maxSafeSeed || c.Seed > maxSafeSeed || c.LeaseMinutes < 5 || c.LeaseMinutes > 240 || !slices.ContainsFunc(LivePresets(), func(preset LivePreset) bool { return c.Scenario == preset.ID }) || (c.CellLayout != "striped" && c.CellLayout != "grid") ||
		c.Players < 1 || c.GatewayPlayers < 0 || c.GatewayPlayers > 16 || c.Players > 10_000-c.GatewayPlayers || c.Movers < 1 || c.Movers > c.Players ||
		c.Observers < 0 || c.Observers > c.Players || c.Observers > workload.MaxLivePlayerObservers ||
		!(c.AOIRadius >= 1 && c.AOIRadius <= 256 && c.AOIHysteresis >= 0 && c.AOIHysteresis <= 64) ||
		c.AOIMaxEntities < 1 || c.AOIMaxEntities > 256 ||
		!(c.Map.Width >= 64 && c.Map.Width <= 1_000_000 && c.Map.Height >= 64 && c.Map.Height <= 1_000_000) ||
		!(c.Map.ChunkSize >= 1 && c.Map.ChunkSize <= min(c.Map.Width, c.Map.Height)) ||
		!c.bounds().Valid() || !c.bounds().Owns(c.Origin) || c.TickMS < 50 || c.TickMS > 1000 || c.InputIntervalMS < max(250, c.TickMS) || c.InputIntervalMS > 10_000 ||
		!(c.MinSpeed > 0 && c.MinSpeed <= c.MaxSpeed && c.MaxSpeed <= mmo.DefaultConfig().MaxSpeed) {
		return ErrLiveWorldConfig
	}
	return nil
}

func validLiveLabel(value string, limit int) bool {
	return value != "" && len(value) <= limit && utf8.ValidString(value) && strings.IndexFunc(value, unicode.IsControl) < 0
}

type LiveWorldProgress struct {
	State           string `json:"state"`
	GatewaySessions int    `json:"gatewaySessions"`
	WorkersReady    int    `json:"workersReady"`
	ObserversOpen   int    `json:"observersOpen"`
	PlayersJoined   int    `json:"playersJoined"`
	AcceptedInput   uint64 `json:"acceptedInput,string"`
	RejectedInput   uint64 `json:"rejectedInput,string"`
	InputFailure    string `json:"inputFailure,omitempty"`
	Rounds          uint64 `json:"rounds,string"`
	BotsPaused      bool   `json:"botsPaused"`
	Health          string `json:"health,omitempty"`
}

// LiveWorld gives a session owner the same Management sources used by attach
// mode. The process lifetime is the context passed to StartLiveWorld, and does
// not depend on any Management client.
var ErrLiveWorkerRecoveryLimit = errors.New("managed live worker recovery budget exhausted")

type liveWorkerRestart struct {
	node   foundation.NodeID
	result chan error
}

type LiveWorld struct {
	cluster           *cluster
	population        *workload.LiveMMO
	gateway           *liveGatewayBots
	sources           []v1.Backend
	nodes             []*workerNode
	workloadTransport *http.Transport
	restart           chan liveWorkerRestart
	done              chan struct{}
	wake              chan struct{}
	paused            atomic.Bool
	err               error
}

func (w *LiveWorld) ID() string { return w.cluster.id }

func (w *LiveWorld) Sources() []v1.Backend {
	return append([]v1.Backend(nil), w.sources...)
}

func (w *LiveWorld) Done() <-chan struct{} { return w.done }

func (w *LiveWorld) MatchesWorld(world foundation.WorldID, space foundation.SpaceID) bool {
	return w.cluster.config.World == world && w.cluster.config.Space == space && w.cluster.run.Err() == nil
}

func (w *LiveWorld) PickPlayer(name string) (foundation.EntityID, error) {
	count := w.population.PlayerCount()
	protocol := 0
	if w.gateway != nil {
		protocol = len(w.gateway.bots)
	}
	if name == "" {
		pick, err := rand.Int(rand.Reader, big.NewInt(int64(count+protocol)))
		if err != nil {
			return 0, err
		}
		index := int(pick.Int64())
		if index < count {
			return w.population.PlayerByJoinOrder(index), nil
		}
		return w.gateway.bots[index-count].id, nil
	}
	for _, prefix := range []string{"Player-", "Gateway-Bot-"} {
		suffix, match := strings.CutPrefix(name, prefix)
		if !match || len(suffix) != 6 {
			continue
		}
		number, err := strconv.Atoi(suffix)
		if err != nil || number <= 0 || fmt.Sprintf("%06d", number) != suffix {
			break
		}
		if prefix == "Player-" && number <= count {
			return w.population.PlayerByJoinOrder(number - 1), nil
		}
		if prefix == "Gateway-Bot-" && number <= protocol {
			return w.gateway.bots[number-1].id, nil
		}
	}
	return 0, v1.ErrNotFound
}

func (w *LiveWorld) PlayerObserverEventSources() []foundation.NodeID {
	var sources []foundation.NodeID
	if w.population.ObserverEvents() != nil {
		sources = append(sources, hostedplayer.EventSource)
	}
	if w.gateway != nil {
		sources = append(sources, "gateway")
	}
	return sources
}

func (w *LiveWorld) PlayerObserverEvents(ctx context.Context, query v1.EventQuery, instance string) (v1.EventPage, error) {
	if !w.MatchesWorld(query.World, query.Space) {
		return v1.EventPage{}, v1.ErrNotFound
	}
	switch query.Worker {
	case hostedplayer.EventSource:
		if journal := w.population.ObserverEvents(); journal != nil {
			return hostedplayer.Events(ctx, query, v1.ControlScope{WorldID: query.World, SpaceID: query.Space, InstanceID: instance}, w.ID(), journal)
		}
	case "gateway":
		if w.gateway != nil {
			return w.gateway.management.Events(ctx, query)
		}
	}
	return v1.EventPage{}, v1.ErrUnsupported
}

func (w *LiveWorld) ServerPlayerObserverCount() int { return w.population.PlayerObserverCount() }

func (w *LiveWorld) PlayerObserverCount() int {
	count := w.population.PlayerObserverCount()
	if w.gateway != nil {
		count += len(w.gateway.bots)
	}
	return count
}

// SampledPlayerObservers counts opened observations that have produced a frame.
// The second count applies the same five-second freshness window as Studio.
func (w *LiveWorld) SampledPlayerObservers(now time.Time) (sampled, recent int) {
	cutoff := now.Add(-5 * time.Second)
	sampled, recent = w.population.SampledPlayerObservers(cutoff)
	if w.gateway != nil {
		for _, bot := range w.gateway.bots {
			if frame := bot.frame.Load(); frame != nil {
				sampled++
				if !frame.SampledAt.Before(cutoff) {
					recent++
				}
			}
		}
	}
	return sampled, recent
}

func (w *LiveWorld) GatewayPlayerObserver(ctx context.Context, id foundation.EntityID) (v1.PlayerObserver, bool, error) {
	if w.gateway == nil || w.gateway.byID[id] == nil {
		return v1.PlayerObserver{}, false, nil
	}
	report, err := w.gateway.management.PlayerObserver(ctx, w.cluster.config.World, w.cluster.config.Space, id)
	return report, true, err
}

func (w *LiveWorld) PlayerObservation(ctx context.Context, id foundation.EntityID) (
	profile.PlayerAOIConfiguration, profile.PlayerObserverSample, error,
) {
	return w.population.PlayerObservation(ctx, id)
}

func (w *LiveWorld) ConfigurePlayerObservation(ctx context.Context, request profile.PlayerObserverConfigurationRequest) (
	profile.PlayerObserverConfigurationResult, error,
) {
	return w.population.ConfigurePlayerObservation(ctx, request)
}

func (w *LiveWorld) EnsurePlayerObservation(ctx context.Context, id foundation.EntityID, consumer string) error {
	if w.gateway != nil && w.gateway.byID[id] != nil {
		return nil
	}
	return w.population.EnsurePlayerObservation(ctx, id, consumer)
}

func (w *LiveWorld) ReleasePlayerObservation(id foundation.EntityID, consumer string) {
	w.population.ReleasePlayerObservation(id, consumer)
}

func (w *LiveWorld) PlayerFrame(world foundation.WorldID, space foundation.SpaceID, id foundation.EntityID) (mmo.PlayerObservationFrame, bool) {
	if !w.MatchesWorld(world, space) {
		return mmo.PlayerObservationFrame{}, false
	}
	if w.gateway != nil {
		if bot := w.gateway.byID[id]; bot != nil {
			frame := bot.frame.Load()
			if frame != nil {
				return *frame, true
			}
			return mmo.PlayerObservationFrame{}, false
		}
	}
	return w.population.ReadPlayerFrame(id)
}

func (w *LiveWorld) ControlPlayer(ctx context.Context, command workload.LivePlayerControl) (string, error) {
	return w.population.ControlPlayer(ctx, w.cluster.run, command)
}

func (w *LiveWorld) SetBotsPaused(paused bool) {
	if w.paused.Swap(paused) != paused {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

// RestartWorker queues a single bounded restart of a Worker belonging to this
// world. The driver owns process transitions even if the requesting client leaves.
func (w *LiveWorld) RestartWorker(ctx context.Context, id foundation.NodeID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	request := liveWorkerRestart{node: id, result: make(chan error, 1)}
	select {
	case <-w.done:
		return v1.ErrUnavailable
	case w.restart <- request:
	default:
		return v1.ErrConflict
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return v1.ErrUnavailable
	case err := <-request.result:
		return err
	}
}

func (w *LiveWorld) restartWorker(request liveWorkerRestart, progress *LiveWorldProgress, notify func(LiveWorldProgress)) (applied bool, err error) {
	var node *workerNode
	for _, candidate := range w.nodes {
		if candidate.id == request.node {
			node = candidate
			break
		}
	}
	if node == nil {
		return false, v1.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(w.cluster.run, 25*time.Second)
	defer cancel()
	progress.WorkersReady--
	progress.Health = "recovering"
	if notify != nil {
		notify(*progress)
	}
	if err := node.process.crash(ctx); err != nil {
		return true, err
	}
	if err := w.cluster.startWorker(node); err != nil {
		return true, err
	}
	if err := w.cluster.wait(ctx, node.process, func(probe context.Context) error {
		return w.cluster.checkWorker(probe, node)
	}); err != nil {
		return true, err
	}
	progress.WorkersReady++
	progress.Health = "ready"
	if notify != nil {
		notify(*progress)
	}
	return true, nil
}

func (w *LiveWorld) Close() error {
	w.cluster.cancel()
	<-w.done
	return w.err
}

// StartLiveWorld provisions and joins players under a startup deadline. The
// ready world then runs until its owner stops it or a managed process exits.
func (b Binaries) StartLiveWorld(ctx context.Context, config LiveWorldConfig, notify func(LiveWorldProgress)) (_ *LiveWorld, err error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if b.dir == "" {
		return nil, errors.New("live world requires the managed etcd, coordinatord and worldd binaries")
	}
	if config.GatewayPlayers > 0 && !b.hasGateway {
		return nil, errors.New("protocol bot players require the managed gatewayd binary")
	}
	progress := LiveWorldProgress{State: "provisioning"}
	publish := func() {
		if notify != nil {
			notify(progress)
		}
	}
	publish()
	var nodes []*workerNode
	c, err := newIsolatedCluster(ctx, b, "worldfabric-live-world-", func(c *cluster, secret, token string) error {
		c.config = mesh.Config{World: foundation.WorldID("live-" + c.id), Space: "overworld",
			Bounds: config.bounds(), Secret: secret, ClientToken: token, ChunkSize: config.Map.ChunkSize,
			IndexSize: config.Map.ChunkSize, TickInterval: time.Duration(config.TickMS) * time.Millisecond, EventLimit: 256,
			HistoryLimit: 64, CacheLimit: 256, CacheMaxAge: 100 * time.Millisecond,
			ScopedWorkIndex: true, RevisionedWorkIndex: true, ReplicaSpatialIndex: true,
			DurableMotionAckVelocity: true, DurableSparseProjection: true, DurableHandoffBatch: true,
			SpatialTileDepth: 6, CommittedSpatialTileKinds: []string{mmo.KindPlayer}}
		c.retainTraces = true
		c.storageHistory = 30 * time.Second
		group, err := c.configureWorkerGroup(config.Workers, config.CellLayout)
		if err == nil {
			group[0].committedTiles = true
			nodes = group
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, c.close())
		}
	}()
	startupBudget := 4 * time.Minute
	if config.Players > 1000 {
		startupBudget = 8 * time.Minute
	}
	startup, cancel := context.WithTimeout(c.run, startupBudget)
	defer cancel()
	if err = c.startWorkerGroupWithReady(startup, nodes, func(ready int) {
		progress.State, progress.WorkersReady = "starting", ready
		publish()
	}); err != nil {
		return nil, err
	}
	progress.WorkersReady, progress.State = len(nodes), "spawning"
	publish()
	endpoints := make([]string, 0, len(nodes))
	world := &LiveWorld{cluster: c, done: make(chan struct{}), wake: make(chan struct{}, 1),
		nodes: nodes, restart: make(chan liveWorkerRestart, 1), sources: make([]v1.Backend, 0, len(nodes))}
	for _, node := range nodes {
		endpoints = append(endpoints, "http://"+node.gameAddr)
		world.sources = append(world.sources, node.client)
	}
	// Keep the existing Management transport's short deadline. Under load,
	// gameplay RPCs use a separate bounded pool, so they cannot starve it.
	gameTransport := c.transport.Clone()
	gameTransport.MaxConnsPerHost = 12
	gameTransport.MaxIdleConnsPerHost = 12
	gameTransport.IdleConnTimeout = 30 * time.Second
	gameClient := *c.http
	gameClient.Transport, gameClient.Timeout = gameTransport, 4*time.Second
	world.workloadTransport = gameTransport
	defer func() {
		if err != nil {
			gameTransport.CloseIdleConnections()
		}
	}()
	runtime, err := profilemesh.New(c.config, endpoints, &gameClient)
	if err != nil {
		return nil, err
	}
	gameConfig := mmo.DefaultConfig()
	gameConfig.Bounds, gameConfig.TickInterval = c.config.Bounds, c.config.TickInterval
	gameConfig.AOIRadius, gameConfig.AOIHysteresis, gameConfig.AOIMaxEntities = config.AOIRadius, config.AOIHysteresis, config.AOIMaxEntities
	gameConfig.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 320, MaxEntities: 256}
	interval := time.Duration(config.InputIntervalMS) * time.Millisecond
	work := workload.LiveMMOConfig{Behavior: config.Scenario, InputInterval: interval, StartMoving: config.StartMoving,
		Players: config.Players, Movers: config.Movers, Seed: config.Seed, MinSpeed: config.MinSpeed, MaxSpeed: config.MaxSpeed, Observers: config.Observers,
	}
	if config.Scenario == LiveCrossCell {
		first := c.config.Assignments[0].Bounds
		work.Crossing = &workload.LiveCrossing{X: first.Max.X, Center: first.Min.Y + (first.Max.Y-first.Min.Y)/2,
			Span: first.Max.Y - first.Min.Y}
	}
	population, err := workload.SpawnLiveMMO(startup, runtime, gameConfig, work, func(joined int) {
		progress.PlayersJoined = joined
		publish()
	})
	if err != nil {
		return nil, err
	}
	world.population = population
	if config.GatewayPlayers > 0 {
		world.gateway, err = c.startLiveGateway(startup, config, endpoints, func(count int) {
			progress.GatewaySessions = count
			publish()
		})
		if err != nil {
			return nil, err
		}
	}
	progress.State, progress.Health, progress.ObserversOpen = "running", "ready", config.Observers+progress.GatewaySessions
	publish()
	go world.drive(interval, config, population, progress, notify)
	return world, nil
}

func (w *LiveWorld) drive(interval time.Duration, config LiveWorldConfig, population *workload.LiveMMO, progress LiveWorldProgress,
	notify func(LiveWorldProgress),
) {
	ctx := w.cluster.run
	observeCtx, cancel := context.WithCancel(ctx)
	observationsDone := make(chan struct{})
	go func() {
		defer close(observationsDone)
		population.RunObservations(observeCtx, 500*time.Millisecond)
	}()
	gatewayDone := make(chan struct{})
	if w.gateway != nil {
		go func() {
			defer close(gatewayDone)
			w.gateway.runObservation(observeCtx)
		}()
	} else {
		close(gatewayDone)
	}
	defer close(w.done)
	defer func() {
		cancel()
		<-observationsDone
		<-gatewayDone
		population.ClosePlayerControl()
		w.workloadTransport.CloseIdleConnections()
		progress.ObserversOpen, progress.GatewaySessions, progress.WorkersReady = 0, 0, 0
		w.err = errors.Join(w.err, w.cluster.close())
		if w.err != nil {
			progress.State = "failed"
		} else {
			progress.State = "stopped"
		}
		if notify != nil {
			notify(progress)
		}
	}()
	clock := time.NewTimer(0)
	defer clock.Stop()
	restarts := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-clock.C:
		case <-w.wake:
		case request := <-w.restart:
			if restarts >= 4 {
				request.result <- ErrLiveWorkerRecoveryLimit
				continue
			}
			applied, err := w.restartWorker(request, &progress, notify)
			request.result <- err
			if applied && err != nil {
				w.err = fmt.Errorf("restore managed Worker %s: %w", request.node, err)
				return
			}
			if applied {
				restarts++
			}
			continue
		}
		children := []*process{w.cluster.storage, w.cluster.directory, w.cluster.gateway}
		for _, node := range w.nodes {
			children = append(children, node.process)
		}
		for _, child := range children {
			if child == nil {
				continue
			}
			select {
			case <-child.done:
				if ctx.Err() == nil {
					w.err = fmt.Errorf("managed %s exited: %w", child.role, errors.Join(io.ErrUnexpectedEOF, child.exit))
				}
				return
			default:
			}
		}
		paused := w.paused.Load()
		if paused && progress.BotsPaused {
			clock.Reset(interval)
			continue
		}
		apply := population.Advance
		if paused {
			apply = population.Halt
		}
		accepted, rejected, err := apply(ctx)
		if w.gateway != nil {
			gatewayAccepted, gatewayErr := w.gateway.input(ctx, paused, config.MinSpeed, config.MaxSpeed)
			accepted += gatewayAccepted
			rejected += config.GatewayPlayers - gatewayAccepted
			err = errors.Join(err, gatewayErr)
		}
		if ctx.Err() != nil {
			return
		}
		if !paused {
			progress.Rounds++
		}
		progress.BotsPaused = paused && err == nil
		progress.ObserversOpen = w.PlayerObserverCount()
		progress.AcceptedInput += uint64(accepted)
		progress.RejectedInput += uint64(rejected)
		progress.Health, progress.InputFailure = "ready", ""
		if err != nil {
			progress.Health, progress.InputFailure = "degraded", liveInputFailure(err)
		}
		if notify != nil {
			notify(progress)
		}
		clock.Reset(interval)
	}
}

// Expose only a protocol error code or a bounded reason. Runtime errors may
// contain deployment addresses or persistence details in their message.
func liveInputFailure(err error) string {
	var status *mesh.HTTPError
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.As(err, &status) && len(status.Code) <= 64:
		return status.Code
	default:
		return "runtime_input_failed"
	}
}

type LiveWorldPlayer struct {
	ID   foundation.EntityID `json:"id,string"`
	Name string              `json:"name"`
	Mode string              `json:"mode"`
}

type LiveWorldPlayerPage struct {
	Players    []LiveWorldPlayer `json:"players"`
	Total      int               `json:"joinedTotal"`
	NextOffset *int              `json:"nextOffset,omitempty"`
}

// PlayerRoster returns the actual managed admission roster in stable join
// order. Current presence and position use the regular authoritative Entity API.
func (w *LiveWorld) PlayerRoster(offset, limit int) LiveWorldPlayerPage {
	serverPlayers := w.population.PlayerCount()
	total := serverPlayers
	if w.gateway != nil {
		total += len(w.gateway.bots)
	}
	offset = min(max(offset, 0), total)
	end := offset + min(max(limit, 1), 128, total-offset)
	out := LiveWorldPlayerPage{Total: total, Players: make([]LiveWorldPlayer, 0, end-offset)}
	for index := offset; index < end; index++ {
		if index < serverPlayers {
			out.Players = append(out.Players, LiveWorldPlayer{
				ID: w.population.PlayerByJoinOrder(index), Name: fmt.Sprintf("Player-%06d", index+1), Mode: "server-driven",
			})
		} else {
			gatewayIndex := index - serverPlayers
			out.Players = append(out.Players, LiveWorldPlayer{
				ID: w.gateway.bots[gatewayIndex].id, Name: fmt.Sprintf("Gateway-Bot-%06d", gatewayIndex+1), Mode: "protocol-connected",
			})
		}
	}
	if end < total {
		out.NextOffset = &end
	}
	return out
}

func (w *LiveWorld) Scope() (foundation.WorldID, foundation.SpaceID) {
	return w.cluster.config.World, w.cluster.config.Space
}
