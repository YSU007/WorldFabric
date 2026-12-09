// Package mmo implements the fixed-tick MMO profile on a world runtime.
package mmo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

// ProfileVersion identifies the public rules and state contract implemented by this Profile.
const ProfileVersion = "v1"

const (
	KindPlayer = "player"
	KindNPC    = "npc"
	NameKey    = "mmo.name"
	HealthKey  = "mmo.health"
)

var (
	ErrConfig          = errors.New("invalid MMO profile configuration")
	ErrInput           = profile.ErrInput
	ErrTarget          = fmt.Errorf("%w: target is unavailable for combat", profile.ErrDenied)
	ErrOutOfReach      = fmt.Errorf("%w: target outside attack range", profile.ErrDenied)
	ErrDefeated        = fmt.Errorf("%w: combatant has no health", profile.ErrDenied)
	ErrRequestConflict = profile.ErrConflict
	ErrStrikeCapacity  = profile.ErrCapacity
	ErrRunning         = errors.New("MMO tick runner already active")
	ErrTickExhausted   = errors.New("MMO tick counter exhausted")
)

// Visibility is a trusted read-only visibility and authorization predicate.
type Visibility func(observer, target entity.View) bool

type Config struct {
	// TickInterval must match the simulation interval of a locally stepped runtime.
	TickInterval time.Duration
	// Bounds clips patrol targets. A zero bounds delegates the world limits to Runtime.
	Bounds        foundation.Bounds
	AOIRadius     float64
	AOIHysteresis float64
	// AOIMaxEntities caps an observation after range and visibility checks.
	// Zero leaves the result unlimited.
	AOIMaxEntities int
	// PlayerAOILimits opts this host into per-player configuration through
	// an independently authorized control surface.
	PlayerAOILimits *profile.PlayerAOILimits
	MaxSpeed        float64
	NPCSpeed        float64
	NPCRadius       float64
	AttackRange     float64
	AttackDamage    uint64
	MaxHealth       uint64
	// StrikeHistory bounds the retained operation ledger for one joined player.
	StrikeHistory int
	// RequireConditionedStrikes requires authoritative source settlement.
	// The built-in in-process runtime provides it even when this is false.
	RequireConditionedStrikes bool
	Visibility                Visibility
}

func DefaultConfig() Config {
	return Config{
		TickInterval: 50 * time.Millisecond,
		AOIRadius:    18, AOIHysteresis: 3,
		MaxSpeed: 12, NPCSpeed: 3, NPCRadius: 6,
		AttackRange: 4, AttackDamage: 10, MaxHealth: 100,
		StrikeHistory: 4096, Visibility: defaultVisibility,
	}
}

type Game struct {
	runtime           profile.Runtime
	conditioned       profile.ConditionedRuntime
	system            profile.SystemRuntime
	config            Config
	defaultVisibility bool

	mu      sync.RWMutex
	players map[foundation.EntityID]*player
	npcs    map[foundation.EntityID]patrol

	stepMu  sync.Mutex
	tick    uint64
	pending *tickPlan
	running atomic.Bool

	playerObserversMu  sync.RWMutex
	playerObservers    map[*PlayerObservation]struct{}
	untrackedObservers uint64

	playerAOIUpdates    atomic.Uint64
	playerAOIRejections atomic.Uint64
}

type player struct {
	aoi        atomic.Pointer[playerAOIState]
	aoiRequest *playerAOIReceipt
	mu         sync.Mutex
	left       bool
	strikes    map[string]strikeReceipt
}

var _ profile.PlayerGame = (*Game)(nil)

func New(runtime profile.Runtime, conf Config) (*Game, error) {
	if runtime == nil || !conf.valid() {
		return nil, ErrConfig
	}
	if conf.PlayerAOILimits != nil {
		limits := *conf.PlayerAOILimits
		if !validMeasure(limits.MaxOuterRadius) || !fitsPlayerAOILimits(conf.defaultPlayerAOI(), limits) {
			return nil, ErrConfig
		}
		conf.PlayerAOILimits = &limits
	}
	useDefaultVisibility := conf.Visibility == nil
	if useDefaultVisibility {
		conf.Visibility = defaultVisibility
	}
	var conditioned profile.ConditionedRuntime
	if conf.RequireConditionedStrikes {
		conditioned, _ = runtime.(profile.ConditionedRuntime)
		if conditioned == nil {
			return nil, profile.ErrConditionedUnsupported
		}
	} else if local, ok := runtime.(*profile.Local); ok {
		conditioned = local
	}
	system, _ := runtime.(profile.SystemRuntime)
	return &Game{runtime: runtime, conditioned: conditioned, system: system, config: conf, defaultVisibility: useDefaultVisibility,
		players: make(map[foundation.EntityID]*player),
		npcs:    make(map[foundation.EntityID]patrol)}, nil
}

func (c Config) valid() bool {
	if c.Bounds != (foundation.Bounds{}) && (!c.Bounds.Valid() ||
		c.Bounds.Min.X == c.Bounds.Max.X || c.Bounds.Min.Y == c.Bounds.Max.Y) {
		return false
	}
	return c.TickInterval > 0 && validMeasure(c.AOIRadius) && c.AOIRadius > 0 &&
		validMeasure(c.AOIHysteresis) && validMeasure(c.AOIRadius+c.AOIHysteresis) && c.AOIMaxEntities >= 0 &&
		validMeasure(c.MaxSpeed) && c.MaxSpeed > 0 && validMeasure(c.NPCSpeed) &&
		validMeasure(c.NPCRadius) && validMeasure(c.AttackRange) && c.AttackRange > 0 &&
		c.AttackDamage > 0 && c.MaxHealth > 0 && c.StrikeHistory > 0
}

func validMeasure(v float64) bool {
	return v >= 0 && !math.IsInf(v, 0)
}

func (g *Game) Join(ctx context.Context, request profile.JoinRequest) (foundation.EntityID, error) {
	return g.JoinWithInitialVelocity(ctx, request, foundation.Vec2{})
}

// JoinWithInitialVelocity admits a Player with initial movement in the same
// authoritative spawn. Gateway Join still admits stationary players.
func (g *Game) JoinWithInitialVelocity(ctx context.Context, request profile.JoinRequest, velocity foundation.Vec2) (foundation.EntityID, error) {
	if !velocity.Valid() || math.Hypot(velocity.X, velocity.Y) > g.config.MaxSpeed {
		return 0, ErrInput
	}
	spec, err := g.spawnSpec(KindPlayer, request.Name, request.Position)
	if err != nil {
		return 0, err
	}
	spec.Velocity = velocity
	spawn := g.runtime.Spawn
	if admission, ok := g.runtime.(profile.PlayerSpawnRuntime); ok {
		spawn = admission.SpawnPlayer
	}
	id, err := spawn(ctx, spec)
	if err != nil {
		return 0, err
	}
	g.mu.Lock()
	g.players[id] = &player{strikes: make(map[string]strikeReceipt)}
	g.mu.Unlock()
	return id, nil
}

func (g *Game) AddNPC(ctx context.Context, name string, pos foundation.Vec2) (foundation.EntityID, error) {
	id, err := g.spawn(ctx, KindNPC, name, pos)
	if err != nil {
		return 0, err
	}
	g.mu.Lock()
	g.npcs[id] = patrol{origin: pos}
	g.mu.Unlock()
	return id, nil
}

// AddStaticNPC creates an NPC that participates in observation and combat.
func (g *Game) AddStaticNPC(ctx context.Context, name string, pos foundation.Vec2) (foundation.EntityID, error) {
	return g.spawn(ctx, KindNPC, name, pos)
}

// StaticSpawn is the same spawn input used by AddStaticNPC.
type StaticSpawn struct {
	Name     string
	Position foundation.Vec2
}

func (g *Game) SeedStaticNPCs(ctx context.Context, runtime profile.SetupSpawnRuntime, run string, clusterID uint64, after foundation.EntityID, spawns []StaticSpawn) (foundation.EntityID, int64, error) {
	specs := make([]entity.Spec, len(spawns))
	for i, spawn := range spawns {
		spec, err := g.spawnSpec(KindNPC, spawn.Name, spawn.Position)
		if err != nil {
			return 0, 0, err
		}
		specs[i] = spec
	}
	return runtime.SpawnSetupBatch(ctx, run, clusterID, after, specs)
}

func (g *Game) spawn(ctx context.Context, kind, name string, pos foundation.Vec2) (foundation.EntityID, error) {
	spec, err := g.spawnSpec(kind, name, pos)
	if err != nil {
		return 0, err
	}
	return g.runtime.Spawn(ctx, spec)
}

func (g *Game) spawnSpec(kind, name string, pos foundation.Vec2) (entity.Spec, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > 64 || !utf8.ValidString(name) || !pos.Valid() ||
		(g.config.Bounds != (foundation.Bounds{}) && !g.config.Bounds.Owns(pos)) {
		return entity.Spec{}, ErrInput
	}
	return entity.Spec{Kind: kind, Position: pos, Components: map[string]entity.Component{
		NameKey: {Public: true, Data: []byte(name)}, HealthKey: healthComponent(g.config.MaxHealth),
	}}, nil
}

func (g *Game) Input(ctx context.Context, id foundation.EntityID, request profile.InputRequest) error {
	v := request.Velocity
	if !validID(request.ID) || !v.Valid() || math.Hypot(v.X, v.Y) > g.config.MaxSpeed {
		return ErrInput
	}
	p := g.player(id)
	if p == nil {
		return entity.ErrNotFound
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.left {
		return entity.ErrNotFound
	}
	op := operationID("input", id, request.ID)
	command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: v}
	if guarded, ok := g.runtime.(profile.GuardedVelocityRuntime); ok {
		admission := entity.PublicUintCondition{Kind: KindPlayer, Key: HealthKey, NonZero: v != (foundation.Vec2{})}
		handled, err := guarded.ApplyGuardedVelocity(ctx, op, command, admission)
		switch {
		case errors.Is(err, entity.ErrInvalidPublicUint):
			return ErrTarget
		case errors.Is(err, entity.ErrZeroPublicUint):
			return ErrDefeated
		case err != nil || handled:
			return err
		}
	}
	view, err := g.playerView(ctx, id)
	if err != nil {
		return err
	}
	hp, ok := health(view)
	if !ok {
		return ErrTarget
	}
	if hp == 0 && v != (foundation.Vec2{}) {
		return ErrDefeated
	}
	return g.runtime.Apply(ctx, op, command)
}

func (g *Game) Leave(ctx context.Context, id foundation.EntityID) error {
	p := g.player(id)
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.left {
		return nil
	}
	if err := g.runtime.Apply(ctx, operationID("leave", id, ""), entity.Command{Target: id, Kind: entity.Despawn}); err != nil &&
		!errors.Is(err, entity.ErrNotFound) {
		return err
	}
	p.left = true
	g.mu.Lock()
	delete(g.players, id)
	g.mu.Unlock()
	return nil
}

func (g *Game) player(id foundation.EntityID) *player {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.players[id]
}

func (g *Game) playerView(ctx context.Context, id foundation.EntityID) (entity.View, error) {
	view, err := g.runtime.View(ctx, id)
	if err != nil {
		return entity.View{}, err
	}
	if !validPlayerView(view, id) {
		return entity.View{}, entity.ErrNotFound
	}
	return view, nil
}

func validPlayerView(view entity.View, id foundation.EntityID) bool {
	return view.ID == id && view.Kind == KindPlayer && view.Version != 0 && view.Position.Valid()
}

func defaultVisibility(_ entity.View, target entity.View) bool {
	return defaultVisibleKind(target.Kind)
}

func defaultVisibleKind(kind string) bool { return kind == KindPlayer || kind == KindNPC }

func validID(id string) bool {
	return id != "" && len(id) <= 96 && utf8.ValidString(id) && strings.TrimSpace(id) == id
}

func operationID(scope string, actor foundation.EntityID, id string) string {
	operation := fmt.Sprintf("%s:%d:%s", scope, actor, id)
	hash := sha256.Sum256([]byte(operation))
	return "mmo:" + hex.EncodeToString(hash[:])
}

func healthComponent(hp uint64) entity.Component {
	return entity.Component{Public: true, Data: strconv.AppendUint(nil, hp, 10)}
}

func health(view entity.View) (uint64, bool) {
	hp, err := strconv.ParseUint(string(view.Components[HealthKey]), 10, 64)
	return hp, err == nil
}
