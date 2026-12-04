// Package slg implements persistent marches and camera interest for a strategy world.
package slg

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

// ProfileVersion identifies the public rules and state contract implemented by this Profile.
const ProfileVersion = "v1"

const (
	KindCity     = "city"
	KindResource = "resource"
	KindTroop    = "troop"
	NameKey      = "slg.name"
	OwnerKey     = "slg.owner"
	AmountKey    = "slg.amount"
	UnitsKey     = "slg.units"
	RouteKey     = "slg.route"
	StatusKey    = "slg.status"
)

var (
	ErrConfig = errors.New("invalid SLG profile configuration")
	ErrState  = errors.New("invalid persisted SLG entity state")
	ErrMarch  = fmt.Errorf("%w: march state does not allow the operation", profile.ErrConflict)
	ErrZoom   = fmt.Errorf("%w: unknown map zoom", profile.ErrInput)
)

// Visibility is a trusted, read-only authorization predicate. A policy used
// by concurrent camera calls must support concurrent reads.
type Visibility func(viewer string, target entity.View) bool

type LOD struct {
	Kinds      []string
	Components []string
	Aggregate  bool
}

// RoutePlanner supplies ordered waypoints ending at the destination.
// It can be invoked concurrently and must honor request cancellation.
type RoutePlanner interface {
	Route(context.Context, foundation.Vec2, foundation.Vec2) ([]foundation.Vec2, error)
}

type Config struct {
	Bounds        foundation.Bounds
	ChunkSize     float64
	MarchSpeed    float64
	MaxMarchSpeed float64
	Now           func() time.Time
	Levels        map[int]LOD
	Visibility    Visibility
	ActionHistory int
	BattleRange   float64
	BattleDamage  uint64

	// CameraChunkCoverage enables coarse Chunk candidates for large batches.
	// The default uses a complete capture after the precise region budget.
	CameraChunkCoverage bool

	// Navigation is optional for server-routed marches.
	Navigation RoutePlanner
}

func DefaultConfig() Config {
	return Config{
		Bounds:    foundation.Bounds{Min: foundation.Vec2{X: -1024, Y: -1024}, Max: foundation.Vec2{X: 1024, Y: 1024}},
		ChunkSize: 16, MarchSpeed: 4, MaxMarchSpeed: 32, Now: time.Now,
		Levels: map[int]LOD{
			0: {Components: []string{NameKey, AmountKey, UnitsKey, StatusKey}},
			1: {Components: []string{NameKey, StatusKey}},
			2: {Aggregate: true},
		},
		Visibility: ownOrNeutral, ActionHistory: 8192, BattleRange: 3, BattleDamage: 10,
	}
}

type Game struct {
	runtime profile.PlanRuntime
	config  Config

	mu         sync.Mutex
	operations map[string]*operation
}

func New(runtime profile.PlanRuntime, conf Config) (*Game, error) {
	b := conf.Bounds
	if runtime == nil || !b.Valid() || b.Min.X == b.Max.X || b.Min.Y == b.Max.Y ||
		!foundation.ValidGridSize(conf.ChunkSize) || !finitePositive(conf.MarchSpeed) ||
		!finitePositive(conf.MaxMarchSpeed) || conf.MarchSpeed > conf.MaxMarchSpeed ||
		!finitePositive(conf.BattleRange) || conf.BattleDamage == 0 || conf.ActionHistory <= 0 ||
		len(conf.Levels) == 0 {
		return nil, ErrConfig
	}
	high := foundation.Vec2{X: math.Nextafter(b.Max.X, b.Min.X), Y: math.Nextafter(b.Max.Y, b.Min.Y)}
	for _, corner := range []foundation.Vec2{b.Min, high} {
		if _, err := foundation.LocateGrid(corner, conf.ChunkSize); err != nil {
			return nil, ErrConfig
		}
	}
	levels := make(map[int]LOD, len(conf.Levels))
	for zoom, level := range conf.Levels {
		if zoom < 0 {
			return nil, ErrConfig
		}
		level.Kinds = slices.Clone(level.Kinds)
		level.Components = slices.Clone(level.Components)
		levels[zoom] = level
	}
	conf.Levels = levels
	if conf.Now == nil {
		conf.Now = time.Now
	}
	if conf.Visibility == nil {
		conf.Visibility = ownOrNeutral
	}
	return &Game{runtime: runtime, config: conf, operations: make(map[string]*operation)}, nil
}

func (g *Game) AddCity(ctx context.Context, owner, name string, pos foundation.Vec2) (foundation.EntityID, error) {
	if !validIdentity(owner) {
		return 0, profile.ErrInput
	}
	return g.spawn(ctx, KindCity, name, pos, map[string]entity.Component{OwnerKey: public([]byte(owner))})
}

func (g *Game) AddResource(ctx context.Context, name string, pos foundation.Vec2, amount uint64) (foundation.EntityID, error) {
	if amount == 0 {
		return 0, profile.ErrInput
	}
	return g.spawn(ctx, KindResource, name, pos, map[string]entity.Component{AmountKey: number(amount)})
}

func (g *Game) AddTroop(ctx context.Context, owner, name string, pos foundation.Vec2, units uint64) (foundation.EntityID, error) {
	if !validIdentity(owner) || units == 0 {
		return 0, profile.ErrInput
	}
	idle, err := routeComponent(marchState{Status: Idle})
	if err != nil {
		return 0, err
	}
	return g.spawn(ctx, KindTroop, name, pos, map[string]entity.Component{
		OwnerKey: public([]byte(owner)), UnitsKey: number(units), RouteKey: idle,
	})
}

func (g *Game) spawn(ctx context.Context, kind, name string, pos foundation.Vec2, components map[string]entity.Component) (foundation.EntityID, error) {
	name = strings.TrimSpace(name)
	if !validIdentity(name) || !g.config.Bounds.Owns(pos) {
		return 0, profile.ErrInput
	}
	components[NameKey] = public([]byte(name))
	return g.runtime.Spawn(ctx, entity.Spec{Kind: kind, Position: pos, Components: components})
}

func ownOrNeutral(viewer string, target entity.View) bool {
	return target.Kind == KindResource || string(target.Components[OwnerKey]) == viewer
}

func validIdentity(value string) bool {
	return value != "" && len(value) <= 96 && utf8.ValidString(value) && strings.TrimSpace(value) == value
}

func finitePositive(value float64) bool { return value > 0 && !math.IsInf(value, 0) }

func public(data []byte) entity.Component { return entity.Component{Public: true, Data: data} }

func number(value uint64) entity.Component { return public(strconv.AppendUint(nil, value, 10)) }

func parseUnits(view entity.View) (uint64, error) {
	units, err := strconv.ParseUint(string(view.Components[UnitsKey]), 10, 64)
	if err != nil {
		return 0, ErrState
	}
	return units, nil
}
