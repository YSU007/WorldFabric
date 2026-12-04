package slg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"math"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
)

const maxTroopCameraEntities = 4096

type TroopCameraFrame struct {
	Scene
	Bounds    foundation.Bounds
	Sequence  uint64
	SampledAt time.Time
	Entered   []foundation.EntityID
	Left      []foundation.EntityID
}

// TroopCameraObserver commits the authorized camera attached to one troop.
// It tracks only the entities returned by the Profile's final camera projection.
type TroopCameraObserver struct {
	game       *Game
	actor      string
	troop      foundation.EntityID
	halfExtent float64
	ref        string
	journal    *runtimeevents.Journal

	mu       sync.Mutex
	closed   bool
	sequence uint64
	visible  map[foundation.EntityID]foundation.Version
}

func (g *Game) NewTroopCameraObserver(actor string, troop foundation.EntityID, halfExtent float64,
	journal *runtimeevents.Journal,
) (*TroopCameraObserver, error) {
	lod, detail := g.config.Levels[0]
	if !detail || lod.Aggregate || !validIdentity(actor) || troop == 0 ||
		halfExtent <= 0 || math.IsNaN(halfExtent) || math.IsInf(halfExtent, 0) {
		return nil, profile.ErrInput
	}
	var ref [16]byte
	if _, err := rand.Read(ref[:]); err != nil {
		return nil, err
	}
	return &TroopCameraObserver{game: g, actor: actor, troop: troop, halfExtent: halfExtent,
		ref: hex.EncodeToString(ref[:]), journal: journal}, nil
}

func (o *TroopCameraObserver) Capture(ctx context.Context) (TroopCameraFrame, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return TroopCameraFrame{}, profile.ErrConflict
	}
	actor, err := o.game.Troop(ctx, o.actor, o.troop)
	if err != nil {
		return TroopCameraFrame{}, err
	}
	world := o.game.cameraWorldBounds()
	bounds := foundation.Bounds{
		Min: foundation.Vec2{X: max(world.Min.X, actor.Position.X-o.halfExtent), Y: max(world.Min.Y, actor.Position.Y-o.halfExtent)},
		Max: foundation.Vec2{X: min(world.Max.X, actor.Position.X+o.halfExtent), Y: min(world.Max.Y, actor.Position.Y+o.halfExtent)},
	}
	scene, err := o.game.Camera(ctx, o.actor, Camera{Bounds: bounds})
	if err != nil {
		return TroopCameraFrame{}, err
	}
	if len(scene.Entities) > maxTroopCameraEntities || !slices.ContainsFunc(scene.Entities, func(e entity.View) bool { return e.ID == o.troop }) {
		return TroopCameraFrame{}, profile.ErrInput
	}
	next := make(map[foundation.EntityID]foundation.Version, len(scene.Entities))
	frame := TroopCameraFrame{Scene: scene, Bounds: bounds, Sequence: o.sequence + 1, SampledAt: time.Now().UTC()}
	for _, view := range scene.Entities {
		next[view.ID] = view.Version
		if _, known := o.visible[view.ID]; !known {
			frame.Entered = append(frame.Entered, view.ID)
		}
	}
	for id := range o.visible {
		if _, known := next[id]; !known {
			frame.Left = append(frame.Left, id)
		}
	}
	slices.Sort(frame.Entered)
	slices.Sort(frame.Left)
	if err := ctx.Err(); err != nil {
		return TroopCameraFrame{}, err
	}
	previous := o.visible
	o.visible, o.sequence = next, frame.Sequence
	if o.journal != nil {
		trace, span := telemetry.TraceIdentifiers(ctx)
		base := runtimeevents.Event{At: frame.SampledAt, ObserverEntity: o.troop, ObserverRef: o.ref,
			TraceID: trace, SpanID: span, Reason: "slg_troop_camera"}
		if o.sequence == 1 {
			o.publish(base, runtimeevents.ObserverCreated, o.troop, 0)
		}
		for _, id := range frame.Entered {
			o.publish(base, runtimeevents.AOIEntered, id, next[id])
		}
		for _, id := range frame.Left {
			o.publish(base, runtimeevents.AOILeft, id, previous[id])
		}
	}
	return frame, nil
}

func (o *TroopCameraObserver) publish(event runtimeevents.Event, kind string, id foundation.EntityID, version foundation.Version) {
	event.Type, event.Entity, event.ViewVersion = kind, id, version
	o.journal.Publish(event)
}

func (o *TroopCameraObserver) Close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	o.closed = true
	o.visible = nil
	if o.journal != nil && o.sequence != 0 {
		o.publish(runtimeevents.Event{At: time.Now().UTC(), ObserverEntity: o.troop, ObserverRef: o.ref,
			Reason: "slg_troop_camera"}, runtimeevents.ObserverClosed, o.troop, 0)
	}
}
