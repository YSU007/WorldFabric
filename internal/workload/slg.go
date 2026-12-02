package workload

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"math"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/slg"
)

const (
	north = "north"
	south = "south"
)

type slgScenario struct {
	*environment
	game     *slg.Game
	troops   []troop
	origin   foundation.Vec2
	observer profile.Observer
}

type troop struct {
	id       foundation.EntityID
	owner    string
	position foundation.Vec2
	marching bool
}

func newSLG(e *environment) (*slgScenario, error) {
	conf := slg.DefaultConfig()
	conf.Bounds, conf.ChunkSize, conf.Now = e.config.bounds, e.config.ChunkSize, e.now
	conf.ActionHistory = e.config.receiptLimit
	conf.CameraChunkCoverage = e.config.SLGChunkCoverage
	if e.config.Distribution == "war" {
		// The fixture makes both alliances visible to exercise the battle path.
		conf.Visibility = func(string, entity.View) bool { return true }
		conf.BattleDamage = 1
	}
	game, err := slg.New(e.runtime, conf)
	if err != nil {
		return nil, err
	}
	pos, _, _ := crossing(conf.Bounds, e.config.cells)
	scenario := &slgScenario{environment: e, game: game, troops: make([]troop, 0, e.config.Movers), origin: pos}
	if e.config.SLGRetainedObservation {
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return nil, err
		}
		scenario.observer.ID = hex.EncodeToString(nonce[:])
	}
	return scenario, nil
}

func (s *slgScenario) seed(ctx context.Context) error {
	for i := range s.config.Entities {
		if err := ctx.Err(); err != nil {
			return err
		}
		pos := s.point()
		if s.config.Distribution == "arrivals" {
			// Quarter-unit coordinates give the one-waypoint batch equal
			// deadlines on the default symmetric map and fixture bounds.
			pos.X = math.Round(pos.X*4) / 4
			pos = clip(s.config.bounds, pos)
		}
		if s.config.Distribution == "war" {
			pos = s.near(s.origin, 1)
		}
		name, owner := "bot-"+strconv.Itoa(i), north
		if i%2 == 1 {
			owner = south
		}
		switch {
		case i < s.config.Movers:
			id, err := measure(&s.setup, "spawn_troop", func() (foundation.EntityID, error) {
				return s.game.AddTroop(ctx, owner, name, pos, uint64(s.config.rounds)+100)
			})
			if err != nil {
				return err
			}
			s.troops = append(s.troops, troop{id: id, owner: owner, position: pos})
			s.moverIDs = append(s.moverIDs, id)
		case i%2 == 0:
			if _, err := measure(&s.setup, "spawn_city", func() (foundation.EntityID, error) {
				return s.game.AddCity(ctx, owner, name, pos)
			}); err != nil {
				return err
			}
		default:
			if _, err := measure(&s.setup, "spawn_resource", func() (foundation.EntityID, error) {
				return s.game.AddResource(ctx, name, pos, 100)
			}); err != nil {
				return err
			}
		}
		s.report.Spawned++
	}
	return nil
}

func (s *slgScenario) step(ctx context.Context, round int) {
	if s.config.SLGTroopParallelism != 0 {
		s.dispatchRound(ctx, round)
		return
	}
	if s.config.Distribution == "war" {
		s.battles(ctx, round)
	}
	s.march(ctx, round)
	if ctx.Err() != nil {
		return
	}
	if s.space != nil {
		start := time.Now()
		err := s.runtime.Advance(ctx)
		s.work.record("event_advance", time.Since(start), err)
	}
	s.pollArrivals(ctx)
	s.observeCameras(ctx, round, nil)
}

func (s *slgScenario) observeCameras(ctx context.Context, round int, cameras []slg.CameraRequest) {
	var frame *slg.CapturedCameras
	if s.config.BatchAOI && s.config.Observers > 0 {
		if cameras == nil {
			cameras = make([]slg.CameraRequest, s.config.Observers)
			for i := range cameras {
				if ctx.Err() != nil {
					return
				}
				cameras[i] = s.cameraRequest(round, i)
			}
		}
		captured, err := measure(&s.work, "camera_snapshot", func() (*slg.CapturedCameras, error) {
			return s.captureCameras(ctx, cameras)
		})
		if err != nil {
			return
		}
		frame = captured
	}
	for i := range s.config.Observers {
		if ctx.Err() != nil {
			return
		}
		var request slg.CameraRequest
		if cameras != nil {
			request = cameras[i]
		} else {
			request = s.cameraRequest(round, i)
		}
		scene, err := measure(&s.work, "camera_lod"+strconv.Itoa(request.Camera.Zoom), func() (slg.Scene, error) {
			if frame != nil {
				return frame.Scene(ctx, i)
			}
			return s.game.Camera(ctx, request.Actor, request.Camera)
		})
		if err == nil {
			s.report.VisibleItems += uint64(len(scene.Entities) + len(scene.Chunks))
		}
	}
}

func (s *slgScenario) captureCameras(ctx context.Context, cameras []slg.CameraRequest) (*slg.CapturedCameras, error) {
	if s.observer.ID == "" {
		return s.game.CaptureCameras(ctx, cameras)
	}
	if s.observer.Serial >= math.MaxUint64-1 {
		return nil, profile.ErrCapacity
	}
	s.observer.Serial++
	return s.game.CaptureCamerasObserved(ctx, &s.observer, cameras)
}

func (s *slgScenario) releaseCameraObserver(ctx context.Context) {
	s.observer.Serial++
	s.game.ReleaseCameraObservation(ctx, &s.observer)
}

func (s *slgScenario) cameraRequest(round, observer int) slg.CameraRequest {
	actor := north
	if observer%2 == 1 {
		actor = south
	}
	return slg.CameraRequest{Actor: actor, Camera: s.camera(round, observer)}
}

func (s *slgScenario) battles(ctx context.Context, round int) {
	requestID := intent("battle", round)
	for i := 1; i < len(s.troops) && ctx.Err() == nil; i += 2 {
		a, b := s.troops[i-1], s.troops[i]
		if round%2 == 1 {
			a, b = b, a
		}
		start := time.Now()
		err := s.game.Battle(ctx, a.owner, slg.BattleRequest{ID: requestID, Troop: a.id, Target: b.id})
		s.work.record("battle", time.Since(start), err)
	}
}

func (s *slgScenario) march(ctx context.Context, round int) {
	requestID := intent("march", round)
	for i := range s.troops {
		if ctx.Err() != nil {
			return
		}
		troop := &s.troops[i]
		if troop.marching {
			continue
		}
		target := s.target(troop.position, round)
		request := slg.MarchRequest{ID: requestID, Troop: troop.id, Waypoints: []foundation.Vec2{target}, Speed: 32}
		start := time.Now()
		err := s.game.March(ctx, troop.owner, request)
		s.work.record("march", time.Since(start), err)
		if err == nil {
			troop.marching = true
			s.report.MarchesPending++
		}
	}
}

func (s *slgScenario) pollArrivals(ctx context.Context) {
	for i := range s.troops {
		if ctx.Err() != nil {
			return
		}
		troop := &s.troops[i]
		if !troop.marching {
			continue
		}
		state, err := measure(&s.work, "arrival_poll", func() (slg.TroopState, error) {
			return s.game.Troop(ctx, troop.owner, troop.id)
		})
		if err == nil && state.Status == slg.Arrived {
			troop.position = state.StoredPosition
			troop.marching = false
			s.report.MarchesPending--
			s.report.Arrivals++
		}
	}
}

func (s *slgScenario) target(position foundation.Vec2, round int) foundation.Vec2 {
	b := s.config.bounds
	target := position
	switch s.config.Distribution {
	case "arrivals":
		target.X += .25
		if !b.Owns(target) || target == position {
			target.X = position.X - .25
		}
	case "war":
		target.X = s.origin.X + .5
		if round%2 == 1 || target == position {
			target.X = s.origin.X - .5
		}
	default:
		target = s.point()
	}
	target = clip(b, target)
	if target == position {
		// Guarantee a useful hop even if the file-supplied bounds have
		// coarse float64 resolution or the sampled point equals its origin.
		target.X = math.Nextafter(position.X, b.Max.X)
		if !b.Owns(target) {
			target.X = math.Nextafter(position.X, b.Min.X)
		}
	}
	return target
}

func (s *slgScenario) camera(round, observer int) slg.Camera {
	zoom := 0
	if s.config.Distribution == "zoom" || s.config.Distribution == "war" {
		zoom = (round + observer) % 3
	}
	b, pos := s.config.bounds, s.point()
	if s.config.Distribution == "war" {
		pos = s.near(s.origin, 3)
	} else if s.config.SLGFocusedCameras {
		// Reuse the two uniform draws so camera placement does not perturb
		// the later seeded march offers.
		width := 6 * s.config.ChunkSize
		x := (pos.X-b.Min.X)/(b.Max.X-b.Min.X) - .5
		y := (pos.Y-b.Min.Y)/(b.Max.Y-b.Min.Y) - .5
		centerX := s.origin.X + float64(round%3-1)*s.config.ChunkSize
		pos = clip(b, foundation.Vec2{X: centerX + width*x, Y: s.origin.Y + width*y})
	}
	limit := max(b.Max.X-b.Min.X, b.Max.Y-b.Min.Y)
	radius := min(limit, max(8, s.config.ChunkSize)) * float64(uint(1)<<zoom)
	camera := slg.Camera{
		Bounds: foundation.Bounds{
			Min: foundation.Vec2{X: max(b.Min.X, pos.X-radius), Y: max(b.Min.Y, pos.Y-radius)},
			Max: foundation.Vec2{X: min(b.Max.X, pos.X+radius), Y: min(b.Max.Y, pos.Y+radius)},
		},
		Zoom: zoom,
	}
	if zoom == 1 {
		if coord, err := foundation.LocateGrid(pos, s.config.ChunkSize); err == nil {
			camera.Chunks = []foundation.GridCoord{coord}
		}
	}
	return camera
}
