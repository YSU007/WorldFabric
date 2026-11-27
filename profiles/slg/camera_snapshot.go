package slg

import (
	"context"
	"math"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

// CameraRequest identifies the viewer and region of one observation.
type CameraRequest struct {
	Actor  string
	Camera Camera
}

// CameraSnapshot is a read-only view of the public states returned by one
// runtime query, with all trajectories projected at the same time. The
// underlying runtime determines read consistency across nodes.
type CameraSnapshot struct {
	game    *Game
	at      time.Time
	world   foundation.Bounds
	buckets map[foundation.GridCoord][]cameraEntity
}

// CameraSnapshot fetches the world once and indexes the interpolated positions
// by stable ChunkID, independently of current entity authority.
func (g *Game) CameraSnapshot(ctx context.Context) (*CameraSnapshot, error) {
	return g.cameraSnapshot(ctx, nil)
}

func (g *Game) cameraSnapshot(ctx context.Context, selections []cameraSelection) (*CameraSnapshot, error) {
	views, at, err := g.cameraViews(ctx, selections)
	if err != nil {
		return nil, err
	}
	// World ownership is half-open, while a camera rectangle is closed. Clip
	// to the final representable interior point before resolving grid spans.
	world := g.config.Bounds
	world.Max.X = math.Nextafter(world.Max.X, world.Min.X)
	world.Max.Y = math.Nextafter(world.Max.Y, world.Min.Y)
	snapshot := &CameraSnapshot{
		game: g, at: at, world: world,
		buckets: make(map[foundation.GridCoord][]cameraEntity),
	}
	for i, view := range views {
		if i%256 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		item, ok := g.cameraView(view, at)
		if !ok {
			continue
		}
		coord, err := foundation.LocateGrid(item.view.Position, g.config.ChunkSize)
		if err != nil {
			return nil, err
		}
		snapshot.buckets[coord] = append(snapshot.buckets[coord], item)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// At is the simulation time used to interpolate all troops in the snapshot.
func (s *CameraSnapshot) At() time.Time { return s.at }

// Camera observes one camera in a previously captured snapshot. It evaluates
// authorization separately for every viewer before projection or aggregation.
func (s *CameraSnapshot) Camera(ctx context.Context, actor string, camera Camera) (Scene, error) {
	selection, err := s.game.selectCamera(actor, camera)
	if err != nil {
		return Scene{}, err
	}
	return s.project(ctx, selection)
}

// CapturedCameras contains one captured observation and its selected cameras.
// Scene cannot request new regions outside the captured candidate set.
type CapturedCameras struct {
	snapshot   *CameraSnapshot
	selections []cameraSelection
}

// CaptureCameras captures a shared observation for the specified requests.
func (g *Game) CaptureCameras(ctx context.Context, requests []CameraRequest) (*CapturedCameras, error) {
	capture := &CapturedCameras{selections: make([]cameraSelection, len(requests))}
	if len(requests) == 0 {
		return capture, ctx.Err()
	}
	for i, request := range requests {
		selection, err := g.selectCamera(request.Actor, request.Camera)
		if err != nil {
			return nil, err
		}
		capture.selections[i] = selection
	}
	snapshot, err := g.cameraSnapshot(ctx, capture.selections)
	if err != nil {
		return nil, err
	}
	capture.snapshot = snapshot
	return capture, nil
}

// Scene projects the request at index using the captured simulation time.
func (s *CapturedCameras) Scene(ctx context.Context, index int) (Scene, error) {
	if index < 0 || index >= len(s.selections) {
		return Scene{}, profile.ErrInput
	}
	return s.snapshot.project(ctx, s.selections[index])
}

// CameraBatch observes multiple cameras using one runtime query and snapshot.
// It returns scenes in the requested order.
func (g *Game) CameraBatch(ctx context.Context, requests []CameraRequest) ([]Scene, error) {
	if len(requests) == 0 {
		return nil, ctx.Err()
	}
	capture, err := g.CaptureCameras(ctx, requests)
	if err != nil {
		return nil, err
	}
	scenes := make([]Scene, len(requests))
	for i := range scenes {
		scenes[i], err = capture.Scene(ctx, i)
		if err != nil {
			return nil, err
		}
	}
	return scenes, nil
}

func (s *CameraSnapshot) project(ctx context.Context, selection cameraSelection) (Scene, error) {
	var result cameraResult
	acceptBucket := func(coord foundation.GridCoord, bucket []cameraEntity) error {
		for i, item := range bucket {
			if i%256 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if selection.accepts(s.game.config.Visibility, item.view) {
				result.add(item, coord, selection.lod)
			}
		}
		return nil
	}

	err := s.visitBuckets(ctx, selection, acceptBucket)
	if err != nil {
		return Scene{}, err
	}
	return result.scene(), nil
}

func (s *CameraSnapshot) visitBuckets(ctx context.Context, selection cameraSelection,
	visit func(foundation.GridCoord, []cameraEntity) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(selection.chunks) != 0 {
		for coord := range selection.chunks {
			if err := visit(coord, s.buckets[coord]); err != nil {
				return err
			}
		}
		return ctx.Err()
	}

	clipped := intersectBounds(selection.bounds, s.world)
	if !clipped.Valid() {
		return nil
	}
	lo, err := foundation.LocateGrid(clipped.Min, s.game.config.ChunkSize)
	if err != nil {
		return err
	}
	hi, err := foundation.LocateGrid(clipped.Max, s.game.config.ChunkSize)
	if err != nil {
		return err
	}
	width, height := hi.X-lo.X+1, hi.Y-lo.Y+1
	// For a large or sparse extent, inspect populated Chunk IDs instead of
	// enumerating empty coordinates or multiplying potentially huge widths.
	if width > int64(len(s.buckets))/height {
		for coord, bucket := range s.buckets {
			if coord.X >= lo.X && coord.X <= hi.X && coord.Y >= lo.Y && coord.Y <= hi.Y {
				if err := visit(coord, bucket); err != nil {
					return err
				}
			}
		}
		return ctx.Err()
	}
	for x := lo.X; x <= hi.X; x++ {
		for y := lo.Y; y <= hi.Y; y++ {
			coord := foundation.GridCoord{X: x, Y: y}
			if err := visit(coord, s.buckets[coord]); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}
