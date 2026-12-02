package slg

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
)

type Camera struct {
	Bounds foundation.Bounds      `json:"bounds"`
	Chunks []foundation.GridCoord `json:"chunks,omitempty"`
	Zoom   int                    `json:"zoom"`
}

type Scene struct {
	Entities []entity.View  `json:"entities,omitempty"`
	Chunks   []ChunkSummary `json:"chunks,omitempty"`
}

type ChunkSummary struct {
	Coord     foundation.GridCoord `json:"coord"`
	Cities    uint64               `json:"cities"`
	Resources uint64               `json:"resources"`
	Troops    uint64               `json:"troops"`
}

// Camera returns entities or stable-chunk aggregates at the requested LOD.
// When both boundaries and chunks are specified, their intersection applies.
// Visibility is evaluated on the interpolated position before any projection.
func (g *Game) Camera(ctx context.Context, actor string, camera Camera) (Scene, error) {
	selection, err := g.selectCamera(actor, camera)
	if err != nil {
		return Scene{}, err
	}
	views, at, err := g.cameraViews(ctx, []cameraSelection{selection}, nil)
	if err != nil {
		return Scene{}, err
	}
	var result cameraResult
	for i, view := range views {
		if i%256 == 0 && ctx.Err() != nil {
			return Scene{}, ctx.Err()
		}
		item, ok := g.cameraView(view, at)
		if !ok || !selection.accepts(g.config.Visibility, item.view) {
			continue
		}
		var coord foundation.GridCoord
		if selection.lod.Aggregate || len(selection.chunks) != 0 {
			coord, err = foundation.LocateGrid(item.view.Position, g.config.ChunkSize)
			if err != nil {
				return Scene{}, err
			}
			if _, include := selection.chunks[coord]; len(selection.chunks) != 0 && !include {
				continue
			}
		}
		result.add(item, coord, selection.lod)
	}
	if err := ctx.Err(); err != nil {
		return Scene{}, err
	}
	return result.scene(), nil
}

type cameraSelection struct {
	actor     string
	bounds    foundation.Bounds
	useBounds bool
	chunks    map[foundation.GridCoord]struct{}
	lod       LOD
}

func (g *Game) selectCamera(actor string, camera Camera) (cameraSelection, error) {
	if !validIdentity(actor) || !camera.Bounds.Valid() {
		return cameraSelection{}, profile.ErrInput
	}
	lod, exists := g.config.Levels[camera.Zoom]
	if !exists {
		return cameraSelection{}, ErrZoom
	}
	sel := cameraSelection{
		actor: actor, bounds: camera.Bounds, lod: lod,
		useBounds: len(camera.Chunks) == 0 || camera.Bounds != (foundation.Bounds{}),
	}
	if len(camera.Chunks) != 0 {
		sel.chunks = make(map[foundation.GridCoord]struct{}, len(camera.Chunks))
		for _, chunk := range camera.Chunks {
			sel.chunks[chunk] = struct{}{}
		}
	}
	return sel, nil
}

func (s cameraSelection) accepts(visibility Visibility, view entity.View) bool {
	return (!s.useBounds || s.bounds.Contains(view.Position)) &&
		visibility(s.actor, view) &&
		(len(s.lod.Kinds) == 0 || slices.Contains(s.lod.Kinds, view.Kind))
}

type cameraEntity struct {
	view   entity.View
	status MarchStatus
}

func (g *Game) cameraViews(ctx context.Context, selections []cameraSelection, observer *profile.Observer) ([]entity.View, time.Time, error) {
	if err := ctx.Err(); err != nil {
		return nil, time.Time{}, err
	}
	bounds := g.config.Bounds
	if len(selections) != 0 {
		regions, troopCandidates, bounded := g.cameraRegions(selections)
		if err := ctx.Err(); err != nil {
			return nil, time.Time{}, err
		}
		if bounded {
			if len(regions) == 0 {
				g.ReleaseCameraObservation(ctx, observer)
				return nil, g.config.Now().UTC(), nil
			}
			views, err := g.queryCameraRegions(ctx, observer, regions, cameraGlobalKind(troopCandidates))
			if err == nil {
				return uniqueCameraViews(views), g.config.Now().UTC(), nil
			}
			if !errors.Is(err, profile.ErrCandidateQueryUnsupported) {
				return nil, time.Time{}, err
			}
			if !troopCandidates {
				bounds = regions[0]
				for _, region := range regions[1:] {
					bounds.Min.X, bounds.Min.Y = min(bounds.Min.X, region.Min.X), min(bounds.Min.Y, region.Min.Y)
					bounds.Max.X, bounds.Max.Y = max(bounds.Max.X, region.Max.X), max(bounds.Max.Y, region.Max.Y)
				}
			}
		} else if query := g.cameraChunkQuery(observer); g.config.CameraChunkCoverage && query != nil {
			envelope, coverage, troopCandidates, err := g.cameraChunkCoverage(ctx, selections)
			if err != nil {
				return nil, time.Time{}, err
			}
			if coverage != nil {
				views, err := query(ctx, envelope, coverage, cameraGlobalKind(troopCandidates))
				if err == nil {
					return uniqueCameraViews(views), g.config.Now().UTC(), nil
				}
				if !errors.Is(err, profile.ErrCandidateQueryUnsupported) {
					return nil, time.Time{}, err
				}
			}
		}
	}

	// Legacy runtimes need the full Space to find trajectories anchored
	// beyond the camera view. Unconstrained snapshots also use this path.
	world, err := interest.Rectangle(bounds)
	if err != nil {
		return nil, time.Time{}, err
	}
	query := g.runtime.Query
	if snapshot, ok := g.runtime.(profile.SnapshotRuntime); ok && bounds == g.config.Bounds {
		query = snapshot.QuerySnapshot
	}
	views, err := query(ctx, world)
	if err != nil {
		return nil, time.Time{}, err
	}
	g.ReleaseCameraObservation(ctx, observer)
	return uniqueCameraViews(views), g.config.Now().UTC(), nil
}

func cameraGlobalKind(troops bool) string {
	if troops {
		return KindTroop
	}
	return ""
}

func (g *Game) queryCameraRegions(ctx context.Context, observer *profile.Observer, regions []foundation.Bounds, kind string) ([]entity.View, error) {
	if runtime, ok := g.runtime.(profile.ObservedCandidateRuntime); ok && observer != nil {
		return runtime.QueryObservedCandidates(ctx, observer, regions, kind)
	}
	if runtime, ok := g.runtime.(profile.CandidateRuntime); ok {
		return runtime.QueryCandidates(ctx, regions, kind)
	}
	return nil, profile.ErrCandidateQueryUnsupported
}

func (g *Game) cameraChunkQuery(observer *profile.Observer) func(context.Context, foundation.Bounds, *interest.ChunkCoverage, string) ([]entity.View, error) {
	if runtime, ok := g.runtime.(profile.ObservedCandidateRuntime); ok && observer != nil {
		return func(ctx context.Context, bounds foundation.Bounds, coverage *interest.ChunkCoverage, kind string) ([]entity.View, error) {
			return runtime.QueryObservedChunkCandidates(ctx, observer, bounds, coverage, kind)
		}
	}
	if runtime, ok := g.runtime.(profile.ChunkCandidateRuntime); ok {
		return runtime.QueryChunkCandidates
	}
	return nil
}

// cameraRegions computes a conservative union for stored positions. The
// final membership check still uses the exact grid and camera rules.
func (g *Game) cameraRegions(selections []cameraSelection) ([]foundation.Bounds, bool, bool) {
	world := g.cameraWorldBounds()
	lo, _ := foundation.LocateGrid(world.Min, g.config.ChunkSize)
	hi, _ := foundation.LocateGrid(world.Max, g.config.ChunkSize)

	var regions []foundation.Bounds
	seen := make(map[foundation.Bounds]struct{})
	troopCandidates := false
	add := func(bounds foundation.Bounds) bool {
		if !bounds.Valid() {
			return true
		}
		if _, exists := seen[bounds]; exists {
			return true
		}
		if len(regions) == profile.MaxCandidateRegions {
			return false
		}
		seen[bounds] = struct{}{}
		regions = append(regions, bounds)
		return true
	}
	for _, sel := range selections {
		bounds := world
		if sel.useBounds {
			bounds = intersectBounds(world, sel.bounds)
		}
		if !bounds.Valid() {
			continue
		}
		troopCandidates = troopCandidates || len(sel.lod.Kinds) == 0 || slices.Contains(sel.lod.Kinds, KindTroop)
		if len(sel.chunks) == 0 {
			if !add(bounds) {
				return nil, troopCandidates, false
			}
			continue
		}
		for coord := range sel.chunks {
			if coord.X < lo.X || coord.X > hi.X || coord.Y < lo.Y || coord.Y > hi.Y {
				continue
			}
			chunk := chunkSpanBounds(coord, coord, g.config.ChunkSize)
			if !add(intersectBounds(bounds, chunk)) {
				return nil, troopCandidates, false
			}
		}
	}
	// Canonicalize the union so equivalent batches share a replica baseline.
	slices.SortFunc(regions, func(a, b foundation.Bounds) int {
		for _, order := range [4]int{cmp.Compare(a.Min.X, b.Min.X), cmp.Compare(a.Min.Y, b.Min.Y),
			cmp.Compare(a.Max.X, b.Max.X), cmp.Compare(a.Max.Y, b.Max.Y)} {
			if order != 0 {
				return order
			}
		}
		return 0
	})
	return regions, troopCandidates, true
}

func (g *Game) cameraWorldBounds() foundation.Bounds {
	world := g.config.Bounds
	world.Max.X = math.Nextafter(world.Max.X, world.Min.X)
	world.Max.Y = math.Nextafter(world.Max.Y, world.Min.Y)
	return world
}

func chunkSpanBounds(lo, hi foundation.GridCoord, size float64) foundation.Bounds {
	// Widen rounded chunk edges outward. Exact membership still uses
	// LocateGrid in the final projection.
	return foundation.Bounds{
		Min: foundation.Vec2{
			X: math.Nextafter(float64(lo.X)*size, math.Inf(-1)),
			Y: math.Nextafter(float64(lo.Y)*size, math.Inf(-1)),
		},
		Max: foundation.Vec2{
			X: math.Nextafter(float64(hi.X+1)*size, math.Inf(1)),
			Y: math.Nextafter(float64(hi.Y+1)*size, math.Inf(1)),
		},
	}
}

func intersectBounds(a, b foundation.Bounds) foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: max(a.Min.X, b.Min.X), Y: max(a.Min.Y, b.Min.Y)},
		Max: foundation.Vec2{X: min(a.Max.X, b.Max.X), Y: min(a.Max.Y, b.Max.Y)},
	}
}

func uniqueCameraViews(views []entity.View) []entity.View {
	// Built-in runtimes return unique IDs in ascending order.
	for i := 1; i < len(views); i++ {
		if views[i-1].ID < views[i].ID {
			continue
		}
		newest := make(map[foundation.EntityID]entity.View, len(views))
		for _, view := range views {
			prior, exists := newest[view.ID]
			if !exists || view.Version > prior.Version {
				newest[view.ID] = view
			}
		}
		unique := make([]entity.View, 0, len(newest))
		for _, view := range newest {
			unique = append(unique, view)
		}
		return unique
	}
	return views
}

func (g *Game) cameraView(view entity.View, at time.Time) (cameraEntity, bool) {
	if !g.config.Bounds.Contains(view.Position) {
		return cameraEntity{}, false
	}
	var status MarchStatus
	switch view.Kind {
	case KindCity, KindResource:
	case KindTroop:
		route, err := decodeRoute(view)
		if err != nil {
			return cameraEntity{}, false
		}
		status = route.Status
		view.Position = route.position(view.Position, at)
	default:
		return cameraEntity{}, false
	}
	return cameraEntity{view: view, status: status}, g.config.Bounds.Owns(view.Position)
}

type cameraResult struct {
	entities  []entity.View
	summaries map[foundation.GridCoord]ChunkSummary
}

func (r *cameraResult) add(item cameraEntity, coord foundation.GridCoord, lod LOD) {
	if lod.Aggregate {
		if r.summaries == nil {
			r.summaries = make(map[foundation.GridCoord]ChunkSummary)
		}
		r.summaries[coord] = count(r.summaries[coord], coord, item.view.Kind)
		return
	}
	r.entities = append(r.entities, project(item.view, item.status, lod))
}

func (r cameraResult) scene() Scene {
	slices.SortFunc(r.entities, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	scene := Scene{Entities: r.entities}
	if len(r.summaries) > 0 {
		scene.Chunks = make([]ChunkSummary, 0, len(r.summaries))
		for _, summary := range r.summaries {
			scene.Chunks = append(scene.Chunks, summary)
		}
	}
	slices.SortFunc(scene.Chunks, func(a, b ChunkSummary) int {
		if x := cmp.Compare(a.Coord.X, b.Coord.X); x != 0 {
			return x
		}
		return cmp.Compare(a.Coord.Y, b.Coord.Y)
	})
	return scene
}

func project(view entity.View, status MarchStatus, lod LOD) entity.View {
	var fields map[string][]byte
	for _, key := range lod.Components {
		var value []byte
		switch key {
		case OwnerKey, RouteKey:
			continue
		case StatusKey:
			if status == "" {
				continue
			}
			value = []byte(status)
		default:
			field, exists := view.Components[key]
			if !exists {
				continue
			}
			value = bytes.Clone(field)
		}
		if fields == nil {
			fields = make(map[string][]byte)
		}
		fields[key] = value
	}
	view.Components = fields
	return view
}

func count(summary ChunkSummary, coord foundation.GridCoord, kind string) ChunkSummary {
	summary.Coord = coord
	switch kind {
	case KindCity:
		summary.Cities++
	case KindResource:
		summary.Resources++
	case KindTroop:
		summary.Troops++
	}
	return summary
}
