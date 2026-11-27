package slg

import (
	"bytes"
	"cmp"
	"context"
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
	views, at, err := g.cameraViews(ctx)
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

func (g *Game) cameraViews(ctx context.Context) ([]entity.View, time.Time, error) {
	// Stored waypoints can lie outside a viewport that contains the live
	// position. Query the full Space before interpolating any trajectories.
	world, err := interest.Rectangle(g.config.Bounds)
	if err != nil {
		return nil, time.Time{}, err
	}
	views, err := g.runtime.Query(ctx, world)
	if err != nil {
		return nil, time.Time{}, err
	}
	return uniqueCameraViews(views), g.config.Now().UTC(), nil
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
