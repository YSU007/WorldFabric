package slg

import (
	"bytes"
	"cmp"
	"context"
	"slices"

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
	if !validIdentity(actor) || !camera.Bounds.Valid() {
		return Scene{}, profile.ErrInput
	}
	lod, exists := g.config.Levels[camera.Zoom]
	if !exists {
		return Scene{}, ErrZoom
	}
	// Searching the full logical Space is conservative: the stored waypoint
	// may be outside the viewport even when the live position is inside it.
	world, err := interest.Rectangle(g.config.Bounds)
	if err != nil {
		return Scene{}, err
	}
	candidates, err := g.runtime.Query(ctx, world)
	if err != nil {
		return Scene{}, err
	}
	now := g.config.Now().UTC()
	chunks := make(map[foundation.GridCoord]struct{}, len(camera.Chunks))
	for _, chunk := range camera.Chunks {
		chunks[chunk] = struct{}{}
	}
	usesBounds := len(chunks) == 0 || camera.Bounds != (foundation.Bounds{})
	summaries := make(map[foundation.GridCoord]ChunkSummary)
	var scene Scene
	for _, view := range candidates {
		switch view.Kind {
		case KindCity, KindResource, KindTroop:
		default:
			continue
		}
		status := MarchStatus("")
		if view.Kind == KindTroop {
			route, err := decodeRoute(view)
			if err != nil {
				continue
			}
			status = route.Status
			view.Position = route.position(view.Position, now)
		}
		if !g.config.Bounds.Owns(view.Position) || (usesBounds && !camera.Bounds.Contains(view.Position)) ||
			!g.config.Visibility(actor, view) {
			continue
		}
		if len(lod.Kinds) != 0 && !slices.Contains(lod.Kinds, view.Kind) {
			continue
		}
		if lod.Aggregate || len(chunks) > 0 {
			chunk, err := foundation.LocateGrid(view.Position, g.config.ChunkSize)
			if err != nil {
				return Scene{}, err
			}
			if _, included := chunks[chunk]; len(chunks) > 0 && !included {
				continue
			}
			if lod.Aggregate {
				summaries[chunk] = count(summaries[chunk], chunk, view.Kind)
				continue
			}
		}
		scene.Entities = append(scene.Entities, project(view, status, lod))
	}
	slices.SortFunc(scene.Entities, func(a, b entity.View) int { return cmp.Compare(a.ID, b.ID) })
	for _, summary := range summaries {
		scene.Chunks = append(scene.Chunks, summary)
	}
	slices.SortFunc(scene.Chunks, func(a, b ChunkSummary) int {
		if x := cmp.Compare(a.Coord.X, b.Coord.X); x != 0 {
			return x
		}
		return cmp.Compare(a.Coord.Y, b.Coord.Y)
	})
	return scene, nil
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
