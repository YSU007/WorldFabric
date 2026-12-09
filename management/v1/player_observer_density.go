package v1

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

const (
	PlayerObserverDensityQuery = "player-observer-density"
	PlayerObserverDensityPath  = PlayerObserverPath + "/density"
	ObserverDensityRegionQuery = "observer-density-region"
)

// PlayerObserverDensity counts the completed centers of registered Player
// Observer projections in one Profile. Distinct projections of the same
// entity remain distinct. The source is never a Studio camera subscription.
type PlayerObserverDensity struct {
	ControlScope
	OpenSessions uint64               `json:"openSessions,string"`
	Unobserved   uint64               `json:"unobservedSessions,string"`
	Centers      DebugObserverDensity `json:"centers"`
}

func (p PlayerObserverDensity) matches(world foundation.WorldID, space foundation.SpaceID, region *foundation.Bounds) bool {
	if p.InstanceID == "" || p.WorldID != world || p.SpaceID != space ||
		!p.Centers.valid(profile.MaxPlayerObserverCenters) || !p.Centers.matchesRegion(region) {
		return false
	}
	total := p.Centers.Total
	if p.Centers.Region != nil {
		total += p.Centers.Region.Outside
	}
	return total <= p.OpenSessions && p.OpenSessions-total == p.Unobserved
}

func (d *DebugObserverDensity) matchesRegion(expected *foundation.Bounds) bool {
	if expected == nil {
		return d.Region == nil
	}
	return d.Region != nil && d.Region.Bounds == *expected
}

func parseObserverDensityBounds(values url.Values) (*foundation.Bounds, error) {
	raw, ok := values["bounds"]
	if !ok {
		return nil, nil
	}
	if len(raw) != 1 {
		return nil, ErrBadQuery
	}
	bounds, err := ParseTileRegionBounds(raw[0])
	return &bounds, err
}

func appendObserverDensityBounds(values url.Values, bounds *foundation.Bounds) {
	if bounds == nil {
		return
	}
	edges := [...]float64{bounds.Min.X, bounds.Min.Y, bounds.Max.X, bounds.Max.Y}
	parts := make([]string, len(edges))
	for i, edge := range edges {
		parts[i] = strconv.FormatFloat(edge, 'g', -1, 64)
	}
	values.Set("bounds", strings.Join(parts, ","))
}

type PlayerObserverDensityReader interface {
	PlayerObserverDensity(context.Context, foundation.WorldID, foundation.SpaceID) (PlayerObserverDensity, error)
}

type PlayerObserverDensityRegionReader interface {
	PlayerObserverDensityInRegion(context.Context, foundation.WorldID, foundation.SpaceID, foundation.Bounds) (PlayerObserverDensity, error)
}

func PlayerObserverDensityHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		world, space, err := ParseScope(values)
		instances := values["instance"]
		if err != nil || len(instances) > 1 || len(instances) == 1 && (instances[0] == "" || len(instances[0]) > 128) {
			WriteError(w, ErrBadQuery)
			return
		}
		region, err := parseObserverDensityBounds(values)
		if err != nil {
			WriteError(w, err)
			return
		}
		backend, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		var out PlayerObserverDensity
		if region != nil {
			source, ok := backend.(PlayerObserverDensityRegionReader)
			if !ok {
				WriteError(w, ErrUnsupported)
				return
			}
			out, err = source.PlayerObserverDensityInRegion(r.Context(), world, space, *region)
		} else {
			source, ok := backend.(PlayerObserverDensityReader)
			if !ok {
				WriteError(w, ErrUnsupported)
				return
			}
			out, err = source.PlayerObserverDensity(r.Context(), world, space)
		}
		if err == nil && !out.matches(world, space, region) {
			err = ErrUnavailable
		}
		if err == nil && len(instances) == 1 && instances[0] != out.InstanceID {
			err = ErrNotFound
		}
		reply(w, out, err)
	}
}

func (c *Client) PlayerObserverDensity(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (PlayerObserverDensity, error) {
	return c.playerObserverDensity(ctx, world, space, nil)
}

func (c *Client) PlayerObserverDensityInRegion(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, region foundation.Bounds) (PlayerObserverDensity, error) {
	return c.playerObserverDensity(ctx, world, space, &region)
}

func (c *Client) playerObserverDensity(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, region *foundation.Bounds) (PlayerObserverDensity, error) {
	if world == "" || space == "" || region != nil && !validTileBounds(*region) {
		return PlayerObserverDensity{}, ErrBadQuery
	}
	query := scope(world, space)
	appendObserverDensityBounds(query, region)
	var result PlayerObserverDensity
	if err := c.get(ctx, "/observers/player/density", query, &result); err != nil {
		return PlayerObserverDensity{}, err
	}
	if !result.matches(world, space, region) || c.instance != "" && c.instance != result.InstanceID {
		return PlayerObserverDensity{}, ErrUnavailable
	}
	return result, nil
}
