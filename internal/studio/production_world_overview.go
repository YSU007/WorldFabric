package studio

import (
	"context"
	"errors"
	"math"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	v1 "distributed_world_engine/management/v1"
)

const maxProductionWorldSpaces = 8

type ProductionWorldRoster struct {
	World   foundation.WorldID      `json:"world"`
	Sources []ProductionSpaceSource `json:"sources"`
}

type ProductionSpaceSource struct {
	Connection string             `json:"connection"`
	Space      foundation.SpaceID `json:"space"`
}

func (p *Production) configureWorldRosters(configured []ProductionWorldRoster) error {
	if len(configured) > len(p.endpoints)/2 {
		return errors.New("too many Production Studio world rosters")
	}
	p.worldRosters = make(map[string]*ProductionWorldRoster)
	for _, configuredRoster := range configured {
		roster := configuredRoster
		if roster.World == "" || len(roster.World) > 128 || len(roster.Sources) < 2 || len(roster.Sources) > maxProductionWorldSpaces {
			return errors.New("invalid Production Studio world roster")
		}
		spaces := make(map[foundation.SpaceID]bool, len(roster.Sources))
		roster.Sources = slices.Clone(roster.Sources)
		for _, source := range roster.Sources {
			if source.Space == "" || len(source.Space) > 128 || spaces[source.Space] ||
				p.endpoints[source.Connection] == nil || p.worldRosters[source.Connection] != nil {
				return errors.New("world roster requires distinct configured Space and connection pairs")
			}
			spaces[source.Space] = true
			p.worldRosters[source.Connection] = &roster
		}
	}
	return nil
}

func (p *Production) authorizedWorldRoster(connection string, identity *productionIdentity) *ProductionWorldRoster {
	roster := p.worldRosters[connection]
	if roster == nil || !managementhttp.AllowsRead(identity.Role, "diagnostics") {
		return nil
	}
	for _, source := range roster.Sources {
		if !slices.Contains(identity.Connections, source.Connection) {
			return nil
		}
	}
	return roster
}

func worldRosterSpace(caps v1.Capabilities, world foundation.WorldID, expected foundation.SpaceID) bool {
	return caps.WorldID == world && len(caps.Spaces) == 1 && caps.Spaces[0].ID == expected &&
		caps.InstanceID != "" && slices.Contains(caps.Queries, v1.WorldOverviewQuery)
}

func (p *Production) serveWorldRoster(w http.ResponseWriter, r *http.Request, connection string, roster *ProductionWorldRoster) {
	query := r.URL.Query()
	world, err := v1.ParseWorldScope(query)
	if err != nil || len(query) != 3 || len(query["instance"]) != 1 || query.Get("instance") == "" || len(query.Get("instance")) > 128 {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	if world != roster.World {
		v1.WriteError(w, v1.ErrForbidden)
		return
	}
	instance := query.Get("instance")
	children := make([]v1.Backend, 0, len(roster.Sources))
	for _, source := range roster.Sources {
		children = append(children, p.endpoints[source.Connection].upstream)
	}
	ctx, end := context.WithTimeout(r.Context(), 2300*time.Millisecond)
	defer end()
	outcomes, err := gather(ctx, children, func(i int, backend v1.Backend) (v1.WorldOverview, error) {
		member := roster.Sources[i]
		scope := ""
		if member.Connection == connection {
			scope = instance
		}
		probe, done := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer done()
		return worldRosterRead(probe, backend, world, member.Space, scope)
	})
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	out := v1.WorldOverview{
		InstanceID: instance, WorldID: world, Consistency: v1.WorldOverviewSamples,
		Coverage: v1.TileCoverageComplete, Spaces: []v1.WorldSpaceSample{}, MissingSpaces: []foundation.SpaceID{},
	}
	for _, result := range outcomes {
		member := roster.Sources[result.index]
		if result.err != nil && member.Connection == connection {
			v1.WriteError(w, result.err)
			return
		}
		if result.err != nil || len(result.value.Spaces) != 1 {
			out.MissingSpaces = append(out.MissingSpaces, member.Space)
			out.Coverage = v1.TileCoveragePartial
			continue
		}
		sample := result.value.Spaces[0]
		if sample.LogicalCount > math.MaxUint64-out.KnownCount {
			v1.WriteError(w, v1.ErrUnavailable)
			return
		}
		sample.SourceConnection, sample.SourceInstance = member.Connection, result.value.InstanceID
		out.KnownCount += sample.LogicalCount
		out.Spaces = append(out.Spaces, sample)
	}
	write(w, out, nil)
}

func worldRosterRead(ctx context.Context, backend v1.Backend, world foundation.WorldID,
	space foundation.SpaceID, instance string,
) (v1.WorldOverview, error) {
	var caps v1.Capabilities
	var reader v1.WorldOverviewReader
	switch upstream := backend.(type) {
	case *Cluster:
		roster, err := upstream.tileRoster(ctx, instance)
		if err != nil {
			return v1.WorldOverview{}, err
		}
		caps = clusterCapabilities(roster)
		reader = productionClusterScope{Cluster: upstream, instance: caps.InstanceID}
	case *v1.Client:
		var err error
		caps, err = upstream.Capabilities(ctx)
		if err != nil {
			return v1.WorldOverview{}, err
		}
		reader = upstream.WithInstance(caps.InstanceID)
	default:
		return v1.WorldOverview{}, v1.ErrUnsupported
	}
	if instance != "" && caps.InstanceID != instance {
		return v1.WorldOverview{}, v1.ErrNotFound
	}
	if !worldRosterSpace(caps, world, space) {
		return v1.WorldOverview{}, v1.ErrForbidden
	}
	out, err := reader.WorldOverview(ctx, world)
	if err != nil {
		return v1.WorldOverview{}, err
	}
	if !out.Matches(world, caps.InstanceID) || len(out.Spaces)+len(out.MissingSpaces) != 1 ||
		len(out.Spaces) == 1 && out.Spaces[0].SpaceID != space || len(out.MissingSpaces) == 1 && out.MissingSpaces[0] != space {
		return v1.WorldOverview{}, v1.ErrUnavailable
	}
	return out, nil
}
