package studio

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

// observationRoster keeps the last proven endpoint-to-Worker mapping available
// while one endpoint is down. Each new reply must still match that identity.
func (c *Cluster) observationRoster(ctx context.Context, instance string) ([]v1.Capabilities, error) {
	c.mu.Lock()
	cached := c.cached
	c.mu.Unlock()
	if c.requiredStorage == 0 && len(cached) != 0 && (instance == "" || clusterID(cached) == instance) {
		return cached, nil
	}
	current, err := c.roster(ctx)
	if err != nil {
		return nil, err
	}
	if instance != "" && clusterID(current) != instance {
		return nil, v1.ErrNotFound
	}
	return current, nil
}

func (c *Cluster) Topology(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) (v1.TopologyReport, error) {
	return c.topology(ctx, "", world, space)
}

func (c *Cluster) topology(ctx context.Context, instance string, world foundation.WorldID, space foundation.SpaceID) (v1.TopologyReport, error) {
	roster, err := c.observationRoster(ctx, instance)
	if err != nil {
		return v1.TopologyReport{}, err
	}
	if world != roster[0].WorldID || space != roster[0].Spaces[0].ID {
		return v1.TopologyReport{}, v1.ErrNotFound
	}
	reports, err := gather(ctx, c.sources, func(i int, _ v1.Backend) (v1.TopologyReport, error) {
		source, ok := c.source(i, roster).(v1.TopologyReader)
		if !ok || !slices.Contains(roster[i].Queries, v1.ClusterTopologyQuery) {
			return v1.TopologyReport{}, v1.ErrUnsupported
		}
		// Leave time for the healthy sources' results to be published when
		// an endpoint fails to respond.
		probe, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer cancel()
		return source.Topology(probe, world, space)
	})
	if err != nil {
		return v1.TopologyReport{}, err
	}
	out := v1.TopologyReport{WorldID: world, SpaceID: space, CollectedAt: time.Now().UTC(),
		AssignmentSource: "unavailable", Cells: []v1.Cell{}, Nodes: []v1.TopologyNode{}}
	seen := make(map[foundation.NodeID]struct{}, len(roster))
	generations := make(map[foundation.NodeID]string, len(roster))
	for _, cap := range roster {
		generations[cap.WorkerID] = cap.InstanceID
	}
	conflict := false
	for i, result := range reports {
		cap := roster[i]
		row := result.value
		seen[cap.WorkerID] = struct{}{}
		if result.err != nil || row.WorldID != world || row.SpaceID != space ||
			len(row.Nodes) != 1 || row.Nodes[0].ID != cap.WorkerID || row.Nodes[0].InstanceID != cap.InstanceID {
			state := "unavailable"
			switch {
			case errors.Is(result.err, v1.ErrUnsupported):
				state = "unsupported"
			case result.err == nil:
				state = "identity_changed"
			}
			out.Partial = true
			out.Nodes = append(out.Nodes, v1.TopologyNode{ID: cap.WorkerID, Role: "worker", Connection: state})
			continue
		}
		out.Nodes = append(out.Nodes, row.Nodes[0])
		for _, link := range row.ObservedRPC {
			if link.From == cap.WorkerID && link.SourceInstanceID == cap.InstanceID && generations[link.To] == link.TargetInstanceID {
				out.ObservedRPC = append(out.ObservedRPC, link)
			}
		}
		out.Partial = out.Partial || row.Partial
		if out.TopologyVersion != 0 && row.TopologyVersion != 0 && out.TopologyVersion != row.TopologyVersion {
			out.Partial = true
		}
		switch {
		case row.TopologyVersion > out.TopologyVersion:
			out.TopologyVersion, out.AssignmentSource = row.TopologyVersion, row.AssignmentSource
			out.AssignmentSampledAt, out.Cells = row.AssignmentSampledAt, row.Cells
			conflict = false
		case row.TopologyVersion != 0 && row.TopologyVersion == out.TopologyVersion:
			conflict = conflict || row.AssignmentSource != out.AssignmentSource || !slices.Equal(row.Cells, out.Cells)
		}
	}
	if conflict {
		out.TopologyVersion, out.AssignmentSource = 0, "conflicting"
		out.AssignmentSampledAt, out.Cells = nil, []v1.Cell{}
		out.Partial = true
	}
	for _, cell := range out.Cells {
		if _, ok := seen[cell.Worker]; !ok {
			out.Nodes = append(out.Nodes, v1.TopologyNode{ID: cell.Worker, Role: "worker", Connection: "unobserved"})
			seen[cell.Worker] = struct{}{}
			out.Partial = true
		}
	}
	if out.TopologyVersion == 0 {
		out.Partial = true
	}
	return out, nil
}

type scopedTopology interface {
	topology(context.Context, string, foundation.WorldID, foundation.SpaceID) (v1.TopologyReport, error)
}

func (s *Server) getTopology(w http.ResponseWriter, r *http.Request) {
	if _, backend := s.active(); backend != nil {
		if cluster, ok := backend.(scopedTopology); ok {
			world, space, err := v1.ParseScope(r.URL.Query())
			instance := r.URL.Query().Get("instance")
			if err != nil || instance == "" || len(instance) > 128 {
				v1.WriteError(w, v1.ErrBadQuery)
				return
			}
			out, err := cluster.topology(r.Context(), instance, world, space)
			write(w, out, err)
			return
		}
	}
	v1.TopologyHandler(s.selected)(w, r)
}
