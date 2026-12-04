package studio

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const MaxDiagnosticSources = 4

type DiagnosticSource struct {
	Backend v1.Backend
	Role    string
}

// DiagnosticGroup adds scoped Gateway and Coordinator observations to the
// independent world source. World-state queries continue to use that source.
type DiagnosticGroup struct {
	v1.Backend
	configured []DiagnosticSource
	observed   *dependentObservations
}

type dependentObservations struct {
	mu   sync.Mutex
	rows [MaxDiagnosticSources]dependentObservation
}

type dependentObservation struct {
	world       foundation.WorldID
	space       foundation.SpaceID
	probe       time.Time
	node        v1.TopologyNode
	unreachable bool
}

func NewDiagnosticGroup(world v1.Backend, components []DiagnosticSource) (*DiagnosticGroup, error) {
	if world == nil || len(components) == 0 || len(components) > MaxDiagnosticSources {
		return nil, v1.ErrBadQuery
	}
	for _, component := range components {
		if component.Backend == nil || (component.Role != "gateway" && component.Role != "coordinator") {
			return nil, v1.ErrBadQuery
		}
	}
	return &DiagnosticGroup{Backend: world, configured: slices.Clone(components), observed: &dependentObservations{}}, nil
}

type diagnosticSource struct {
	backend  v1.Backend
	cap      v1.Capabilities
	index    int
	recovery *v1.TopologyRecovery
}

func (g *DiagnosticGroup) sources(ctx context.Context, world foundation.WorldID, spaces []v1.Space,
	occupied []foundation.NodeID,
) []diagnosticSource {
	active, _ := g.discover(ctx, world, spaces, occupied)
	return active
}

func (g *DiagnosticGroup) discover(ctx context.Context, world foundation.WorldID, spaces []v1.Space,
	occupied []foundation.NodeID,
) ([]diagnosticSource, []v1.TopologyNode) {
	probeAt := time.Now()
	backends := make([]v1.Backend, 0, len(g.configured))
	for _, source := range g.configured {
		backends = append(backends, source.Backend)
	}
	replies, err := gather(ctx, backends, func(_ int, backend v1.Backend) (v1.Capabilities, error) {
		probe, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
		defer cancel()
		return backend.Capabilities(probe)
	})
	if err != nil {
		return nil, nil
	}
	count := make(map[foundation.NodeID]int, len(replies))
	candidates := make([]diagnosticSource, 0, len(replies))
	matchesSpace := func(id foundation.SpaceID) bool {
		return slices.ContainsFunc(spaces, func(space v1.Space) bool { return space.ID == id })
	}
	for i, reply := range replies {
		cap := reply.value
		if reply.err != nil || cap.WorldID != world || cap.NodeRole != g.configured[i].Role || cap.NodeID == "" ||
			len(cap.Spaces) != 1 || slices.Contains(occupied, cap.NodeID) || !matchesSpace(cap.Spaces[0].ID) {
			continue
		}
		count[cap.NodeID]++
		candidates = append(candidates, diagnosticSource{backend: backends[i], cap: cap, index: i})
	}
	active := slices.DeleteFunc(candidates, func(source diagnosticSource) bool { return count[source.cap.NodeID] != 1 })
	var qualified [MaxDiagnosticSources]*diagnosticSource
	for i := range active {
		qualified[active[i].index] = &active[i]
	}

	observedAt := time.Now().UTC()
	g.observed.mu.Lock()
	defer g.observed.mu.Unlock()
	var unreachable []v1.TopologyNode
	for i, reply := range replies {
		previous := &g.observed.rows[i]
		if previous.probe.After(probeAt) {
			continue
		}
		if reply.err == nil {
			source := qualified[i]
			if source == nil || source.cap.InstanceID == "" {
				*previous = dependentObservation{probe: probeAt}
				continue
			}
			cap := source.cap
			if previous.world == cap.WorldID && previous.space == cap.Spaces[0].ID && previous.node.ID == cap.NodeID {
				source.recovery = previous.node.Recovery
				if previous.unreachable || previous.node.InstanceID != cap.InstanceID {
					source.recovery = &v1.TopologyRecovery{Kind: v1.RecoveryManagementReconnected, At: observedAt}
				}
			}
			*previous = dependentObservation{world: cap.WorldID, space: cap.Spaces[0].ID, probe: probeAt,
				node: v1.TopologyNode{ID: cap.NodeID, Role: cap.NodeRole, Connection: "unavailable",
					EngineVersion: cap.EngineVersion, InstanceID: cap.InstanceID, SampledAt: &observedAt, Recovery: source.recovery}}
			continue
		}
		previous.probe = probeAt
		if previous.node.ID == "" || previous.world != world || !matchesSpace(previous.space) ||
			count[previous.node.ID] != 0 || slices.Contains(occupied, previous.node.ID) {
			continue
		}
		previous.unreachable = true
		unreachable = append(unreachable, previous.node)
		count[previous.node.ID]++
	}
	return active, unreachable
}

func (g *DiagnosticGroup) worldSources(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) ([]diagnosticSource, error) {
	cap, err := g.Backend.Capabilities(ctx)
	if err != nil {
		return nil, err
	}
	if cap.WorldID != world || !slices.ContainsFunc(cap.Spaces, func(candidate v1.Space) bool { return candidate.ID == space }) {
		return nil, v1.ErrNotFound
	}
	return g.sources(ctx, world, []v1.Space{{ID: space}}, worldNodeIDs(cap)), ctx.Err()
}

func worldNodeIDs(cap v1.Capabilities) []foundation.NodeID {
	out := slices.Clone(cap.EventSources)
	out = append(out, cap.WorkerID)
	for _, space := range cap.Spaces {
		for _, cell := range space.Cells {
			if cell.Worker != "" && !slices.Contains(out, cell.Worker) {
				out = append(out, cell.Worker)
			}
		}
	}
	return out
}

func (g *DiagnosticGroup) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	cap, err := g.Backend.Capabilities(ctx)
	if err != nil {
		return v1.Capabilities{}, err
	}
	components := g.sources(ctx, cap.WorldID, cap.Spaces, worldNodeIDs(cap))
	cap.EventSources = slices.Clone(cap.EventSources)
	cap.EventTypes = slices.Clone(cap.EventTypes)
	cap.Queries = slices.Clone(cap.Queries)
	cap.Diagnostics = slices.Clone(cap.Diagnostics)
	for _, component := range components {
		if slices.Contains(component.cap.EventSources, component.cap.NodeID) {
			cap.EventSources = append(cap.EventSources, component.cap.NodeID)
			for _, kind := range component.cap.EventTypes {
				if !slices.Contains(cap.EventTypes, kind) {
					cap.EventTypes = append(cap.EventTypes, kind)
				}
			}
			if !slices.Contains(cap.Queries, "native-events") {
				cap.Queries = append(cap.Queries, "native-events")
			}
		}
		if slices.Contains(component.cap.Queries, "trace-query") && !slices.Contains(cap.Queries, "trace-query") {
			cap.Queries = append(cap.Queries, "trace-query")
		}
		for _, metric := range component.cap.Diagnostics {
			if !slices.Contains(cap.Diagnostics, metric) {
				cap.Diagnostics = append(cap.Diagnostics, metric)
			}
		}
	}
	return cap, ctx.Err()
}

func (g *DiagnosticGroup) Viewport(ctx context.Context, query v1.Query) (v1.Snapshot, error) {
	if inspector, ok := g.Backend.(v1.ViewportInspector); ok {
		return inspector.Viewport(ctx, query)
	}
	return v1.Snapshot{}, v1.ErrUnsupported
}

func (g *DiagnosticGroup) BoundaryGhosts(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	id foundation.EntityID,
) (v1.BoundaryGhosts, error) {
	reader, ok := g.Backend.(v1.BoundaryGhostInspector)
	if !ok {
		return v1.BoundaryGhosts{}, v1.ErrUnsupported
	}
	return reader.BoundaryGhosts(ctx, world, space, id)
}

func (g *DiagnosticGroup) WideViewport(ctx context.Context, query v1.Query) (v1.Snapshot, error) {
	if inspector, ok := g.Backend.(v1.WideViewportInspector); ok {
		return inspector.WideViewport(ctx, query)
	}
	return v1.Snapshot{}, v1.ErrUnsupported
}

func (g *DiagnosticGroup) Events(ctx context.Context, query v1.EventQuery) (v1.EventPage, error) {
	if base, ok := g.Backend.(v1.EventReader); ok {
		page, err := base.Events(ctx, query)
		if err == nil || !errors.Is(err, v1.ErrNotFound) && !errors.Is(err, v1.ErrUnsupported) {
			return page, err
		}
	}
	if query.Worker == "" {
		return v1.EventPage{}, v1.ErrBadQuery
	}
	sources, err := g.worldSources(ctx, query.World, query.Space)
	if err != nil {
		return v1.EventPage{}, err
	}
	for _, component := range sources {
		reader, ok := component.backend.(v1.EventReader)
		if ok && component.cap.NodeID == query.Worker && slices.Contains(component.cap.EventSources, component.cap.NodeID) {
			page, err := reader.Events(ctx, query)
			if err == nil && (page.SourceID != string(query.Worker) || page.Next.Generation != component.cap.InstanceID) {
				return v1.EventPage{}, v1.ErrUnavailable
			}
			return page, err
		}
	}
	return v1.EventPage{}, v1.ErrNotFound
}

func (g *DiagnosticGroup) Diagnostics(ctx context.Context, world foundation.WorldID, space foundation.SpaceID) ([]v1.Metric, error) {
	metrics, err := g.Backend.Diagnostics(ctx, world, space)
	if err != nil {
		return nil, err
	}
	sources, err := g.worldSources(ctx, world, space)
	if err != nil {
		return nil, err
	}
	out := slices.Clone(metrics)
	for _, source := range sources {
		probe, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		values, err := source.backend.Diagnostics(probe, world, space)
		cancel()
		if err != nil {
			continue
		}
		for _, item := range values {
			if item.Scope == string(source.cap.NodeID) && item.InstanceID == source.cap.InstanceID {
				out = append(out, item)
			}
		}
	}
	return out, ctx.Err()
}

func (g *DiagnosticGroup) Receipt(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	entity foundation.EntityID, command string,
) (v1.Receipt, error) {
	reader, ok := g.Backend.(v1.ReceiptInspector)
	if !ok {
		return v1.Receipt{}, v1.ErrUnsupported
	}
	return reader.Receipt(ctx, world, space, entity, command)
}

func (g *DiagnosticGroup) OperationReceipt(ctx context.Context, world foundation.WorldID, space foundation.SpaceID,
	entity foundation.EntityID, operation v1.ReceiptOperation, key string,
) (v1.Receipt, error) {
	reader, ok := g.Backend.(v1.OperationReceiptInspector)
	if !ok {
		return v1.Receipt{}, v1.ErrUnsupported
	}
	return reader.OperationReceipt(ctx, world, space, entity, operation, key)
}

func (g *DiagnosticGroup) Trace(ctx context.Context, query v1.TraceQuery) (v1.TraceReport, error) {
	out := v1.TraceReport{TraceID: query.TraceID, WorldID: query.World, SpaceID: query.Space,
		Sources: []v1.TraceSource{}, Spans: []v1.TraceSpan{}}
	baseErr := v1.ErrUnsupported
	if reader, ok := g.Backend.(v1.TraceReader); ok {
		report, err := reader.Trace(ctx, query)
		baseErr = err
		if err == nil {
			out = report
		} else if !errors.Is(err, v1.ErrUnsupported) && !errors.Is(err, v1.ErrNotFound) {
			return out, err
		}
	}
	if query.Worker != "" {
		return out, baseErr
	}
	components, err := g.worldSources(ctx, query.World, query.Space)
	if err != nil {
		return out, err
	}
	for _, component := range components {
		id := component.cap.NodeID
		if query.Source != "" && query.Source != id {
			continue
		}
		reader, ok := component.backend.(v1.TraceReader)
		if !ok || !slices.Contains(component.cap.Queries, "trace-query") {
			out.Sources = append(out.Sources, v1.TraceSource{SourceID: id, Role: component.cap.NodeRole,
				Status: "unsupported", CollectedAt: time.Now().UTC()})
			continue
		}
		probe, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		request := query
		request.Source = id
		report, err := reader.Trace(probe, request)
		cancel()
		if err != nil || len(report.Sources) != 1 || report.Sources[0].Role != component.cap.NodeRole ||
			report.Sources[0].SourceID != id || report.Sources[0].Generation != component.cap.InstanceID {
			out.Sources = append(out.Sources, v1.TraceSource{SourceID: id, Role: component.cap.NodeRole,
				Status: "unavailable", CollectedAt: time.Now().UTC()})
			continue
		}
		out.Sources = append(out.Sources, report.Sources...)
		out.Spans = append(out.Spans, report.Spans...)
	}
	if len(out.Sources) == 0 {
		return out, baseErr
	}
	if len(out.Spans) > v1.MaxTraceSpans || len(out.Sources) > v1.MaxTraceSources {
		return out, v1.ErrBudget
	}
	sortTraceSpans(out.Spans)
	return out, ctx.Err()
}

func (g *DiagnosticGroup) topology(ctx context.Context, instance string,
	world foundation.WorldID, space foundation.SpaceID,
) (v1.TopologyReport, error) {
	var topology v1.TopologyReport
	var err error
	if base, ok := g.Backend.(scopedTopology); ok {
		topology, err = base.topology(ctx, instance, world, space)
	} else {
		var cap v1.Capabilities
		cap, err = g.Backend.Capabilities(ctx)
		if err == nil && cap.InstanceID != instance {
			return v1.TopologyReport{}, v1.ErrNotFound
		}
		if err == nil {
			reader, ok := g.Backend.(v1.TopologyReader)
			if !ok {
				return v1.TopologyReport{}, v1.ErrUnsupported
			}
			topology, err = reader.Topology(ctx, world, space)
		}
	}
	if err != nil {
		return topology, err
	}
	occupied := make([]foundation.NodeID, 0, len(topology.Nodes))
	for _, node := range topology.Nodes {
		occupied = append(occupied, node.ID)
	}
	sources, unreachable := g.discover(ctx, world, []v1.Space{{ID: space}}, occupied)
	topology.Nodes = append(topology.Nodes, unreachable...)
	topology.Partial = topology.Partial || len(sources) != len(g.configured)
	backends := make([]v1.Backend, 0, len(sources))
	for _, source := range sources {
		backends = append(backends, source.backend)
	}
	reports, err := gather(ctx, backends, func(i int, backend v1.Backend) (v1.TopologyReport, error) {
		if !slices.Contains(sources[i].cap.Queries, v1.ClusterTopologyQuery) {
			return v1.TopologyReport{}, nil
		}
		if reader, ok := backend.(v1.TopologyReader); ok {
			probe, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			return reader.Topology(probe, world, space)
		}
		return v1.TopologyReport{}, v1.ErrUnsupported
	})
	if err != nil {
		return topology, err
	}
	for i, source := range sources {
		now := time.Now().UTC()
		row := v1.TopologyNode{ID: source.cap.NodeID, Role: source.cap.NodeRole, Connection: "connected",
			InstanceID: source.cap.InstanceID, EngineVersion: source.cap.EngineVersion, SampledAt: &now}
		probe := reports[i]
		if len(probe.value.Nodes) == 1 && probe.value.Nodes[0].ID == row.ID &&
			probe.value.Nodes[0].InstanceID == row.InstanceID && probe.value.Nodes[0].Role == row.Role {
			row = probe.value.Nodes[0]
			for _, link := range probe.value.Links {
				topology.Links = append(topology.Links, link)
			}
		} else if probe.err != nil || slices.Contains(source.cap.Queries, v1.ClusterTopologyQuery) {
			topology.Partial = true
		}
		row.Recovery = source.recovery
		topology.Nodes = append(topology.Nodes, row)
	}
	topology.CollectedAt = time.Now().UTC()
	return topology, ctx.Err()
}
