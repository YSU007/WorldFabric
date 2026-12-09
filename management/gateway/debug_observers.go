package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"strconv"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/management/internal/debugobs"
	"distributed_world_engine/management/internal/eventread"
	v1 "distributed_world_engine/management/v1"
)

// EnableDebugObservers configures scoped Mesh diagnostic cursors before serving.
// The caller must install Management authorization before exposing control.
func (b *Backend) EnableDebugObservers(lifetime context.Context, maximum float64) error {
	if b.ingress == nil || b.debugObservers != nil || !(maximum > 0 && maximum <= math.MaxFloat64/2) {
		return v1.ErrBadQuery
	}
	if err := lifetime.Err(); err != nil {
		return err
	}
	b.debugMaximum = maximum
	b.debugJournal = &runtimeevents.Journal{}
	generation := sha256.Sum256([]byte("mesh-debug-observer:" + b.instance))
	b.debugGeneration = hex.EncodeToString(generation[:16])
	b.debugObservers = debugobs.NewRegistry(lifetime, debugobs.LeaseDuration)
	return nil
}

func (b *Backend) DebugObserverControlEnabled() bool { return b.debugObservers.Active() }

func (b *Backend) DebugObservers(ctx context.Context, q v1.DebugObserverQuery) (v1.DebugObserverResult, error) {
	if err := q.Validate(); err != nil {
		return v1.DebugObserverResult{}, err
	}
	if q.World != b.world || q.Space != b.space {
		return v1.DebugObserverResult{}, v1.ErrNotFound
	}
	if !b.DebugObserverControlEnabled() {
		return v1.DebugObserverResult{}, v1.ErrUnsupported
	}
	out := v1.DebugObserverResult{InstanceID: b.instance, WorldID: b.world, SpaceID: b.space, Target: q.Target}
	inspect := func(ctx context.Context, id uint64) (*v1.DebugObserver, error) {
		return b.debugObservers.Inspect(ctx, q.Space, id, v1.DebugObserverMeshPublicEntities)
	}
	switch {
	case q.Density:
		var err error
		out.Density, err = b.debugObserverDensity(ctx, q.Region)
		return out, err
	case q.Observer != 0:
		result, err := inspect(ctx, q.Observer)
		out.Observer = result
		return out, debugobs.ManagementError(err)
	case len(q.Compare) != 0:
		result, err := debugobs.Compare(ctx, q.Compare, inspect)
		out.Comparison = result
		return out, debugobs.ManagementError(err)
	default:
		ids, err := b.debugObservers.IDs(ctx, q.Space, q.Target)
		out.IDs = debugobs.DecimalIDs(ids)
		return out, err
	}
}

func (b *Backend) observerDensityLayout(ctx context.Context) (*partition.Fixed, uint64, error) {
	topology, err := b.ingress.ObservationTopology(ctx)
	if err != nil {
		return nil, 0, debugobs.ManagementError(err)
	}
	if len(topology.Assignments) > world.MaxPopulationCells {
		return nil, 0, v1.ErrBudget
	}
	layout, err := topology.Layout()
	if err != nil {
		return nil, 0, v1.ErrUnavailable
	}
	return layout, topology.Version, nil
}

func (b *Backend) debugObserverDensity(ctx context.Context, region *foundation.Bounds) (*v1.DebugObserverDensity, error) {
	layout, revision, err := b.observerDensityLayout(ctx)
	if err != nil {
		return nil, err
	}
	locations, err := b.debugObservers.Locations(ctx, b.space)
	if err != nil {
		return nil, debugobs.ManagementError(err)
	}
	locations, selection := debugobs.RegionLocations(locations, region)
	sample, err := world.LocateObserverSamplesInLayout(ctx, revision, layout, locations)
	if err != nil {
		return nil, debugobs.ManagementError(err)
	}
	result := debugobs.DensityGrid(sample)
	result.Region = selection
	return &result, nil
}

func (b *Backend) ManageDebugObserver(ctx context.Context, target v1.ControlScope, command v1.DebugObserverCommand) (v1.DebugObserverReceipt, error) {
	if err := command.Validate(); err != nil {
		return v1.DebugObserverReceipt{}, err
	}
	if target.InstanceID != b.instance || target.WorldID != b.world || target.SpaceID != b.space {
		return v1.DebugObserverReceipt{}, v1.ErrNotFound
	}
	if !b.DebugObserverControlEnabled() {
		return v1.DebugObserverReceipt{}, v1.ErrUnsupported
	}
	ctx, finish := b.telemetry.StartWorkerSpan(ctx, "gateway.debug_observer.control")
	result, err := b.debugObservers.Manage(ctx, target, command, func(ctx context.Context, anchor world.ObserverAnchor, config world.ObserverConfiguration) (debugobs.Cursor, error) {
		// This policy operates on the scoped public Management sample. It is independent of player visibility.
		return profile.NewDebugProjection(ctx, b.ingress, b.debugID.Add(1), anchor, config, b.debugMaximum,
			func(entity.View) bool { return true }, func(ctx context.Context, event runtimeevents.Event) {
				switch event.Type {
				case runtimeevents.ObserverConfigurationChanged:
					b.debugUpdates.Add(1)
				case runtimeevents.ObserverConfigurationRejected:
					b.debugRejections.Add(1)
				}
				event.Actor = b.id
				event.TraceID, event.SpanID = telemetry.TraceIdentifiers(ctx)
				event.CorrelationID = event.TraceID
				b.debugJournal.Publish(event)
			})
	}, v1.DebugObserverMeshPublicEntities)
	finish(err)
	return result, debugobs.ManagementError(err)
}

func (b *Backend) appendDebugObserverMetrics(ctx context.Context, metrics []v1.Metric) ([]v1.Metric, error) {
	open, sampledAt, err := b.debugObservers.Count(ctx, b.space)
	if err != nil {
		return nil, err
	}
	metric := func(name, unit, kind string, value uint64) v1.Metric {
		return v1.Metric{
			Name: name, Scope: string(b.id), Unit: unit, Type: kind,
			Value: strconv.FormatUint(value, 10), Source: "gateway.debug_observer", SampledAt: sampledAt,
		}
	}
	return append(metrics, metric(v1.DebugObserversOpenMetric, "observer", "gauge", open),
		metric(v1.DebugObserverUpdatesMetric, "operation", "counter", b.debugUpdates.Load()),
		metric(v1.DebugObserverRejectionsMetric, "operation", "counter", b.debugRejections.Load())), nil
}

func (b *Backend) debugObserverEvents(ctx context.Context, q v1.EventQuery) (v1.EventPage, error) {
	if q.PlayerObserverEntity != 0 {
		return v1.EventPage{}, v1.ErrBadQuery
	}
	if b.debugJournal == nil {
		return v1.EventPage{}, v1.ErrUnsupported
	}
	source := eventread.Source{World: b.world, Space: b.space, ID: string(b.id), Instance: b.instance,
		Generation: b.debugGeneration}
	return eventread.Read(ctx, q, source, func(cursor runtimeevents.Cursor, limit int, filter runtimeevents.Filter, command string) runtimeevents.Page {
		filter.OperationID = command
		return b.debugJournal.Read(cursor, limit, filter)
	}, nil)
}
