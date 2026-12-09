package worker

import (
	"context"

	"distributed_world_engine/internal/meshnode"
	"distributed_world_engine/management/internal/eventread"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) Events(ctx context.Context, query v1.EventQuery) (v1.EventPage, error) {
	if query.DebugObserverID != 0 || query.PlayerObserverEntity != 0 {
		return v1.EventPage{}, v1.ErrUnsupported
	}
	if !b.node.HasLifecycleEvents() {
		return v1.EventPage{}, v1.ErrUnsupported
	}
	source := eventread.Source{World: b.id.World, Space: b.id.Space, ID: string(b.id.Worker),
		Instance: b.id.Incarnation, Generation: b.id.Incarnation}
	return eventread.Read(ctx, query, source, b.node.InspectLifecycleEvents, meshnode.InspectionCommandID)
}
