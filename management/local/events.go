package local

import (
	"context"

	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/management/internal/eventread"
	v1 "distributed_world_engine/management/v1"
)

const localEventSource = "local"

func (b *Backend) Events(ctx context.Context, query v1.EventQuery) (v1.EventPage, error) {
	space, err := b.space(query.World, query.Space)
	if err != nil {
		return v1.EventPage{}, err
	}
	if query.DebugObserverID != 0 && query.PlayerObserverEntity != 0 {
		return v1.EventPage{}, v1.ErrBadQuery
	}
	if query.PlayerObserverEntity != 0 && !b.playerObserverEventsEnabled(query.Space) {
		return v1.EventPage{}, v1.ErrUnsupported
	}
	generation := space.LifecycleGeneration()
	if generation == "" || query.DebugObserverID != 0 && !space.DebugObserversEnabled() {
		return v1.EventPage{}, v1.ErrUnsupported
	}
	source := eventread.Source{World: query.World, Space: query.Space, ID: localEventSource,
		Instance: b.instance, Generation: generation}
	return eventread.Read(ctx, query, source, func(after runtimeevents.Cursor, limit int, filter runtimeevents.Filter, commandID string) runtimeevents.Page {
		if commandID != "" {
			filter.OperationID = commandID
		}
		return space.ReadLifecycleEvents(after, limit, filter)
	}, func(operationID string) string { return operationID })
}
