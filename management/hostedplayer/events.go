// Package hostedplayer exposes a hosted MMO Profile's retained Observer events
// through the standard Management event cursor contract.
package hostedplayer

import (
	"context"

	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/management/internal/eventread"
	v1 "distributed_world_engine/management/v1"
)

const EventSource = "server-player-observers"

func Events(ctx context.Context, query v1.EventQuery, scope v1.ControlScope, generation string, journal *runtimeevents.Journal) (v1.EventPage, error) {
	if query.PlayerObserverEntity == 0 || query.DebugObserverID != 0 {
		return v1.EventPage{}, v1.ErrBadQuery
	}
	return eventread.Read(ctx, query, eventread.Source{World: scope.WorldID, Space: scope.SpaceID,
		ID: EventSource, Instance: scope.InstanceID, Generation: generation},
		func(cursor runtimeevents.Cursor, limit int, filter runtimeevents.Filter, commandID string) runtimeevents.Page {
			filter.OperationID = commandID
			return journal.Read(cursor, limit, filter)
		}, nil)
}
