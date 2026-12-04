package meshnode

import (
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/protocol/mesh"
)

func TestProjectionActivationCapturePublishesOnlyConfirmedEpochs(t *testing.T) {
	target := mesh.Identity{Node: "east", Incarnation: "target-generation"}
	migration := authority.Migration{ID: "migration", Stage: authority.Committed, Target: target, TargetEpoch: 2}
	var capture projectionActivationCapture
	published := make(map[foundation.EntityID]knownProjection)
	for i := range maxProjectionActivationEvents + 2 {
		id := foundation.EntityID(i + 1)
		record := authority.Record{Authority: mesh.Authority{Entity: id, Cell: "east", Node: target.Node,
			Incarnation: target.Incarnation, Epoch: 2}, Revision: 10, Migration: &migration}
		next := knownProjection{revision: 10, replica: &ghost.Replica{Owner: "east", Epoch: 2,
			View: entity.View{ID: id, Version: 3}}}
		capture.observe(&record, next, next)
		capture.observe(&record, knownProjection{}, next)
		if id != 1 {
			published[id] = next
		}
	}
	capture.confirm(published)
	var journal runtimeevents.Journal
	capture.publish(&journal)
	result := journal.Read(runtimeevents.Cursor{}, runtimeevents.MaxPage, runtimeevents.Filter{})
	if len(result.Events) != maxProjectionActivationEvents-1 || result.Next.Dropped != 2 || !result.Dropped {
		t.Fatalf("unexpected activation capture bounds: %d events and %d dropped", len(result.Events), result.Next.Dropped)
	}
	for _, event := range result.Events {
		if event.Entity <= 1 || event.Epoch != migration.TargetEpoch || event.At.IsZero() ||
			event.PublicationRevision != 10 || event.TraceID != "" || event.SpanID != "" {
			t.Fatalf("published an unconfirmed projection: %+v", event)
		}
	}
}
