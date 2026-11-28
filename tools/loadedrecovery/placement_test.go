package main

import (
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestPendingPlacementTimerRequiresCanonicalScheduleAndNoFiring(t *testing.T) {
	const id = "fixture-placement-timer"
	timer := authority.Timer{ID: id, At: time.Now().UTC().Add(time.Hour), Command: entity.Command{
		Target: 12, Kind: entity.SetComponent, Key: fixtureTimerComponent,
		Component: entity.Component{Public: true, Data: []byte(id)},
	}}
	row := authority.Record{Authority: mesh.Authority{Entity: timer.Command.Target}, Timers: []authority.Timer{timer}}
	evidence := placementEvidence{Operations: authority.OperationInspection{Receipts: []authority.InspectedReceipt{
		{ID: "schedule:" + id, Found: true, Outcome: authority.Applied}, {ID: "fire:" + id},
	}}}
	if recent, err := pendingPlacementTimer(row, evidence, id); err != nil || !recent.At.Equal(timer.At) {
		t.Fatalf("pending timer did not match the canonical schedule: %+v, %v", recent, err)
	}
	evidence.Operations.Receipts[1].Found = true
	if _, err := pendingPlacementTimer(row, evidence, id); err == nil {
		t.Fatal("accepted an already fired schedule during the held-state proof")
	}
}
