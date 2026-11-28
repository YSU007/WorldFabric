package world

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

func ownershipSpace(t *testing.T, policy OwnershipPolicy, margin float64, leaseLimit int) *Space {
	t.Helper()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -10}, Max: foundation.Vec2{X: 10, Y: 10}}
	config := SpaceConfig{
		ID: "map", Bounds: bounds, Cells: splitIndexTestSpace(bounds, 0), OwnershipPolicy: policy,
		ChunkSize: 2, IndexSize: 2, TickInterval: time.Second, EventLimit: 8,
		GhostMargin: margin, GhostInterestLimit: leaseLimit,
	}
	w, err := New(Config{ID: "world", Spaces: []SpaceConfig{config}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space(config.ID)
	return s
}

func spawnOwnershipSubject(t *testing.T, s *Space, x float64) foundation.EntityID {
	t.Helper()
	id, err := s.Spawn(context.Background(), entity.Spec{
		Kind: "troop", Position: foundation.Vec2{X: x},
		Components: map[string]entity.Component{"private": {Data: []byte("authority-only")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func requirePlacement(t *testing.T, s *Space, id foundation.EntityID, spatial foundation.CellID, authority Authority) {
	t.Helper()
	owner, ok := s.Owner(id)
	cell, present := s.SpatialCell(id)
	if !ok || !present || owner != authority || cell != spatial {
		t.Fatalf("entity %d authority=%+v spatial=%q; want %+v spatial=%q", id, owner, cell, authority, spatial)
	}
}

func TestStickyMovementRetainsAuthorityAndUpdatesSpatialQueries(t *testing.T) {
	ctx := context.Background()
	s := ownershipSpace(t, StickyOwnership{}, 2, 0)
	id := spawnOwnershipSubject(t, s, -1)
	old := Authority{Cell: "west", Epoch: 1}
	requirePlacement(t, s, id, "west", old)
	pos := foundation.Vec2{X: 1}
	area := indexTestPoint(t, pos)
	observer, err := s.NewCellObserver("east")
	if err != nil {
		t.Fatal(err)
	}
	visible := func(entity.View) bool { return true }
	if initial, err := observer.Pull(area, visible); err != nil || len(initial.Changes) != 0 {
		t.Fatalf("observer saw an entity before it entered: %+v %v", initial, err)
	}
	if err := s.ApplyAtAuthority(ctx, old, entity.Command{Target: id, Kind: entity.Move, Vector: pos}); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, s, id, "east", old)
	for _, query := range []func() ([]entity.View, error){
		func() ([]entity.View, error) { return s.Query(area) },
		func() ([]entity.View, error) { return s.QueryCell("east", area) },
	} {
		views, err := query()
		if err != nil || len(views) != 1 || views[0].ID != id || views[0].Position != pos || len(views[0].Components) != 0 {
			t.Fatalf("position query exposed duplicate, missing, or private entity values: %+v %v", views, err)
		}
	}
	if views, err := s.Query(indexTestPoint(t, foundation.Vec2{X: -1})); err != nil || len(views) != 0 {
		t.Fatalf("spatial index retained the previous position: %+v %v", views, err)
	}
	replica, present := s.Ghost("east", id)
	if !present || replica.Owner != old.Cell || replica.Epoch != old.Epoch || replica.View.Position != pos ||
		len(replica.View.Components) != 0 {
		t.Fatalf("spatial neighbor's Ghost did not retain actual authority: %+v", replica)
	}
	if frame, err := observer.Pull(area, visible); err != nil || len(frame.Changes) != 1 {
		t.Fatalf("cross-Cell observer entry: %+v %v", frame, err)
	}

	before, _ := s.Snapshot(id)
	command := entity.Command{Target: id, Kind: entity.SetComponent, Key: "phase",
		Component: entity.Component{Data: []byte("arrived"), Public: true}}
	timer, err := s.Schedule(ctx, foundation.SimTime(time.Second), command)
	if err != nil {
		t.Fatal(err)
	}
	newAuthority, err := s.TransferAuthority(ctx, id, old, "east")
	if err != nil || newAuthority != (Authority{Cell: "east", Epoch: 2}) {
		t.Fatalf("transfer gave %+v: %v", newAuthority, err)
	}
	requirePlacement(t, s, id, "east", newAuthority)
	if after, _ := s.Snapshot(id); !reflect.DeepEqual(before, after) {
		t.Fatalf("authority-only transfer changed entity state: %+v", after)
	}
	if _, present := s.Ghost("east", id); present {
		t.Fatal("new owner retained the Ghost from the old authority")
	}
	if replica, present := s.Ghost("west", id); !present || replica.Owner != "east" || replica.Epoch != 2 {
		t.Fatalf("old owner did not receive the promoted epoch's mirror: %+v", replica)
	}
	if frame, err := observer.Pull(area, visible); err != nil || len(frame.Changes) != 0 {
		t.Fatalf("authority-only transfer changed observation membership: %+v %v", frame, err)
	}
	if err := s.ApplyAtAuthority(ctx, old, command); !errors.Is(err, ErrStaleAuthority) {
		t.Fatalf("old writer applied a command: %v", err)
	}
	if _, err := s.TransferAuthority(ctx, id, old, "west"); !errors.Is(err, ErrStaleAuthority) {
		t.Fatalf("old writer transferred authority: %v", err)
	}
	if tick, err := s.Step(ctx); err != nil || len(tick.Events) != 1 || tick.Events[0].ID != timer || tick.Events[0].Err != nil {
		t.Fatalf("pending timer was lost across transfer: %+v %v", tick, err)
	}
	if err := s.ApplyAtAuthority(ctx, newAuthority, entity.Command{Target: id, Kind: entity.Despawn}); err != nil {
		t.Fatal(err)
	}
	if _, present := s.Ghost("west", id); present {
		t.Fatal("despawn left the old owner's Ghost")
	}
	if _, present := s.SpatialCell(id); present {
		t.Fatal("despawn left a spatial placement")
	}
	if frame, err := observer.Pull(area, visible); err != nil || len(frame.Changes) != 1 {
		t.Fatalf("observer did not receive the removal: %+v %v", frame, err)
	}
}

func TestStickyRegionLeaseMayShareCellWithSpatialPlacement(t *testing.T) {
	ctx := context.Background()
	s := ownershipSpace(t, StickyOwnership{}, 0, 4)
	id := spawnOwnershipSubject(t, s, -1)
	pos := foundation.Vec2{X: 6}
	if err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Move, Vector: pos}); err != nil {
		t.Fatal(err)
	}
	area := indexTestPoint(t, pos)
	if _, ok := s.Ghost("east", id); ok {
		t.Fatal("a Ghost appeared without a matching interest")
	}
	lease, err := s.SubscribeGhostRegion(ctx, "east", area)
	if err != nil {
		t.Fatal(err)
	}
	if mirror, ok := s.Ghost("east", id); !ok || mirror.Owner != "west" || mirror.Epoch != 1 {
		t.Fatalf("physical Cell subscription did not retain the true owner's Ghost: %+v", mirror)
	}
	if views, err := s.QueryCell("east", area); err != nil || len(views) != 1 {
		t.Fatalf("spatial view and Ghost were not deduplicated: %+v %v", views, err)
	}
	lease.Close()
	if _, ok := s.Ghost("east", id); ok {
		t.Fatal("lease release retained the Ghost")
	}
	if views, err := s.QueryCell("east", area); err != nil || len(views) != 1 || views[0].ID != id {
		t.Fatalf("lease release removed the spatial view: %+v %v", views, err)
	}
}

func TestStickyTopologyRepartitionsPlacementAndRecoversRemovedOwner(t *testing.T) {
	ctx := context.Background()
	s := ownershipSpace(t, StickyOwnership{}, 2, 0)
	id := spawnOwnershipSubject(t, s, -1)
	pos := foundation.Vec2{X: 1}
	if err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Move, Vector: pos}); err != nil {
		t.Fatal(err)
	}
	west := Authority{Cell: "west", Epoch: 1}
	bounds := s.Topology().Bounds
	if _, err := s.ApplyTopology(ctx, TopologyPlan{
		ID: "shift", ExpectedVersion: 1, Cells: splitIndexTestSpace(bounds, 2),
	}); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, s, id, "west", west)
	toEast := Authority{Cell: "east", Epoch: 2}
	if next, err := s.TransferAuthority(ctx, id, west, "east"); err != nil || next != toEast {
		t.Fatalf("authority-only transfer to a remote Cell: %+v %v", next, err)
	}
	requirePlacement(t, s, id, "west", toEast)
	before, _ := s.Snapshot(id)
	join := TopologyPlan{ID: "join", ExpectedVersion: 2, Cells: []partition.Cell{{ID: "west", Bounds: bounds}}}
	if _, err := s.ApplyTopology(ctx, join); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, s, id, "west", Authority{Cell: "west", Epoch: 3})
	if state, _ := s.Snapshot(id); !reflect.DeepEqual(before, state) {
		t.Fatalf("owner removal changed entity version or position: %+v", state)
	}
	if _, err := s.ApplyTopology(ctx, join); err != nil {
		t.Fatal(err)
	}
	requirePlacement(t, s, id, "west", Authority{Cell: "west", Epoch: 3})
}

func TestStickyEpochExhaustionUsesAuthorityChangesAndLeavesTopologyAtomic(t *testing.T) {
	ctx := context.Background()
	s := ownershipSpace(t, StickyOwnership{}, 0, 0)
	id := spawnOwnershipSubject(t, s, -1)
	s.entities[id].epoch = math.MaxUint64
	old := Authority{Cell: "west", Epoch: math.MaxUint64}
	if err := s.ApplyAtAuthority(ctx, old, entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}); err != nil {
		t.Fatalf("spatial-only move consumed an epoch: %v", err)
	}
	requirePlacement(t, s, id, "east", old)
	if _, err := s.TransferAuthority(ctx, id, old, "east"); !errors.Is(err, ErrExhausted) {
		t.Fatalf("transfer bypassed a saturated authority: %v", err)
	}
	shift := TopologyPlan{ID: "same owner", ExpectedVersion: 1, Cells: splitIndexTestSpace(s.Topology().Bounds, 2)}
	if _, err := s.ApplyTopology(ctx, shift); err != nil {
		t.Fatalf("spatial-only topology consumed an epoch: %v", err)
	}
	requirePlacement(t, s, id, "west", old)
	valid := spawnOwnershipSubject(t, s, 5)
	next := TopologyPlan{ID: "must move owner", ExpectedVersion: 2, Cells: []partition.Cell{
		{ID: "replacement", Bounds: s.Topology().Bounds},
	}}
	if _, err := s.ApplyTopology(ctx, next); !errors.Is(err, ErrExhausted) {
		t.Fatalf("owner removal bypassed a saturated authority: %v", err)
	}
	requirePlacement(t, s, id, "west", old)
	requirePlacement(t, s, valid, "east", Authority{Cell: "east", Epoch: 1})
	if s.Topology().Version != 2 || s.world.cellOwners["replacement"] != "" || s.cells["replacement"] != nil {
		t.Fatal("failed topology published a partial layout")
	}
}

func TestCustomOwnershipPolicyCanRejectMovesAndTopologyWithoutMutation(t *testing.T) {
	ctx := context.Background()
	denied := errors.New("test policy rejected move")
	policy := OwnershipPolicyFunc(func(req OwnershipRequest) (foundation.CellID, error) {
		if req.Operation == OwnershipMove {
			return "", denied
		}
		if req.Operation == OwnershipTopology && req.Position.X < 0 {
			return "missing", nil
		}
		return req.SpatialCell, nil
	})
	s := ownershipSpace(t, policy, 2, 0)
	west := spawnOwnershipSubject(t, s, -1)
	east := spawnOwnershipSubject(t, s, 1)
	if err := s.Apply(ctx, entity.Command{Target: west, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}); !errors.Is(err, denied) {
		t.Fatalf("policy did not reject move: %v", err)
	}
	shift := TopologyPlan{ID: "policy rejects", ExpectedVersion: 1, Cells: splitIndexTestSpace(s.Topology().Bounds, 2)}
	if _, err := s.ApplyTopology(ctx, shift); !errors.Is(err, ErrOwnershipPolicy) || !errors.Is(err, ErrCell) {
		t.Fatalf("policy chose an invalid Cell for committed topology: %v", err)
	}
	requirePlacement(t, s, west, "west", Authority{Cell: "west", Epoch: 1})
	requirePlacement(t, s, east, "east", Authority{Cell: "east", Epoch: 1})
	if s.Topology().Version != 1 {
		t.Fatal("denied topology advanced its version")
	}
}

func TestDefaultOwnershipRequiresSpatialOwner(t *testing.T) {
	s := ownershipSpace(t, nil, 0, 0)
	id := spawnOwnershipSubject(t, s, -1)
	old := Authority{Cell: "west", Epoch: 1}
	if _, err := s.TransferAuthority(context.Background(), id, old, "east"); !errors.Is(err, ErrOwnershipPolicy) {
		t.Fatalf("default policy changed authority independently: %v", err)
	}
	requirePlacement(t, s, id, "west", old)
}

func TestConcurrentLocalAuthorityTransferComparesTheSameEpoch(t *testing.T) {
	s := ownershipSpace(t, StickyOwnership{}, 2, 0)
	id := spawnOwnershipSubject(t, s, -1)
	from := Authority{Cell: "west", Epoch: 1}
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := s.TransferAuthority(context.Background(), id, from, "east")
			results <- err
		}()
	}
	var committed, stale int
	for range 2 {
		err := <-results
		switch {
		case err == nil:
			committed++
		case errors.Is(err, ErrStaleAuthority):
			stale++
		default:
			t.Fatal(err)
		}
	}
	if committed != 1 || stale != 1 {
		t.Fatalf("two contending authority changes yielded %d commits and %d stale requests", committed, stale)
	}
	requirePlacement(t, s, id, "west", Authority{Cell: "east", Epoch: 2})
}
