package meshnode

import (
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestDueTimerCohortsPreserveEarliestTimerAndCoverEachCandidateOnce(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 30, Y: 10}}
	assignment := func(node foundation.NodeID, cell foundation.CellID, min, max float64) mesh.Assignment {
		return mesh.Assignment{Node: node, Cell: cell, Bounds: foundation.Bounds{
			Min: foundation.Vec2{X: min}, Max: foundation.Vec2{X: max, Y: 10},
		}}
	}
	top, err := newTopology(mesh.Topology{Version: 1, Bounds: bounds, Assignments: []mesh.Assignment{
		assignment("west", "a", 0, 10), assignment("middle", "b", 10, 20), assignment("east", "c", 20, 30),
	}})
	if err != nil {
		t.Fatal(err)
	}
	n := &Node{member: mesh.Member{Node: "west", Cell: "a", Incarnation: "live"}}
	n.topology.Store(top)

	now := time.Unix(1234, 0)
	move := func(id string, at time.Time, x float64) authority.Timer {
		return authority.Timer{ID: id, At: at, Command: entity.Command{Kind: entity.Move, Vector: foundation.Vec2{X: x}}}
	}
	var jobs []int
	var records []authority.Record
	for _, x := range []float64{11, 21, 12, 22, 13, 14, 15, 16, 17, 18, 19, 23, 24, 25} {
		jobs = append(jobs, len(records))
		records = append(records, authority.Record{
			Authority: mesh.Authority{Node: "west", Cell: "a", Incarnation: "live", Entity: foundation.EntityID(len(records) + 1)},
			Timers:    []authority.Timer{move("first", now, x)},
		})
	}
	records[11].Timers = append(records[11].Timers, move("local-earlier", now.Add(-time.Nanosecond), 4))
	records[12].Migration = &authority.Migration{Stage: authority.TargetReady}
	records[13].Timers[0].At = now.Add(time.Nanosecond)

	tasks := n.groupDueTimerHandoffs(records, jobs, now)
	want := []tickHandoffTask{
		{cell: "b", indices: []int{0, 2, 4, 5, 6, 7, 8, 9}},
		{cell: "c", indices: []int{1, 3}},
		{indices: []int{10}},
		{indices: []int{11}},
		{indices: []int{12}},
		{indices: []int{13}},
	}
	if !slices.EqualFunc(tasks, want, func(a, b tickHandoffTask) bool {
		return a.cell == b.cell && slices.Equal(a.indices, b.indices)
	}) {
		t.Fatalf("grouped %+v, want %+v", tasks, want)
	}
}
