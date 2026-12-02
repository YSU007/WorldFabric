package meshnode

import (
	"errors"
	"fmt"
	"io"
	"sync/atomic"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
)

// This marker is only returned by the target lookup before Prepare starts.
var errTimerRouteTargetMissing = errors.New("timer route hint has no active target member")

// dueTimerRouteHint identifies a likely cross-cell route. The target and
// both member incarnations must still pass the exact prepare read and CAS.
func (n *Node) dueTimerRouteHint(current authority.Record, destination foundation.Vec2) (*meshTopology, foundation.CellID) {
	top := n.topology.Load()
	if top == nil || top.revision <= 0 || top.value.StickyOwnership || len(top.frozen) != 0 || !n.owns(current) {
		return nil, ""
	}
	local, err := n.activeAssignment(top)
	if err != nil || !local.Bounds.Owns(current.State.Position) {
		return nil, ""
	}
	cell, found := top.partition.Locate(destination)
	if !found || cell == local.Cell {
		return nil, ""
	}
	return top, cell
}

type timerTopologyHintMetrics struct {
	attempted    atomic.Uint64
	avoidedReads atomic.Uint64
	fallbacks    atomic.Uint64
	confirmed    atomic.Uint64
}

func (m *timerTopologyHintMetrics) writeMetrics(out io.Writer) {
	const name = "dwe_world_timer_topology_hint_total"
	fmt.Fprintf(out, "# HELP %s V5 cross-cell timer topology hint attempts and outcomes.\n# TYPE %s counter\n", name, name)
	for _, counter := range []struct {
		kind  string
		value uint64
	}{
		{"attempted", m.attempted.Load()},
		{"avoided_reads", m.avoidedReads.Load()},
		{"fallbacks", m.fallbacks.Load()},
		{"confirmed", m.confirmed.Load()},
	} {
		fmt.Fprintf(out, "%s{kind=\"%s\"} %d\n", name, counter.kind, counter.value)
	}
}
