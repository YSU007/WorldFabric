package meshnode

import (
	"cmp"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/runtimeevents"
)

type boundaryGhostEventView struct {
	entity      foundation.EntityID
	owner       foundation.CellID
	epoch       foundation.Epoch
	viewVersion foundation.Version
}

func boundaryGhostEventViews(replicas []ghost.Replica) []boundaryGhostEventView {
	views := make([]boundaryGhostEventView, len(replicas))
	for i, replica := range replicas {
		views[i] = boundaryGhostEventView{entity: replica.View.ID, owner: replica.Owner,
			epoch: replica.Epoch, viewVersion: replica.View.Version}
	}
	return views
}

// publishBoundaryGhosts observes the actual replacement of the proven
// boundary holds, the same state read by the foreground observation path.
func (n *Node) publishBoundaryGhosts(next *boundaryGhostSnapshot) {
	previous := n.boundaryGhosts.current.Swap(next)
	journal := n.lifecycleJournal()
	if journal == nil {
		return
	}
	at := time.Now().UTC()
	publish := func(kind string, hold boundaryGhostHold, row boundaryGhostEventView) {
		journal.Publish(runtimeevents.Event{
			Type: kind, At: at, Actor: n.member.Node, Cell: n.member.Cell, Entity: row.entity,
			AuthorityCell: row.owner, Source: hold.source.Peer.Node, Epoch: row.epoch,
			ViewVersion: row.viewVersion, TopologyVersion: hold.source.Version,
			Reason: "boundary_hold",
		})
	}
	if previous != nil {
		for cell, hold := range previous.strips {
			var retained boundaryGhostHold
			if next != nil {
				retained = next.strips[cell]
			}
			for _, row := range hold.eventViews {
				_, found := findBoundaryGhost(retained.eventViews, row.entity)
				if hold.source != retained.source || !found {
					publish(runtimeevents.GhostRemoved, hold, row)
				}
			}
		}
	}
	if next != nil {
		for cell, hold := range next.strips {
			var before boundaryGhostHold
			if previous != nil {
				before = previous.strips[cell]
			}
			for _, row := range hold.eventViews {
				old, found := findBoundaryGhost(before.eventViews, row.entity)
				switch {
				case !found || before.source != hold.source:
					publish(runtimeevents.GhostCreated, hold, row)
				case old != row:
					publish(runtimeevents.GhostUpdated, hold, row)
				}
			}
		}
	}
}

// Boundary holds expose their replicas in EntityID order.
func findBoundaryGhost(views []boundaryGhostEventView, id foundation.EntityID) (boundaryGhostEventView, bool) {
	i, found := slices.BinarySearchFunc(views, id, func(row boundaryGhostEventView, id foundation.EntityID) int {
		return cmp.Compare(row.entity, id)
	})
	if !found {
		return boundaryGhostEventView{}, false
	}
	return views[i], true
}
