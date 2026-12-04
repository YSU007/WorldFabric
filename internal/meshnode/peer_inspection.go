package meshnode

import (
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

const (
	maxObservedPeers = 32
	observedPeerTTL  = time.Minute
)

type PeerAcknowledgment struct {
	Peer      foundation.NodeID
	Instance  string
	Operation string
	At        time.Time
}

type peerActivityJournal struct {
	mu   sync.Mutex
	rows [maxObservedPeers]PeerAcknowledgment
	next int
}

func (n *Node) EnablePeerInspection() {
	if n.store != nil && n.peerActivity.Load() == nil {
		n.peerActivity.CompareAndSwap(nil, &peerActivityJournal{})
	}
}

func (n *Node) observePeerAck(peer mesh.Identity, operation string) {
	journal := n.peerActivity.Load()
	if journal == nil || peer.Node == "" || peer.Node == n.member.Node || peer.Incarnation == "" || !journal.mu.TryLock() {
		return
	}
	defer journal.mu.Unlock()
	sample := PeerAcknowledgment{Peer: peer.Node, Instance: peer.Incarnation, Operation: operation, At: time.Now()}
	for i, row := range journal.rows {
		if row.Peer == peer.Node && row.Instance == peer.Incarnation {
			journal.rows[i] = sample
			return
		}
	}
	journal.rows[journal.next] = sample
	journal.next = (journal.next + 1) % len(journal.rows)
}

func (n *Node) inspectRecentPeers() []PeerAcknowledgment {
	journal := n.peerActivity.Load()
	if journal == nil {
		return nil
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	var latest []PeerAcknowledgment
	now := time.Now()
	for _, row := range journal.rows {
		if row.Peer != "" && now.Sub(row.At) <= observedPeerTTL {
			latest = append(latest, row)
		}
	}
	return latest
}
