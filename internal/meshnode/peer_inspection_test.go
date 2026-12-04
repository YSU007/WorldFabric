package meshnode

import (
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestPeerAcknowledgmentsBoundedAndExpire(t *testing.T) {
	journal := &peerActivityJournal{}
	node := &Node{member: mesh.Member{Node: "local"}}
	node.peerActivity.Store(journal)
	for i := range maxObservedPeers + 1 {
		node.observePeerAck(mesh.Identity{Node: foundation.NodeID(strconv.Itoa(i)), Incarnation: "before"}, "handoff.ready")
	}
	latest := node.inspectRecentPeers()
	if len(latest) != maxObservedPeers || latest[0].Peer != foundation.NodeID(strconv.Itoa(maxObservedPeers)) {
		t.Fatalf("journal exceeds its ring or retained the overwritten entry: %+v", latest)
	}
	peer := mesh.Identity{Node: latest[0].Peer, Incarnation: "after"}
	node.observePeerAck(peer, "command.forward")
	foundOlder, foundNewer := false, false
	for _, row := range node.inspectRecentPeers() {
		if row.Peer == peer.Node {
			foundOlder = foundOlder || row.Instance == "before"
			foundNewer = foundNewer || (row.Instance == "after" && row.Operation == "command.forward")
		}
	}
	if !foundOlder || !foundNewer {
		t.Fatal("peer incarnations were conflated")
	}
	for i := range journal.rows {
		journal.rows[i].At = time.Now().Add(-2 * observedPeerTTL)
	}
	if got := node.inspectRecentPeers(); len(got) != 0 {
		t.Fatalf("expired observations remained visible: %+v", got)
	}
	journal.mu.Lock()
	done := make(chan struct{})
	go func() {
		node.observePeerAck(peer, "command.forward")
		close(done)
	}()
	select {
	case <-done:
		journal.mu.Unlock()
	case <-time.After(time.Second):
		journal.mu.Unlock()
		<-done
		t.Fatal("RPC observation blocked behind a reader")
	}
}
