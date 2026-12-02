package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestAutomaticStandbyFencesLiveWorkerAfterStoreLinkPartition(t *testing.T) {
	var link *standbyStoreLink
	c := startAuthorityClusterWithWestStore(t, func(upstream string) string {
		link = newStandbyStoreLink(t, upstream)
		return link.server.URL
	}, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
	})
	_, store := failoverStore(t, c.config, []string{c.store})
	spare := c.startStandby("spare-west")
	original := c.spawn(c.west, "partition-failover", -8)
	before := failoverRecord(t, c.ctx, store, original.Entity)
	actor := mesh.Identity{Node: original.Node, Incarnation: original.Incarnation}
	if err := store.CheckMember(c.ctx, actor); err != nil || before.Fencing == "" || link.forwarded.Load() == 0 {
		t.Fatalf("original worker did not establish its leased authority through the relay: %v", err)
	}
	initialTopology, err := store.Topology(c.ctx)
	if err != nil {
		t.Fatal(err)
	}

	pid := c.westProcess.command.Process.Pid
	link.disconnect()
	waitHealthy(t, c.ctx, "original worker during isolated store link", c.client, c.west, c.westProcess)
	retry := moveRequest("west-cut-link-retry", original.Entity, -7)
	if _, err := c.command(c.ctx, c.west, retry); !httpStatus(err, http.StatusServiceUnavailable) && !httpStatus(err, http.StatusConflict) {
		t.Fatalf("write through the partition was not rejected: %v", err)
	}
	if link.droppedTxns.Load() == 0 {
		t.Fatal("partition did not block an actual authority transaction request")
	}
	still := failoverRecord(t, c.ctx, store, original.Entity)
	if still.State.Position != before.State.Position || still.State.ViewVersion != before.State.ViewVersion {
		t.Fatalf("write changed state during the partition: %+v", still.State)
	}
	_, err = store.ReplayJournal(c.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == original.Entity && entry.ID == "command:"+retry.ID {
			return errors.New("partitioned write left a durable receipt before retry")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	var promoted authority.Record
	waitFor(t, c.ctx, "expired isolated writer is replaced by its standby", func(ctx context.Context) error {
		record, err := store.GetActive(ctx, original.Entity)
		if err != nil {
			return err
		}
		if record.Authority.Node != "spare-west" {
			return fmt.Errorf("active owner is %s", record.Authority.Node)
		}
		promoted = record
		return nil
	})
	waitHealthy(t, c.ctx, "original worker after standby publication and before link restoration", c.client, c.west, c.westProcess)
	if link.droppedRenewals.Load() == 0 {
		t.Fatal("partition did not block a live membership renewal")
	}
	requireAuthority(t, promoted.Authority, original.Entity, "spare-west", original.Epoch+1)
	if promoted.Authority.Cell != original.Cell || promoted.Authority.Endpoint != spare || promoted.Fencing == "" || promoted.Fencing == before.Fencing ||
		promoted.State.Position != before.State.Position || promoted.State.ViewVersion != before.State.ViewVersion {
		t.Fatalf("standby did not preserve state while replacing authority: authority=%+v, position=%+v, view=%d",
			promoted.Authority, promoted.State.Position, promoted.State.ViewVersion)
	}
	if err := store.CheckMember(c.ctx, actor); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("partitioned incarnation kept its original membership: %v", err)
	}
	if _, err := store.Commit(c.ctx, actor, before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("partitioned incarnation retained its old fence: %v", err)
	}
	topology, err := store.Topology(c.ctx)
	if err != nil || topology.Version != initialTopology.Version+1 || topology.EffectiveGeometryVersion() != initialTopology.EffectiveGeometryVersion() {
		t.Fatalf("standby publication changed the wrong generation: %+v, %v", topology, err)
	}

	forwarded := link.forwarded.Load()
	link.reconnect()
	awaitWorkerLeaseExit(t, c.ctx, c.westProcess, filepath.Join(c.work, "west.log"))
	if link.forwarded.Load() <= forwarded {
		t.Fatal("the original worker did not reach the restored store link before exiting")
	}
	c.westProcess = c.startWorkerAtStore("west-after-restored-store-link", "west", link.server.URL)
	member, err := store.Member(c.ctx, actor.Node)
	if err != nil || member.Incarnation == actor.Incarnation {
		t.Fatalf("restarted worker did not establish a new incarnation: %+v %v", member, err)
	}
	stale := mesh.RoutedCommandV2{
		Authority: original, Fencing: before.Fencing,
		Request: moveRequest("west-cut-link-stale", original.Entity, -5),
	}
	err = mesh.Call(c.ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, stale, nil)
	if !httpStatus(err, http.StatusConflict) {
		t.Fatalf("restarted worker accepted the expired epoch and fence: %v", err)
	}
	unchanged := failoverRecord(t, c.ctx, store, original.Entity)
	if unchanged.Revision != promoted.Revision || unchanged.Fencing != promoted.Fencing {
		t.Fatalf("stale fenced request modified the canonical row at revision %d", unchanged.Revision)
	}

	requireAuthority(t, c.awaitCommand(c.west, retry), original.Entity, "spare-west", promoted.Authority.Epoch)
	c.awaitView(c.east, authorityRegion(-7), original.Entity, -7, "", "")
	marker := moveRequest("west-cut-link-advance", original.Entity, -6)
	requireAuthority(t, c.awaitCommand(spare, marker), original.Entity, "spare-west", promoted.Authority.Epoch)
	// Re-executing the original operation now would visibly move the entity back.
	requireAuthority(t, c.awaitCommand(c.east, retry), original.Entity, "spare-west", promoted.Authority.Epoch)
	if _, err := c.command(c.ctx, c.east, moveRequest(retry.ID, original.Entity, -4)); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("retry ID accepted a different command: %v", err)
	}
	settled := failoverRecord(t, c.ctx, store, original.Entity)
	if settled.State.Position.X != -6 || settled.State.ViewVersion != before.State.ViewVersion+2 || settled.Authority != promoted.Authority || settled.Fencing != promoted.Fencing {
		t.Fatalf("retry did not settle exactly once under the promoted authority: authority=%+v, position=%+v, view=%d",
			settled.Authority, settled.State.Position, settled.State.ViewVersion)
	}
	view := c.awaitView(c.east, authorityRegion(-6), original.Entity, -6, "", "")
	if view.Version != settled.State.ViewVersion {
		t.Fatalf("observer has version %d, want %d", view.Version, settled.State.ViewVersion)
	}

	var retryReceipts, staleReceipts int
	_, err = store.ReplayJournal(c.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == original.Entity {
			switch entry.ID {
			case "command:" + retry.ID:
				retryReceipts++
			case "command:" + stale.Request.ID:
				staleReceipts++
			}
		}
		return nil
	})
	if err != nil || retryReceipts != 1 || staleReceipts != 0 {
		t.Fatalf("durable receipts after the partition: retry=%d, stale=%d, error=%v", retryReceipts, staleReceipts, err)
	}
	t.Logf("worker PID %d stayed healthy during the store link partition and exited after reconnection; dropped requests=%d, transactions=%d, lease renewals=%d",
		pid, link.dropped.Load(), link.droppedTxns.Load(), link.droppedRenewals.Load())
}

type standbyStoreLink struct {
	server          *httptest.Server
	cut             atomic.Bool
	forwarded       atomic.Uint64
	dropped         atomic.Uint64
	droppedTxns     atomic.Uint64
	droppedRenewals atomic.Uint64
}

func newStandbyStoreLink(t *testing.T, upstream string) *standbyStoreLink {
	t.Helper()
	target, err := url.Parse(upstream)
	if err != nil {
		t.Fatal(err)
	}
	reverse := httputil.NewSingleHostReverseProxy(target)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	reverse.Transport = transport
	link := &standbyStoreLink{}
	link.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if link.cut.Load() {
			link.dropped.Add(1)
			switch r.URL.Path {
			case "/v3/kv/txn":
				link.droppedTxns.Add(1)
			case "/v3/lease/keepalive":
				link.droppedRenewals.Add(1)
			}
			// Abort the loopback TCP connection without an HTTP status or a forwarded request.
			panic(http.ErrAbortHandler)
		}
		link.forwarded.Add(1)
		reverse.ServeHTTP(w, r)
	}))
	t.Cleanup(transport.CloseIdleConnections)
	t.Cleanup(link.server.Close)
	return link
}

func (link *standbyStoreLink) disconnect() {
	link.cut.Store(true)
	link.server.CloseClientConnections()
}

func (link *standbyStoreLink) reconnect() {
	link.cut.Store(false)
}
