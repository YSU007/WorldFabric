package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func testSupplierScope(requester, supplier *Node, top *meshTopology, id int) mesh.ReplicaLeaseScope {
	return mesh.ReplicaLeaseScope{
		World: supplier.config.World, Space: supplier.config.Space, LeaseID: fmt.Sprintf("%032x", id),
		Requester: requester.identity(), Supplier: supplier.identity(),
		TopologyVersion: top.value.Version, TopologyRevision: top.revision,
		ValidUntilUnixMS: time.Now().Add(8 * time.Second).UnixMilli(),
	}
}

func TestSupplierLeaseTableReleaseAndCapacity(t *testing.T) {
	table := newSupplierLeaseTable(2)
	now := time.Unix(100, 0)
	table.now = func() time.Time { return now }
	scope := mesh.ReplicaLeaseScope{LeaseID: "active", TopologyVersion: 2, TopologyRevision: 7,
		ValidUntilUnixMS: now.Add(8 * time.Second).UnixMilli()}
	shape := [32]byte{1}
	ready := func() bool { return true }
	ctx := context.Background()
	attempt, err := table.begin(scope, shape)
	if err != nil {
		t.Fatal(err)
	}
	if table.liveCount(nil) != 0 {
		t.Fatal("a tentative frame counted as a lease")
	}
	if err := table.publish(ctx, attempt, ready); err != nil {
		t.Fatal(err)
	}
	if table.liveCount(nil) != 1 {
		t.Fatal("successful frame did not publish a lease")
	}
	if _, err := table.begin(scope, [32]byte{2}); !errors.Is(err, errSupplierLeaseStale) {
		t.Fatalf("lease accepted a changed selector: %v", err)
	}
	refresh, err := table.begin(scope, shape)
	if err != nil {
		t.Fatal(err)
	}
	// Deferred cleanup of a completed request must not abort the next attempt.
	table.abort(attempt)
	if err := table.publish(ctx, refresh, ready); err != nil {
		t.Fatalf("old attempt affected a newer refresh: %v", err)
	}

	wrongRevision := scope
	wrongRevision.TopologyRevision--
	if err := table.release(wrongRevision); !errors.Is(err, errSupplierLeaseStale) || table.liveCount(nil) != 1 {
		t.Fatalf("an old binding revoked a new lease: %v", err)
	}

	unknown := scope
	unknown.LeaseID = "early-release"
	for range 2 {
		if err := table.release(unknown); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := table.begin(unknown, shape); !errors.Is(err, errSupplierLeaseStale) {
		t.Fatalf("early release did not fence an in-flight open: %v", err)
	}
	full := scope
	full.LeaseID = "bounded"
	if _, err := table.begin(full, shape); !errors.Is(err, errSupplierLeaseLimit) {
		t.Fatalf("full table accepted another acquisition: %v", err)
	}
	if err := table.release(scope); err != nil || table.liveCount(nil) != 0 {
		t.Fatalf("known release failed with a full table: %v", err)
	}
	now = now.Add(supplierLeaseTTL)
	table.sweep(nil)
	if _, err := table.begin(unknown, shape); !errors.Is(err, errSupplierLeaseStale) {
		t.Fatalf("expired prior request survived tombstone collection: %v", err)
	}
	full.ValidUntilUnixMS = now.Add(8 * time.Second).UnixMilli()
	if _, err := table.begin(full, shape); err != nil {
		t.Fatalf("expiry did not return capacity: %v", err)
	}
}

func TestSupplierLeaseTableRejectsLateAndCanceledPublication(t *testing.T) {
	table := newSupplierLeaseTable(2)
	now := time.Unix(100, 0)
	table.now = func() time.Time { return now }
	scope := mesh.ReplicaLeaseScope{LeaseID: "pending", TopologyVersion: 1,
		ValidUntilUnixMS: now.Add(8 * time.Second).UnixMilli()}
	ready := func() bool { return true }
	attempt, err := table.begin(scope, [32]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	if err := table.release(scope); err != nil {
		t.Fatal(err)
	}
	if err := table.publish(context.Background(), attempt, ready); !errors.Is(err, errSupplierLeaseStale) {
		t.Fatalf("released acquisition was published: %v", err)
	}
	now = now.Add(supplierLeaseTTL)
	scope.ValidUntilUnixMS = now.Add(8 * time.Second).UnixMilli()
	fresh, err := table.begin(scope, [32]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	table.abort(attempt)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := table.publish(ctx, fresh, ready); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled acquisition produced an active lease: %v", err)
	}
	table.abort(fresh)
	if table.liveCount(nil) != 0 {
		t.Fatal("a failed or stale attempt retained a lease")
	}
}

func TestSupplierLeaseWorkerAuthenticatesAndUsesFeedCursor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	requester, supplier, config := testMesh(t)
	target, err := supplier.Spawn(ctx, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 5}})
	if err != nil {
		t.Fatal(err)
	}
	scope := testSupplierScope(requester, supplier, supplier.topology.Load(), 1)
	req := mesh.LeasedReplicaRequest{ReplicaLeaseScope: scope,
		Replica: mesh.ReplicaRequest{Bounds: config.Bounds, TopologyVersion: scope.TopologyVersion}}
	var frame mesh.ReplicaFrame
	call := func(path, secret string, body, output any) error {
		return mesh.Call(ctx, supplier.http, supplier.member.Endpoint, path, secret, body, output)
	}
	if err := call(mesh.LeasedReplicaPath, config.ClientToken, req, &frame); !statusIs(err, http.StatusUnauthorized, "unauthorized") {
		t.Fatalf("client credentials registered a supplier lease: %v", err)
	}
	if err := call(mesh.LeasedReplicaPath, config.Secret, req, &frame); err != nil || !frame.Reset ||
		frame.Generation != supplier.member.Incarnation || len(frame.Changes) != 1 || frame.Changes[0].ID != target.Entity {
		t.Fatalf("initial leased frame missing: %+v, %v", frame, err)
	}
	base := frame.Sequence
	req.Replica.Generation, req.Replica.After = frame.Generation, base
	if err := call(mesh.LeasedReplicaPath, config.Secret, req, &frame); err != nil || frame.Reset ||
		frame.Base != base || frame.Sequence != base || len(frame.Changes) != 0 {
		t.Fatalf("renewal did not use the existing feed cursor: %+v, %v", frame, err)
	}
	different := req
	different.Replica.Bounds.Min.X++
	if err := call(mesh.LeasedReplicaPath, config.Secret, different, &frame); !statusIs(err, http.StatusConflict, mesh.ReplicaLeaseStaleCode) {
		t.Fatalf("changed bounds used the same lease: %v", err)
	}
	if err := call(mesh.ReleaseReplicaLeasePath, config.Secret, scope, nil); err != nil {
		t.Fatal(err)
	}
	if err := call(mesh.ReleaseReplicaLeasePath, config.Secret, scope, nil); err != nil {
		t.Fatal(err)
	}
	if err := call(mesh.LeasedReplicaPath, config.Secret, req, &frame); !statusIs(err, http.StatusConflict, mesh.ReplicaLeaseStaleCode) {
		t.Fatalf("released lease reopened from an old request: %v", err)
	}
	if supplier.supplierLeaseTable().liveCount(supplier.topology.Load()) != 0 {
		t.Fatal("released lease remained live")
	}
	if err := call("/internal/v1/replica", config.Secret, req.Replica, &frame); err != nil || frame.Base != base {
		t.Fatalf("leased protocol affected anonymous frames: %+v, %v", frame, err)
	}
}

func TestSupplierLeaseOversizedReplyDoesNotPublish(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	requester, supplier, config := testMesh(t)
	payload := make([]byte, entity.MaxComponentBytes)
	replicas := make([]ghost.Replica, 100)
	for i := range replicas {
		replicas[i] = ghost.Replica{Epoch: 1, Owner: supplier.member.Cell, View: entity.View{
			ID: foundation.EntityID(i + 1), Version: 1, Kind: "unit", Position: foundation.Vec2{X: 5},
			Components: map[string][]byte{"payload": payload},
		}}
	}
	if err := supplier.feed.Publish(replicas); err != nil {
		t.Fatal(err)
	}
	scope := testSupplierScope(requester, supplier, supplier.topology.Load(), 1)
	req := mesh.LeasedReplicaRequest{ReplicaLeaseScope: scope,
		Replica: mesh.ReplicaRequest{Bounds: config.Bounds, TopologyVersion: scope.TopologyVersion}}
	var frame mesh.ReplicaFrame
	err := mesh.Call(ctx, supplier.http, supplier.member.Endpoint, mesh.LeasedReplicaPath, config.Secret, req, &frame)
	if !mesh.ResponseLimited(err) || supplier.supplierLeaseTable().liveCount(supplier.topology.Load()) != 0 {
		t.Fatalf("oversized frame admitted a lease or changed the response-limit contract: %v", err)
	}
	// A failed oversized response did not bind the ID or commit its shape.
	req.Replica.Bounds.Max.X = 0
	if err := mesh.Call(ctx, supplier.http, supplier.member.Endpoint, mesh.LeasedReplicaPath, config.Secret, req, &frame); err != nil || len(frame.Changes) != 0 {
		t.Fatalf("failed acquire bound its unserved selector: %+v, %v", frame, err)
	}
}

type droppedSupplierReply struct{ *httptest.ResponseRecorder }

func (w droppedSupplierReply) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestSupplierLeaseDroppedReplyCanBeReleased(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	requester, supplier, config := testMesh(t)
	scope := testSupplierScope(requester, supplier, supplier.topology.Load(), 1)
	req := mesh.LeasedReplicaRequest{ReplicaLeaseScope: scope,
		Replica: mesh.ReplicaRequest{Bounds: config.Bounds, TopologyVersion: scope.TopologyVersion}}
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, mesh.LeasedReplicaPath, bytes.NewReader(body)).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer "+config.Secret)
	result := droppedSupplierReply{ResponseRecorder: httptest.NewRecorder()}
	supplier.Handler().ServeHTTP(result, request)
	table := supplier.supplierLeaseTable()
	if table.liveCount(supplier.topology.Load()) != 1 || result.Body.Len() != 0 {
		t.Fatal("expected one admitted lease and an undelivered reply")
	}
	if err := mesh.Call(ctx, supplier.http, supplier.member.Endpoint, mesh.ReleaseReplicaLeasePath, config.Secret, scope, nil); err != nil {
		t.Fatal(err)
	}
	if table.liveCount(supplier.topology.Load()) != 0 {
		t.Fatal("requester could not release an ambiguously acknowledged lease")
	}
}

type gatedReplicaLeaseKV struct {
	*authoritykv.Memory
	proofs  atomic.Int64
	reached chan struct{}
	unblock chan struct{}
}

func (kv *gatedReplicaLeaseKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	if len(keys) == 3 && strings.HasSuffix(keys[0], "/topology") &&
		strings.Contains(keys[1], "/members/") && strings.Contains(keys[2], "/members/") && kv.proofs.Add(1) == 2 {
		close(kv.reached)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-kv.unblock:
		}
	}
	return kv.Memory.GetMany(ctx, keys)
}

func TestSupplierLeaseSecondProofRejectsTopologyAndMemberChanges(t *testing.T) {
	for _, reason := range []string{"same-version freeze", "requester replacement", "supplier replacement", "release before reply"} {
		t.Run(reason, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &gatedReplicaLeaseKV{Memory: authoritykv.NewMemory(), reached: make(chan struct{}), unblock: make(chan struct{})}
			fixture := newControlledHandoff(t, ctx, kv, 1, false)
			requester, supplier := fixture.nodes[0], fixture.nodes[1]
			top, err := supplier.currentTopology(ctx)
			if err != nil {
				t.Fatal(err)
			}
			scope := testSupplierScope(requester, supplier, top, 1)
			req := mesh.LeasedReplicaRequest{ReplicaLeaseScope: scope,
				Replica: mesh.ReplicaRequest{Bounds: top.value.Bounds, TopologyVersion: top.value.Version}}
			var anonymous mesh.ReplicaFrame
			if err := mesh.Call(ctx, supplier.http, supplier.member.Endpoint, "/internal/v1/replica",
				supplier.config.Secret, req.Replica, &anonymous); err != nil {
				t.Fatal(err)
			}
			if kv.proofs.Load() != 0 || supplier.supplierLeases.Load() != nil {
				t.Fatal("anonymous replication used the leased read path")
			}
			done := make(chan error, 1)
			go func() {
				var frame mesh.ReplicaFrame
				done <- mesh.Call(ctx, supplier.http, supplier.member.Endpoint, mesh.LeasedReplicaPath, supplier.config.Secret, req, &frame)
			}()
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case err := <-done:
				t.Fatalf("lease request missed the final proof: %v", err)
			case <-kv.reached:
			}
			if table := supplier.supplierLeaseTable(); table.liveCount(top) != 0 || kv.proofs.Load() != 2 {
				t.Fatal("frame published without the second combined membership/topology proof")
			}
			switch reason {
			case "same-version freeze":
				writeTopologyAdmission(t, ctx, fixture.kv, fixture.prefix, top.value, supplier.member.Cell)
			case "release before reply":
				if err := mesh.Call(ctx, supplier.http, supplier.member.Endpoint, mesh.ReleaseReplicaLeasePath,
					supplier.config.Secret, scope, nil); err != nil {
					t.Fatal(err)
				}
			default:
				member := requester
				if reason == "supplier replacement" {
					member = supplier
				}
				if err := member.store.Detach(ctx, member.identity()); err != nil {
					t.Fatal(err)
				}
				replacement := member.member
				replacement.Incarnation += "-replacement"
				if err := member.store.Attach(ctx, replacement); err != nil {
					t.Fatal(err)
				}
			}
			close(kv.unblock)
			if err := <-done; !statusIs(err, http.StatusConflict, mesh.ReplicaLeaseStaleCode) {
				t.Fatalf("replaced scope returned old replica data: %v", err)
			}
			if supplier.supplierLeaseTable().liveCount(supplier.topology.Load()) != 0 {
				t.Fatal("stale projection proof retained a lease")
			}
		})
	}
}
