package meshnode

import (
	"bytes"
	"context"
	"encoding/base64"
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
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func newFullQueryFanoutFixture(t *testing.T, ctx context.Context, nodes int) (*Node, *authoritykv.Memory, string) {
	t.Helper()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: float64(nodes), Y: 1}}
	topology := mesh.Topology{Version: 1, Bounds: bounds, StickyOwnership: true}
	var members []mesh.Member
	for i := range nodes {
		name := fmt.Sprintf("node-%d", i)
		bounds := foundation.Bounds{Min: foundation.Vec2{X: float64(i)}, Max: foundation.Vec2{X: float64(i + 1), Y: 1}}
		member := mesh.Member{Node: foundation.NodeID(name), Cell: foundation.CellID(name), Endpoint: "http://" + name, Incarnation: name + "-boot"}
		members = append(members, member)
		topology.Assignments = append(topology.Assignments, mesh.Assignment{Node: member.Node, Cell: member.Cell, Bounds: bounds})
	}
	raw := authoritykv.NewMemory()
	namespace := authority.Namespace("fanout", "test")
	store, err := authority.OpenStickyTopology(ctx, raw, namespace, topology)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	node := &Node{
		config: mesh.Config{Bounds: bounds, Secret: "peer", ClientToken: "client", DurableStickyOwnership: true, StickyFullQueryPeerFanout: true},
		member: members[0], store: store, cache: meshreplica.NewCache(16, 0),
	}
	top, err := node.currentTopology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	node.projectedTopology.Store(top.revision)
	return node, raw, "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/topology"
}

func fullQueryHTTP(t *testing.T, ctx context.Context, node *Node, bounds foundation.Bounds) *httptest.ResponseRecorder {
	t.Helper()
	data, err := json.Marshal(mesh.QueryPageRequest{Bounds: bounds})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, mesh.QueryPagePath, bytes.NewReader(data)).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer "+node.config.ClientToken)
	reply := httptest.NewRecorder()
	mux := http.NewServeMux()
	node.observationHandlers(mux)
	mux.ServeHTTP(reply, request)
	return reply
}

func fullQuerySupply(t *testing.T, request *http.Request, changes ...mesh.ReplicaChange) (*http.Response, error) {
	t.Helper()
	frame := mesh.ReplicaFrame{Generation: request.URL.Host + "-boot", Sequence: 1, Reset: true, Changes: changes}
	reply := httptest.NewRecorder()
	mesh.WriteJSON(reply, http.StatusOK, frame)
	return reply.Result(), nil
}

type signalQueryBodyClose struct {
	io.ReadCloser
	done chan struct{}
}

func (b signalQueryBodyClose) Close() error {
	err := b.ReadCloser.Close()
	close(b.done)
	return err
}

func TestFullQuerySupplierFanoutMergesCandidateOrderAndEpoch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	node, _, _ := newFullQueryFanoutFixture(t, ctx, 5)
	var active, peak atomic.Int32
	first, second := make(chan struct{}), make(chan struct{})
	node.http = &http.Client{Transport: readyTransport(func(request *http.Request) (*http.Response, error) {
		count := active.Add(1)
		defer active.Add(-1)
		for prior := peak.Load(); count > prior; prior = peak.Load() {
			if peak.CompareAndSwap(prior, count) {
				break
			}
		}
		host := request.URL.Host
		switch host {
		case "node-1":
			close(first)
			select {
			case <-second:
			case <-request.Context().Done():
				return nil, request.Context().Err()
			}
		case "node-2":
			select {
			case <-first:
			case <-request.Context().Done():
				return nil, request.Context().Err()
			}
		default:
			return fullQuerySupply(t, request)
		}
		older := host == "node-1"
		e := foundation.Epoch(1)
		v := foundation.Version(3)
		if !older {
			e, v = 2, 1
		}
		makeView := func(id foundation.EntityID, epoch foundation.Epoch, version foundation.Version) mesh.ReplicaChange {
			view := entity.View{ID: id, Version: version, Kind: host, Position: foundation.Vec2{X: 1}}
			return mesh.ReplicaChange{ID: id, Replica: &ghost.Replica{Owner: foundation.CellID(host), Epoch: epoch, View: view}}
		}
		reply, err := fullQuerySupply(t, request, makeView(1, 1, 1), makeView(2, e, v))
		if host == "node-2" {
			reply.Body = signalQueryBodyClose{ReadCloser: reply.Body, done: second}
		}
		return reply, err
	})}
	reply := fullQueryHTTP(t, ctx, node, node.config.Bounds)
	var page mesh.ObservationPage[entity.View]
	err := json.Unmarshal(reply.Body.Bytes(), &page)
	if reply.Code != http.StatusOK || err != nil || len(page.Items) != 2 || page.Items[0].ID != 1 || page.Items[1].ID != 2 ||
		page.Items[0].Kind != "node-1" || page.Items[1].Kind != "node-2" || peak.Load() != 2 ||
		node.load.fullQuerySupplierPairs.Load() != 2 {
		t.Fatalf("fanout lost bounds, tie order, epoch or pages: status=%d peak=%d %s", reply.Code, peak.Load(), reply.Body.String())
	}
	var metrics strings.Builder
	node.WriteMetrics(&metrics)
	for _, line := range []string{"dwe_world_full_query_peer_fanout 2\n", "dwe_world_full_query_supplier_pairs_total 2\n"} {
		if !strings.Contains(metrics.String(), "\n"+line) {
			t.Fatalf("missing Worker metric %q", line)
		}
	}
	node.cache = meshreplica.NewCache(16, 0)
	node.http.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
		return fullQuerySupply(t, request)
	})
	for _, bounds := range []foundation.Bounds{node.config.Bounds, {Min: foundation.Vec2{Y: .5}, Max: node.config.Bounds.Max}} {
		if bounds == node.config.Bounds {
			if _, err := node.Query(ctx, bounds); err != nil {
				t.Fatal(err)
			}
		} else if reply := fullQueryHTTP(t, ctx, node, bounds); reply.Code != http.StatusOK {
			t.Fatalf("non-full page: %s", reply.Body.String())
		}
	}
	node.config.StickyFullQueryPeerFanout = false
	if reply := fullQueryHTTP(t, ctx, node, node.config.Bounds); reply.Code != http.StatusOK {
		t.Fatalf("default full page: %s", reply.Body.String())
	}
	if node.load.fullQuerySupplierPairs.Load() != 2 {
		t.Fatal("legacy, default or partial query used supplier fanout")
	}
}

func TestFullQuerySupplierPairCancelsAndPreservesErrorOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	firstErr, secondErr := errors.New("first supplier"), errors.New("second supplier")
	for _, test := range []struct {
		name string
		wait func(context.Context) error
	}{
		{"secondary fails first", func(context.Context) error { return secondErr }},
		{"secondary cancels", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			started := make(chan struct{})
			_, _, err := querySupplierPair(ctx, "first", "second", func(ctx context.Context, cell foundation.CellID) ([]ghost.Replica, error) {
				if cell == "second" {
					close(started)
					return nil, test.wait(ctx)
				}
				<-started
				return nil, firstErr
			})
			if !errors.Is(err, firstErr) {
				t.Fatalf("returned error in completion order: %v", err)
			}
		})
	}
	canceled, abort := context.WithCancel(ctx)
	abort()
	_, _, err := querySupplierPair(canceled, "first", "second", func(ctx context.Context, _ foundation.CellID) ([]ghost.Replica, error) {
		return nil, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("parent cancellation was not preserved: %v", err)
	}
}

func TestFullQuerySupplierFanoutRejectsSameVersionTopologyChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	node, raw, key := newFullQueryFanoutFixture(t, ctx, 3)
	original, exists, err := raw.Get(ctx, key)
	if err != nil || !exists {
		t.Fatalf("read topology fixture: %t %v", exists, err)
	}
	node.http = &http.Client{Transport: readyTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Host == "node-2" {
			applied, err := raw.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: original.Data}})
			if err != nil || !applied {
				return nil, fmt.Errorf("rewrite topology revision: %t %w", applied, err)
			}
		}
		return fullQuerySupply(t, request)
	})}
	reply := fullQueryHTTP(t, ctx, node, node.config.Bounds)
	if reply.Code != http.StatusConflict || node.load.fullQuerySupplierPairs.Load() != 1 {
		t.Fatalf("published a result through a topology change: %d %s", reply.Code, reply.Body.String())
	}
}
