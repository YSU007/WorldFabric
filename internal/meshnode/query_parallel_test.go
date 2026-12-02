package meshnode

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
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

type replicaQueryTestKV struct {
	*authoritykv.Memory
	memberReads atomic.Uint64
}

func (kv *replicaQueryTestKV) List(ctx context.Context, prefix string) ([]authoritykv.Value, error) {
	if strings.HasSuffix(prefix, "/members/") {
		kv.memberReads.Add(1)
	}
	return kv.Memory.List(ctx, prefix)
}

func newParallelReplicaFixture(t *testing.T, ctx context.Context) (*Node, *replicaQueryTestKV, string, map[string]mesh.Member) {
	t.Helper()
	const namespace = "replica-query-parallel"
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/"
	kv := &replicaQueryTestKV{Memory: authoritykv.NewMemory()}
	store, err := authority.New(kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 4, Y: 2}}
	assignments := make([]mesh.Assignment, 4)
	members := make(map[string]mesh.Member, len(assignments))
	for i := range assignments {
		name := fmt.Sprintf("node-%d", i)
		member := mesh.Member{Node: foundation.NodeID(name), Cell: foundation.CellID(fmt.Sprintf("cell-%d", i)),
			Incarnation: name + "-incarnation", Endpoint: "http://" + name + ".test"}
		assignments[i] = mesh.Assignment{Node: member.Node, Cell: member.Cell, Bounds: foundation.Bounds{
			Min: foundation.Vec2{X: float64(i)}, Max: foundation.Vec2{X: float64(i + 1), Y: 2},
		}}
		members[name+".test"] = member
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.EnsureTopology(ctx, bounds, assignments); err != nil {
		t.Fatal(err)
	}
	n := &Node{store: store, member: members["node-0.test"], cache: meshreplica.NewCache(16, 0),
		config: mesh.Config{World: "test-world", Space: "test-space", Bounds: bounds, CacheLimit: 16, ReplicaQueryParallelism: 2}}
	top, err := n.currentTopology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n.markProjectedTopology(top.revision)
	return n, kv, prefix, members
}

func TestReplicaQueryParallelPullsOverlapAndMergeInCellOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, kv, _, members := newParallelReplicaFixture(t, ctx)
	entered := make(chan string, 3)
	release := map[string]chan struct{}{"node-1.test": make(chan struct{}), "node-2.test": make(chan struct{}), "node-3.test": make(chan struct{})}
	var active, peak atomic.Int64
	n.http = &http.Client{Transport: readyTransport(func(r *http.Request) (*http.Response, error) {
		origin := r.URL.Host
		parallel := active.Add(1)
		defer active.Add(-1)
		for highest := peak.Load(); parallel > highest && !peak.CompareAndSwap(highest, parallel); highest = peak.Load() {
		}
		entered <- origin
		select {
		case <-release[origin]:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		id := foundation.EntityID(2) // The first Cell wins a tie on Epoch and version.
		if origin == "node-3.test" {
			id = 1
		}
		return parallelReplicaFrame(r, members[origin], id)
	})}
	done := runParallelReplicaQuery(ctx, n, mesh.ReplicaRequest{Bounds: n.config.Bounds})
	pair := []string{waitParallelQueryValue(t, ctx, entered), waitParallelQueryValue(t, ctx, entered)}
	slices.Sort(pair)
	if !slices.Equal(pair, []string{"node-1.test", "node-2.test"}) {
		t.Fatalf("unexpected first pair of overlapping pulls: %q", pair)
	}
	close(release["node-2.test"])
	if third := waitParallelQueryValue(t, ctx, entered); third != "node-3.test" {
		t.Fatalf("expected another Cell once a slot frees, got %s", third)
	}
	close(release["node-3.test"])
	close(release["node-1.test"])
	settled := waitParallelQueryValue(t, ctx, done)
	if settled.err != nil || len(settled.views) != 2 || settled.views[0].ID != 1 ||
		settled.views[1].ID != 2 || settled.views[1].Kind != "node-1.test" {
		t.Fatalf("wrong ordered query result: %+v", settled)
	}
	if peak.Load() != 2 || active.Load() != 0 || kv.memberReads.Load() != 1 {
		t.Fatalf("peak pulls=%d active=%d membership reads=%d", peak.Load(), active.Load(), kv.memberReads.Load())
	}
	var metrics strings.Builder
	n.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), "\ndwe_world_replica_query_parallelism 2\n") {
		t.Fatal("metrics did not report configured stateless query concurrency")
	}
}

func TestReplicaQueryParallelDiscardsChangedTopology(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, kv, prefix, members := newParallelReplicaFixture(t, ctx)
	top := n.topology.Load()
	n.load.aoiPairs.Store(42)
	entered := make(chan string, 3)
	release := make(chan struct{})
	n.http = &http.Client{Transport: readyTransport(func(r *http.Request) (*http.Response, error) {
		entered <- r.URL.Host
		select {
		case <-release:
			return parallelReplicaFrame(r, members[r.URL.Host], 1)
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	})}
	done := runParallelReplicaQuery(ctx, n, mesh.ReplicaRequest{Bounds: n.config.Bounds})
	waitParallelQueryValue(t, ctx, entered)
	waitParallelQueryValue(t, ctx, entered)
	writeTopologyAdmission(t, ctx, kv, prefix, top.value, members["node-2.test"].Cell)
	close(release)
	settled := waitParallelQueryValue(t, ctx, done)
	if !errors.Is(settled.err, ErrTopologyChanging) || settled.views != nil || n.load.aoiPairs.Load() != 42 ||
		n.topology.Load().revision == top.revision || n.topology.Load().value.Version != top.value.Version {
		t.Fatalf("same-version admission did not discard entire snapshot: %+v", settled)
	}
}

func TestReplicaQueryParallelReturnsFirstCellErrorAndCancelsLaterPulls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	n, _, _, members := newParallelReplicaFixture(t, ctx)
	thirdEntered, thirdStopped, releaseFirst := make(chan struct{}), make(chan struct{}), make(chan struct{})
	n.http = &http.Client{Transport: readyTransport(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Host {
		case "node-1.test":
			select {
			case <-releaseFirst:
				reply := httptest.NewRecorder()
				mesh.WriteError(reply, http.StatusBadRequest, "invalid_request", "legacy selector")
				return reply.Result(), nil
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		case "node-2.test":
			member := members[r.URL.Host]
			member.Incarnation = "expired-member" // This earlier-arriving error must not mask the first Cell.
			return parallelReplicaFrame(r, member, 1)
		default:
			close(thirdEntered)
			<-r.Context().Done()
			close(thirdStopped)
			return nil, r.Context().Err()
		}
	})}
	done := runParallelReplicaQuery(ctx, n, mesh.ReplicaRequest{Bounds: n.config.Bounds, GlobalKind: "hero"})
	waitParallelQueryValue(t, ctx, thirdEntered)
	close(releaseFirst)
	settled := waitParallelQueryValue(t, ctx, done)
	var status *mesh.HTTPError
	if settled.views != nil || !errors.As(settled.err, &status) || status.Code != mesh.CandidateUnsupported {
		t.Fatalf("incorrect first failure or partial results: %+v", settled)
	}
	select {
	case <-thirdStopped:
	default:
		t.Fatal("query returned while a cancelled peer pull was still running")
	}
}

type parallelReplicaQueryResult struct {
	views []entity.View
	err   error
}

func runParallelReplicaQuery(ctx context.Context, n *Node, selection mesh.ReplicaRequest) <-chan parallelReplicaQueryResult {
	done := make(chan parallelReplicaQueryResult, 1)
	go func() {
		views, err := n.querySelected(ctx, selection)
		done <- parallelReplicaQueryResult{views: views, err: err}
	}()
	return done
}

func waitParallelQueryValue[T any](t *testing.T, ctx context.Context, values <-chan T) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func parallelReplicaFrame(r *http.Request, member mesh.Member, id foundation.EntityID) (*http.Response, error) {
	defer r.Body.Close()
	var req mesh.ReplicaRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		return nil, err
	}
	if r.URL.Path != "/internal/v1/replica" || req.TopologyVersion != 1 || !req.ValidSelection() {
		return nil, fmt.Errorf("invalid replica pull: %s %+v", r.URL.Path, req)
	}
	views := []mesh.ReplicaChange{{ID: id, Replica: &ghost.Replica{
		Owner: member.Cell, Epoch: 1, View: entity.View{ID: id, Version: 1, Kind: r.URL.Host},
	}}}
	reply := httptest.NewRecorder()
	mesh.WriteJSON(reply, http.StatusOK, mesh.ReplicaFrame{Generation: member.Incarnation, Sequence: 1, Reset: true, Changes: views})
	return reply.Result(), nil
}
