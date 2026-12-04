package meshnode

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

type rebalanceProofKV struct {
	*authoritykv.Memory
	beforeTopology func(context.Context) error
	topologyWrites int
}

func (kv *rebalanceProofKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	for _, write := range writes {
		if strings.HasSuffix(write.Key, "/topology") {
			kv.topologyWrites++
			if kv.beforeTopology != nil {
				hook := kv.beforeTopology
				kv.beforeTopology = nil
				if err := hook(ctx); err != nil {
					return false, err
				}
			}
			break
		}
	}
	return kv.Memory.Transact(ctx, checks, writes)
}

func TestBalanceSampleFreshnessBoundaries(t *testing.T) {
	for _, test := range []struct {
		name   string
		config mesh.Config
		want   time.Duration
	}{
		{name: "minimum headroom", config: mesh.Config{TickInterval: 50 * time.Millisecond}, want: 10 * time.Second},
		{name: "multiple slow ticks", config: mesh.Config{TickInterval: 3 * time.Second}, want: 12 * time.Second},
		{name: "hybrid event cadence", config: mesh.Config{SimulationMode: simulation.Hybrid, TickInterval: time.Second,
			HybridEventInterval: 11 * time.Second}, want: 44 * time.Second},
		{name: "hard cap", config: mesh.Config{TickInterval: 65 * time.Second}, want: time.Minute},
		{name: "no overflow", config: mesh.Config{TickInterval: time.Duration(math.MaxInt64)}, want: time.Minute},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := balanceSampleAgeLimit(test.config.SimulationMode, test.config.CadenceFor("west")); got != test.want {
				t.Fatalf("sample age limit = %s, want %s", got, test.want)
			}
		})
	}
	now := time.Unix(1000, 0)
	for _, test := range []struct {
		name    string
		sampled time.Time
		want    bool
	}{
		{name: "missing"},
		{name: "current", sampled: now, want: true},
		{name: "old boundary", sampled: now.Add(-11 * time.Second), want: true},
		{name: "expired", sampled: now.Add(-11*time.Second - time.Nanosecond)},
		{name: "future boundary", sampled: now.Add(time.Second), want: true},
		{name: "implausibly future", sampled: now.Add(time.Second + time.Nanosecond)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := freshBalanceSample(test.sampled, now, 10*time.Second, time.Second); got != test.want {
				t.Fatalf("sample %v freshness = %t, want %t", test.sampled, got, test.want)
			}
		})
	}
}

func TestProvedLoadKeepsOriginalSampleUntilTickProgress(t *testing.T) {
	ctx := context.Background()
	node := newTickFixture(t, authoritykv.NewMemory())
	node.cache = meshreplica.NewCache(8, time.Second)
	if err := node.runTick(ctx, tickCombined); err != nil {
		t.Fatal(err)
	}
	node.load.finishCadence(true, true, 20*time.Millisecond, time.Now(), nil)
	first, err := node.provedLoad(ctx)
	if err != nil || first.SampledAt.IsZero() || first.Load.TickDuration != 20*time.Millisecond {
		t.Fatalf("initial load proof = %+v, %v", first, err)
	}
	duplicate, err := node.provedLoad(ctx)
	if err != nil || duplicate.SampledAt != first.SampledAt || duplicate.Actor != first.Actor ||
		duplicate.TopologyRevision != first.TopologyRevision {
		t.Fatalf("another read refreshed or invalidated the cached proof: %+v, %v", duplicate, err)
	}
	// Age the otherwise current incarnation and topology without sleeping.
	aged := *node.load.entities.Load()
	aged.sampledAt = aged.sampledAt.Add(-2 * time.Minute)
	node.load.entities.Store(&aged)
	stale, err := node.provedLoad(ctx)
	if err != nil || !stale.SampledAt.IsZero() || stale.Actor != first.Actor || stale.TopologyRevision != first.TopologyRevision ||
		stale.Load.Cell != first.Load.Cell || stale.Load.TickDuration != 0 {
		t.Fatalf("current Worker published expired costs: %+v, %v", stale, err)
	}
	if err := node.runTick(ctx, tickCombined); err != nil {
		t.Fatal(err)
	}
	resumed, err := node.provedLoad(ctx)
	if err != nil || resumed.SampledAt.IsZero() || resumed.TopologyRevision != first.TopologyRevision || resumed.Actor != first.Actor {
		t.Fatalf("Tick progress did not restore the load proof: %+v, %v", resumed, err)
	}
}

func TestProvedLoadUsesTheLocalCellCadence(t *testing.T) {
	ctx := context.Background()
	node := newTickFixture(t, authoritykv.NewMemory())
	node.cache = meshreplica.NewCache(8, time.Second)
	node.config.SimulationMode = simulation.Hybrid
	node.config.CellCadences = map[foundation.CellID]mesh.CellCadence{
		node.member.Cell: {TickInterval: time.Millisecond, HybridEventInterval: 7 * time.Second},
	}
	if err := node.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	node.load.finishCadence(true, false, 2*time.Millisecond, time.Now(), nil)
	node.load.finishCadence(false, true, 80*time.Millisecond, time.Now(), nil)
	node.load.eventPoll.lag.Store(int64(3 * time.Millisecond))
	aged := *node.load.entities.Load()
	aged.sampledAt = time.Now().Add(-20 * time.Second)
	node.load.entities.Store(&aged)
	proof, err := node.provedLoad(ctx)
	if err != nil || !proof.SampledAt.Equal(aged.sampledAt) || proof.Load.Cell != node.member.Cell ||
		proof.Load.TickDuration != 80*time.Millisecond || proof.Load.TickLag != 3*time.Millisecond {
		t.Fatalf("local event cadence did not retain age and pressure proof: %+v, %v", proof, err)
	}
	// The report includes only lanes scheduled in this Cell.
	node.config.HybridEventInterval = 7 * time.Second
	node.config.CellCadences[node.member.Cell] = mesh.CellCadence{TickInterval: time.Millisecond}
	stale, err := node.provedLoad(ctx)
	if err != nil || !stale.SampledAt.IsZero() {
		t.Fatalf("local short cadence did not expire the sample: %+v, %v", stale, err)
	}
	recent := aged
	recent.sampledAt = time.Now()
	node.load.entities.Store(&recent)
	proof, err = node.provedLoad(ctx)
	if err != nil || proof.SampledAt.IsZero() || proof.Load.TickDuration != 2*time.Millisecond || proof.Load.TickLag != 0 {
		t.Fatalf("inactive local event lane affected the proof: %+v, %v", proof, err)
	}
}

func TestRebalanceUsesEachRemoteReporterCellCadence(t *testing.T) {
	for _, test := range []struct {
		name             string
		westAge, eastAge time.Duration
		wantMerge        bool
	}{
		{name: "long cadence retains an older report", westAge: 30 * time.Second, eastAge: 5 * time.Second, wantMerge: true},
		{name: "short cadence expires the newer report", westAge: 30 * time.Second, eastAge: 12 * time.Second},
		{name: "long cadence still expires", westAge: 55 * time.Second, eastAge: 5 * time.Second},
		{name: "newest timestamp exceeds clock skew", westAge: 30 * time.Second, eastAge: -10 * time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			kv := &rebalanceProofKV{Memory: authoritykv.NewMemory()}
			fixture := newControlledHandoffCohort(t, ctx, kv, 1, false, 0)
			west, east := fixture.nodes[0], fixture.nodes[1]
			before, err := west.store.TopologyState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			config := west.config
			config.SimulationMode, config.TickInterval = simulation.Hybrid, 4*time.Second
			config.Assignments = before.Topology.Assignments
			config.CellCadences = map[foundation.CellID]mesh.CellCadence{
				west.member.Cell: {TickInterval: 50 * time.Millisecond, HybridEventInterval: 12 * time.Second},
				east.member.Cell: {TickInterval: 50 * time.Millisecond, HybridEventInterval: 100 * time.Millisecond},
			}
			config.BalancePolicy = &balance.Policy{MinSize: 1, MaxCells: 2, High: 2, Low: 1,
				Weights: balance.Weights{Events: 1, Migration: 1}}
			sampledAt := time.Now()
			reports := map[string]provedLoadReport{
				west.member.Endpoint: {Actor: west.identity(), TopologyRevision: before.Revision,
					SampledAt: sampledAt.Add(-test.westAge), Load: loadReport{Cell: west.member.Cell}},
				east.member.Endpoint: {Actor: east.identity(), TopologyRevision: before.Revision,
					SampledAt: sampledAt.Add(-test.eastAge), Load: loadReport{Cell: east.member.Cell}},
			}
			client := &http.Client{Transport: readyTransport(func(r *http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				report, found := reports[r.URL.Scheme+"://"+r.URL.Host]
				if !found || r.Method != http.MethodPost || r.URL.Path != provedLoadPath || !mesh.Authorized(r, config.Secret) {
					t.Errorf("unexpected peer load request: %s %s", r.Method, r.URL)
					http.NotFound(w, r)
					return w.Result(), nil
				}
				mesh.WriteJSON(w, http.StatusOK, report)
				return w.Result(), nil
			})}
			planner := &Node{config: config, store: west.store, http: client}
			writesBefore := kv.topologyWrites
			got, err := planner.Rebalance(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if test.wantMerge {
				if got.Version != before.Topology.Version+1 || len(got.Assignments) != 1 {
					t.Fatalf("two individually fresh reports did not admit the merge: %+v", got)
				}
			} else if got.Version != before.Topology.Version || kv.topologyWrites != writesBefore {
				t.Fatalf("an invalid report admitted a topology write: %+v", got)
			}
		})
	}
}

func TestRebalanceFencesLoadReporterAcrossReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &rebalanceProofKV{Memory: authoritykv.NewMemory()}
	fixture := newControlledHandoffCohort(t, ctx, kv, 1, false, 1)
	source := fixture.nodes[0]
	source.cache = meshreplica.NewCache(8, time.Second)
	source.config.Assignments = source.topology.Load().value.Assignments
	// Prefer removing the empty east Cell so the admission needs a guard
	// for a measured member outside the destination layout.
	source.config.BalancePolicy = &balance.Policy{MinSize: 1, MaxCells: 2, High: 2, Low: 1,
		Weights: balance.Weights{Events: 1, Migration: 1}}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	initial, err := source.store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}

	var currentHandler atomic.Pointer[http.Handler]
	address := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler := currentHandler.Load()
		if handler == nil {
			http.NotFound(w, r)
			return
		}
		(*handler).ServeHTTP(w, r)
	}))
	defer address.Close()
	newReporter := func(incarnation int, sample bool) *Node {
		t.Helper()
		member := fixture.nodes[1].member
		member.Endpoint, member.Incarnation = address.URL, "reporter-"+strconv.Itoa(incarnation)
		if err := source.store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
		reporter := &Node{
			member: member, config: source.config, http: source.http, workIndex: source.workIndex, store: source.store,
			known: make(map[foundation.EntityID]knownProjection), feed: meshreplica.NewFeed(member.Incarnation, 8),
			cache: meshreplica.NewCache(8, time.Second),
		}
		reporter.topology.Store(source.topology.Load())
		if sample {
			if err := reporter.runTick(ctx, tickEvents); err != nil {
				t.Fatal(err)
			}
		}
		return reporter
	}
	serve := func(handler http.Handler) { currentHandler.Store(&handler) }
	old := newReporter(1, true)
	serve(old.Handler())
	var oldSample provedLoadReport
	if err := mesh.Call(ctx, source.http, address.URL, provedLoadPath, source.config.Secret, mesh.Empty{}, &oldSample); err != nil ||
		oldSample.Actor != old.identity() || oldSample.TopologyRevision != initial.Revision || oldSample.SampledAt.IsZero() {
		t.Fatalf("previous reporter could not prove its sample before replacement: %+v err=%v", oldSample, err)
	}
	newWorker := newReporter(2, false)
	writesBefore := kv.topologyWrites

	checkUnchanged := func() {
		t.Helper()
		got, err := source.store.TopologyState(ctx)
		if err != nil || got.Revision != initial.Revision || got.Topology.Version != initial.Topology.Version {
			t.Fatalf("rejected sample changed topology: %+v err=%v", got, err)
		}
		if _, err := source.store.TopologyProgress(ctx); !errors.Is(err, authority.ErrNotFound) {
			t.Fatalf("rejected sample left a staged plan: %v", err)
		}
	}
	reject := func(name string) {
		t.Helper()
		if _, err := source.Rebalance(ctx); err == nil {
			t.Fatalf("%s load report was accepted", name)
		}
		if kv.topologyWrites != writesBefore {
			t.Fatalf("%s load report proposed a topology write", name)
		}
		checkUnchanged()
	}

	reject("retired handler")
	// The actual pressure response emitted before replacement can still be
	// in flight after the member key switches to the current incarnation.
	serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == provedLoadPath {
			mesh.WriteJSON(w, http.StatusOK, oldSample)
			return
		}
		http.NotFound(w, r)
	}))
	reject("in-flight old incarnation")
	legacy := http.NewServeMux()
	legacy.HandleFunc("POST /internal/v3/load", func(w http.ResponseWriter, r *http.Request) {
		mesh.WriteJSON(w, http.StatusOK, oldSample.Load)
	})
	serve(legacy)
	reject("legacy peer without identity proof")
	serve(newWorker.Handler())
	deferred, err := source.Rebalance(ctx)
	if err != nil || deferred.Version != initial.Topology.Version || kv.topologyWrites != writesBefore {
		t.Fatalf("current peer without a sample should defer planning: %+v err=%v", deferred, err)
	}
	checkUnchanged()
	if err := newWorker.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	var currentSample provedLoadReport
	if err := mesh.Call(ctx, source.http, address.URL, provedLoadPath, source.config.Secret, mesh.Empty{}, &currentSample); err != nil ||
		currentSample.Actor != newWorker.identity() || currentSample.TopologyRevision != initial.Revision || currentSample.SampledAt.IsZero() {
		t.Fatalf("could not read current load report: %+v, %v", currentSample, err)
	}
	for _, offset := range []time.Duration{-2 * time.Minute, 2 * time.Minute} {
		// A valid identity and topology can accompany an old or skewed wire
		// sample, for example during a rolling deployment. Check the receiver.
		stale := currentSample
		stale.SampledAt = stale.SampledAt.Add(offset)
		serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == provedLoadPath && mesh.Authorized(r, source.config.Secret) {
				mesh.WriteJSON(w, http.StatusOK, stale)
				return
			}
			http.NotFound(w, r)
		}))
		deferred, err := source.Rebalance(ctx)
		if err != nil || deferred.Version != initial.Topology.Version || kv.topologyWrites != writesBefore {
			t.Fatalf("sample offset %s did not defer planning: %+v, %v", offset, deferred, err)
		}
		checkUnchanged()
	}
	serve(newWorker.Handler())

	var nextMember mesh.Member
	kv.beforeTopology = func(ctx context.Context) error {
		nextMember = newWorker.member
		nextMember.Incarnation = "reporter-3"
		return source.store.Attach(ctx, nextMember)
	}
	if _, err := source.Rebalance(ctx); !errors.Is(err, authority.ErrConflict) {
		t.Fatalf("expected compare failure when removed member changes before CAS: %v", err)
	}
	if kv.topologyWrites != writesBefore+1 || nextMember.Node != newWorker.member.Node || kv.beforeTopology != nil {
		t.Fatal("test did not reach the actual topology CAS")
	}
	checkUnchanged()

	newWorker = newReporter(3, true)
	serve(newWorker.Handler())
	merged, err := source.Rebalance(ctx)
	if err != nil || merged.Version != initial.Topology.Version+1 || len(merged.Assignments) != 1 ||
		merged.Assignments[0].Node != source.member.Node || merged.ChangeID == "" {
		t.Fatalf("current load failed to admit the expected Merge: %+v err=%v", merged, err)
	}
}

func TestRebalanceAccountsForIndependentHybridEventPressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &rebalanceProofKV{Memory: authoritykv.NewMemory()}
	fixture := newControlledHandoffCohort(t, ctx, kv, 1, false, 1)
	worker := fixture.nodes[0]
	for _, node := range fixture.nodes {
		node.cache = meshreplica.NewCache(8, time.Second)
		node.config.Assignments = node.topology.Load().value.Assignments
		node.config.SimulationMode = simulation.Hybrid
		node.config.HybridEventInterval = 100 * time.Millisecond
		if err := node.runTick(ctx, tickEvents); err != nil {
			t.Fatal(err)
		}
	}
	worker.config.BalancePolicy = &balance.Policy{
		MinSize: 1, MaxCells: 2, High: 2, Low: 1,
		Weights: balance.Weights{TickMS: 0.1, LagMS: 0.1, Migration: 1},
	}
	worker.load.finishCadence(true, false, time.Millisecond, time.Now(), nil)
	worker.load.finishCadence(false, true, 80*time.Millisecond, time.Now(), nil)
	worker.load.movementTick.lag.Store(int64(3 * time.Millisecond))
	worker.load.eventPoll.lag.Store(int64(2 * time.Millisecond))
	legacy := worker.loadReport()
	observed, err := worker.provedLoad(ctx)
	if err != nil || observed.Load.TickDuration != 80*time.Millisecond || observed.Load.TickLag != 3*time.Millisecond ||
		observed.Load.Entities.Real != 1 || observed.Load.Entities.Pending != 0 ||
		legacy.TickDuration != time.Millisecond || legacy.TickLag != 3*time.Millisecond {
		t.Fatalf("legacy/independent Hybrid cost: old=%+v observed=%+v err=%v", legacy, observed, err)
	}
	initial := worker.topology.Load()
	writesBefore := kv.topologyWrites
	unchanged, err := worker.Rebalance(ctx)
	if err != nil || unchanged.Version != initial.value.Version || kv.topologyWrites != writesBefore {
		t.Fatalf("expensive event lane was treated as mergeable idle load: layout=%+v err=%v", unchanged, err)
	}
	worker.load.finishCadence(true, true, time.Millisecond, time.Now(), nil)
	worker.load.eventPoll.lag.Store(int64(4 * time.Millisecond))
	shared, err := worker.provedLoad(ctx)
	if err != nil || shared.Load.TickDuration != time.Millisecond || shared.Load.TickLag != 4*time.Millisecond {
		t.Fatalf("coalesced time must be counted once: observed=%+v err=%v", shared, err)
	}
	merged, err := worker.Rebalance(ctx)
	if err != nil || merged.Version != initial.value.Version+1 || len(merged.Assignments) != 1 {
		t.Fatalf("quieter lanes did not admit the planned Merge: layout=%+v err=%v", merged, err)
	}
}
