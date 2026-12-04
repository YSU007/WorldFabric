package meshnode

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

const handoffCohortWidth = 12

// BenchmarkDurableHandoffTick measures a full source Worker tick as a fixed
// cohort crosses the shared boundary. Each pair uses the same worker limit.
func BenchmarkDurableHandoffTick(b *testing.B) {
	for _, parallelism := range []int{1, 8} {
		b.Run(fmt.Sprintf("parallelism=%d", parallelism), func(b *testing.B) {
			for _, variant := range controlledHandoffVariants {
				b.Run(variant.name, func(b *testing.B) {
					benchmarkDurableHandoffTick(b, parallelism, variant)
				})
			}
		})
	}
}

func BenchmarkDurableTargetHandoffTick(b *testing.B) {
	for _, variant := range targetHandoffVariants {
		b.Run(variant.name, func(b *testing.B) {
			benchmarkDurableHandoffTick(b, 8, variant)
		})
	}
}

func BenchmarkDurableObservedHandoffActivation(b *testing.B) {
	for _, variant := range []handoffVariant{
		{name: "capture-off", batch: true, cohort: handoffCohortWidth, targetCommit: true},
		{name: "capture-on", batch: true, cohort: handoffCohortWidth, targetCommit: true, observe: true},
	} {
		b.Run(variant.name, func(b *testing.B) {
			benchmarkDurableHandoffTick(b, 8, variant)
		})
	}
}

func benchmarkDurableHandoffTick(b *testing.B, parallelism int, variant handoffVariant) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	b.StopTimer()
	kv, requests := controlledHandoffBackend(b)
	fixture := newControlledHandoffCohort(b, ctx, kv, parallelism, variant.batch, variant.cohort)
	for _, node := range fixture.nodes {
		node.config.DurableTargetCommit = variant.targetCommit
		if variant.observe {
			node.EnableLifecycleEvents()
		}
	}
	const warmTicks = 2
	for step := range warmTicks {
		if err := fixture.tick(ctx, step); err != nil {
			b.Fatalf("warm-up tick %d: %v", step, err)
		}
		fixture.verifyAndReverse(b, ctx, step)
	}
	var kvRequests, peerRequests uint64
	var jobNanos, publishNanos, prepareNanos, finalizeNanos, witnessNanos uint64
	b.ReportAllocs()
	b.ResetTimer()
	for step := warmTicks; step < b.N+warmTicks; step++ {
		kvBaseline, peerBaseline := requests.Load(), fixture.peerRequests.Load()
		load := &fixture.nodes[step%2].load
		jobs := &load.tickStages[tickStageEntityJobs].nanos
		publish := &load.tickStages[tickStagePublish].nanos
		prepare := &load.handoffBatchStages[handoffBatchPrepare].nanos
		finalize := &load.handoffBatchStages[handoffBatchTargetFinalize].nanos
		witness := &load.handoffBatchStages[handoffBatchFinalizeWitness].nanos
		jobsBaseline, publishBaseline := jobs.Load(), publish.Load()
		prepareBaseline, finalizeBaseline, witnessBaseline := prepare.Load(), finalize.Load(), witness.Load()
		b.StartTimer()
		err := fixture.tick(ctx, step)
		b.StopTimer()
		if err != nil {
			b.Fatalf("tick %d: %v", step, err)
		}
		kvRequests += requests.Load() - kvBaseline
		peerRequests += fixture.peerRequests.Load() - peerBaseline
		jobNanos += jobs.Load() - jobsBaseline
		publishNanos += publish.Load() - publishBaseline
		prepareNanos += prepare.Load() - prepareBaseline
		finalizeNanos += finalize.Load() - finalizeBaseline
		witnessNanos += witness.Load() - witnessBaseline
		fixture.verifyAndReverse(b, ctx, step)
	}
	b.ReportMetric(float64(peerRequests)/float64(b.N), "peer_http/op")
	if _, native := kv.(*authoritykv.Etcd); native {
		b.ReportMetric(float64(kvRequests)/float64(b.N), "kv_http/op")
	}
	b.ReportMetric(float64(variant.cohort), "crossings/op")
	if variant.targetCommit {
		b.ReportMetric(float64(jobNanos)/float64(b.N), "jobs_ns/op")
		b.ReportMetric(float64(publishNanos)/float64(b.N), "publish_ns/op")
		b.ReportMetric(float64(prepareNanos)/float64(b.N), "prepare_ns/op")
		b.ReportMetric(float64(finalizeNanos)/float64(b.N), "target_finalize_ns/op")
		b.ReportMetric(float64(witnessNanos)/float64(b.N), "witness_ns/op")
	}
}

type handoffVariant struct {
	name         string
	batch        bool
	cohort       int
	targetCommit bool
	observe      bool
}

var targetHandoffVariants = [...]handoffVariant{
	{name: "single", batch: true, cohort: 1, targetCommit: true},
	{name: "full", batch: true, cohort: handoffCohortWidth, targetCommit: true},
	{name: "fragmented", batch: true, cohort: handoffCohortWidth + 1, targetCommit: true},
}

var controlledHandoffVariants = [...]handoffVariant{
	{name: "scalar", cohort: handoffCohortWidth},
	{name: "batch", batch: true, cohort: handoffCohortWidth},
	{name: "singleton-scalar", cohort: 1},
	{name: "singleton-batch", batch: true, cohort: 1},
}

func TestDurableHandoffTickControlledCohort(t *testing.T) {
	for _, parallelism := range []int{1, 8} {
		t.Run(fmt.Sprintf("parallelism=%d", parallelism), func(t *testing.T) {
			for _, variant := range controlledHandoffVariants {
				t.Run(variant.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), parallelism, variant.batch, variant.cohort)
					for step := range 2 {
						if err := fixture.tick(ctx, step); err != nil {
							t.Fatal(err)
						}
						fixture.verifyAndReverse(t, ctx, step)
					}
				})
			}
		})
	}
}

func TestBatchActivationPublishesWhileMotionHoldsWriteLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoff(t, ctx, authoritykv.NewMemory(), 1, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	// Hold the target's sample-to-motion-CAS barrier through the source
	// Tick and through the first target read of its public projection.
	target.motionMu.Lock()
	defer target.motionMu.Unlock()
	done := make(chan error, 1)
	go func() { done <- fixture.tick(ctx, 0) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("the source Tick waited for the target motion lock")
	}

	region := fixture.bounds[1]
	if visible := target.localReplicas(region); len(visible) != handoffCohortWidth {
		t.Fatalf("activation returned without publishing the cohort: %d replicas", len(visible))
	}
	if stale := source.localReplicas(fixture.bounds[0]); len(stale) != 0 {
		t.Fatalf("source still publishes %d departed entities", len(stale))
	}
	before := fixture.before[0]
	_, err := source.store.Commit(ctx, source.identity(), before, authority.Update{State: before.State})
	if !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("displaced source attempted a write: got %v, expected a fence", err)
	}
	fixture.verifyAndReverse(t, ctx, 0)

	for i, name := range handoffBatchStageNames {
		metric := &source.load.handoffBatchStages[i]
		var count uint64
		for j := range metric.buckets {
			count += metric.buckets[j].Load()
		}
		want := uint64(1)
		if handoffBatchStage(i) == handoffBatchFreeze || handoffBatchStage(i) >= handoffBatchTargetFinalize {
			want = 0
		}
		if count != want {
			t.Fatalf("stage %s recorded %d attempts, expected %d", name, count, want)
		}
	}
}

type countedHandoffHTTP struct {
	transport http.RoundTripper
	requests  *atomic.Uint64
}

func (c countedHandoffHTTP) RoundTrip(r *http.Request) (*http.Response, error) {
	c.requests.Add(1)
	return c.transport.RoundTrip(r)
}

func controlledHandoffBackend(b *testing.B) (authoritykv.Store, *atomic.Uint64) {
	b.Helper()
	count := new(atomic.Uint64)
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		return authoritykv.NewMemory(), count
	}
	client := mesh.NewHTTPClient()
	b.Cleanup(client.CloseIdleConnections)
	configured := *client
	configured.Transport = countedHandoffHTTP{transport: client.Transport, requests: count}
	kv, err := authoritykv.NewEtcd([]string{endpoint}, &configured)
	if err != nil {
		b.Fatal(err)
	}
	return kv, count
}

type controlledHandoff struct {
	nodes          [2]*Node
	bounds         [2]foundation.Bounds
	kv             authoritykv.Store
	prefix         string
	ids            []foundation.EntityID
	before         []authority.Record
	peerRequests   atomic.Uint64
	routedCommands atomic.Uint64
}

func newControlledHandoff(tb testing.TB, ctx context.Context, kv authoritykv.Store, parallelism int, batch bool) *controlledHandoff {
	tb.Helper()
	return newControlledHandoffCohort(tb, ctx, kv, parallelism, batch, handoffCohortWidth)
}

func newControlledHandoffCohort(tb testing.TB, ctx context.Context, kv authoritykv.Store, parallelism int, batch bool, cohort int) *controlledHandoff {
	tb.Helper()
	return newControlledHandoffCohortWithDeadline(tb, ctx, kv, parallelism, batch, cohort, false)
}

func newControlledHandoffCohortWithDeadline(tb testing.TB, ctx context.Context, kv authoritykv.Store,
	parallelism int, batch bool, cohort int, deadline bool,
) *controlledHandoff {
	tb.Helper()
	suffix, err := randomID()
	if err != nil {
		tb.Fatal(err)
	}
	namespace := "controlled-handoff-" + suffix
	fixture := &controlledHandoff{
		kv:     kv,
		prefix: "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/",
		bounds: [2]foundation.Bounds{
			{Min: foundation.Vec2{X: -2}, Max: foundation.Vec2{Y: handoffCohortWidth}},
			{Min: foundation.Vec2{}, Max: foundation.Vec2{X: 2, Y: handoffCohortWidth}},
		},
		ids: make([]foundation.EntityID, 0, cohort),
	}
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		fixture.prune(tb, ctx, fixture.prefix, -1)
	})
	worldBounds := foundation.Bounds{Min: fixture.bounds[0].Min, Max: fixture.bounds[1].Max}
	store, err := authority.New(kv, namespace)
	if err != nil {
		tb.Fatal(err)
	}
	openIndex := store.EnsureRevisionedWorkIndex
	attach := store.Attach
	if deadline {
		openIndex = func(ctx context.Context) (*authority.WorkIndex, error) {
			return store.EnsureEventDeadlineWorkIndex(ctx, 0)
		}
		attach = func(ctx context.Context, member mesh.Member) error {
			return store.AttachWithEventDeadlineWorkIndex(ctx, member, 0)
		}
	}
	// Bootstrap the revisioned schema before attaching any writers.
	if _, err := openIndex(ctx); err != nil {
		tb.Fatal(err)
	}
	client := mesh.NewHTTPClient()
	tb.Cleanup(client.CloseIdleConnections)
	var assignments [2]mesh.Assignment
	for i, name := range []string{"west", "east"} {
		server := httptest.NewUnstartedServer(http.NotFoundHandler())
		tb.Cleanup(server.Close)
		member := mesh.Member{
			Node: foundation.NodeID(name), Cell: foundation.CellID(name), Incarnation: name + "-1",
			Endpoint: "http://" + server.Listener.Addr().String(),
		}
		assignments[i] = mesh.Assignment{Node: member.Node, Cell: member.Cell, Bounds: fixture.bounds[i]}
		if err := attach(ctx, member); err != nil {
			tb.Fatal(err)
		}
		node := &Node{
			config: mesh.Config{
				Bounds: worldBounds, TickInterval: time.Second, Secret: "controlled-handoff",
				DurableTickParallelism: parallelism, DurableHandoffBatch: batch, EventDeadlineWorkIndex: deadline,
			},
			member: member, store: store, http: client,
			known: make(map[foundation.EntityID]knownProjection), feed: meshreplica.NewFeed(member.Incarnation, 64),
		}
		handler := node.Handler()
		server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fixture.peerRequests.Add(1)
			if r.URL.Path == "/internal/v2/command" {
				fixture.routedCommands.Add(1)
			}
			handler.ServeHTTP(w, r)
		})
		server.Start()
		fixture.nodes[i] = node
	}
	layout, err := store.EnsureTopology(ctx, worldBounds, assignments[:])
	if err != nil {
		tb.Fatal(err)
	}
	topology, err := newTopology(layout)
	if err != nil {
		tb.Fatal(err)
	}
	for _, node := range fixture.nodes {
		node.topology.Store(topology)
		node.workIndex, err = openIndex(ctx)
		if err != nil {
			tb.Fatal(err)
		}
		// Prime the topology's empty projection before spawning the cohort.
		// A later query therefore observes the activation, not a lazy reload.
		published, err := node.currentTopology(ctx)
		if err != nil {
			tb.Fatal(err)
		}
		if err := node.hydrateTopology(ctx, published); err != nil {
			tb.Fatal(err)
		}
	}
	for i := range cohort {
		row, err := store.Create(ctx, fixture.nodes[0].identity(), entity.Spec{
			Kind: "mover", Position: foundation.Vec2{X: -1, Y: float64(i % handoffCohortWidth)}, Velocity: foundation.Vec2{X: 2},
			Components: map[string]entity.Component{
				"public": {Public: true, Data: []byte("position fixture")},
			},
		})
		if err != nil {
			tb.Fatal(err)
		}
		fixture.ids = append(fixture.ids, row.Authority.Entity)
		fixture.before = append(fixture.before, row)
	}
	if err := fixture.nodes[0].install(fixture.before...); err != nil {
		tb.Fatal(err)
	}
	return fixture
}

func (f *controlledHandoff) tick(ctx context.Context, step int) error {
	return f.nodes[step%2].tick(ctx)
}

func (f *controlledHandoff) verifyAndReverse(tb testing.TB, ctx context.Context, step int) {
	tb.Helper()
	source, target := f.nodes[step%2], f.nodes[(step+1)%2]
	cohort := len(f.ids)
	modeBatched := source.config.DurableHandoffBatch
	peerPerTick := uint64(2 * cohort)
	expectedBatches := uint64(0)
	durableStage := authority.Forwarding
	if modeBatched {
		durableStage = authority.Committed
		peerPerTick = 2
		groups := uint64((cohort + authority.MaxHandoffBatch - 1) / authority.MaxHandoffBatch)
		expectedBatches = groups * uint64(step/2+1)
		peerPerTick *= groups
		if source.config.DurableTargetCommit {
			peerPerTick = groups
		}
	}
	if got := f.peerRequests.Load(); got != peerPerTick*uint64(step+1) {
		tb.Fatalf("tick %d: peer requests total=%d", step, got)
	}
	if got := source.load.handoffs.Load(); got != uint64(cohort)*uint64(step/2+1) {
		tb.Fatalf("tick %d: source recorded %d handoffs", step, got)
	}
	if got := source.load.handoffBatches.Load(); got != expectedBatches ||
		source.load.handoffBatchRecoveries.Load() != 0 || source.load.handoffFailures.Load() != 0 {
		tb.Fatalf("tick %d: batches=%d recoveries=%d failures=%d", step, got,
			source.load.handoffBatchRecoveries.Load(), source.load.handoffFailures.Load())
	}
	records := make([]authority.Record, 0, cohort)
	for start := 0; start < cohort; start += authority.MaxHandoffBatch {
		end := min(start+authority.MaxHandoffBatch, cohort)
		batch, err := source.store.ReadHandoffBatch(ctx, f.ids[start:end])
		if err != nil {
			tb.Fatal(err)
		}
		records = append(records, batch...)
	}
	x := float64(1 - 2*(step%2))
	region := foundation.Bounds{Min: foundation.Vec2{X: x}, Max: foundation.Vec2{X: x, Y: handoffCohortWidth}}
	views, err := target.Query(ctx, region)
	if err != nil || len(views) != cohort {
		tb.Fatalf("tick %d: target query returned %d movers: %v", step, len(views), err)
	}
	replicas := target.localReplicas(region)
	if len(replicas) != cohort {
		tb.Fatalf("tick %d: target projects %d movers", step, len(replicas))
	}
	if stale := source.localReplicas(f.bounds[step%2]); len(stale) != 0 {
		tb.Fatalf("tick %d: source still projects %d departed entities", step, len(stale))
	}
	for i, row := range records {
		before := f.before[i]
		want := foundation.Vec2{X: x, Y: before.State.Position.Y}
		if !target.owns(row) || row.Authority.Entity != f.ids[i] || row.Authority.Epoch != before.Authority.Epoch+1 ||
			row.Fencing == before.Fencing || row.State.Position != want || row.State.Version != before.State.Version+1 ||
			row.State.ViewVersion != before.State.ViewVersion+1 || row.Migration == nil ||
			row.Migration.Stage != durableStage {
			tb.Fatalf("tick %d: unexpected canonical transfer: %+v", step, row)
		}
		view := views[i]
		if view.ID != f.ids[i] || view.Position != want || view.Version != row.State.ViewVersion ||
			replicas[i].View.ID != view.ID || replicas[i].Owner != target.member.Cell ||
			replicas[i].Epoch != row.Authority.Epoch {
			tb.Fatalf("tick %d: unexpected target projection: %+v", step, replicas[i])
		}
		reversed := row.State
		command := entity.Command{Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -2 * x}}
		if err := reversed.ApplyKinematics(command); err != nil {
			tb.Fatal(err)
		}
		f.before[i], err = target.store.Commit(ctx, target.identity(), row, authority.Update{State: reversed})
		if err != nil {
			tb.Fatal(err)
		}
	}
	// The benchmark alternates one fixed cohort. Only this isolated fixture's
	// old, terminal intent rows are removed between iterations.
	f.prune(tb, ctx, f.prefix+"migrations/", cohort)
}

func (f *controlledHandoff) prune(tb testing.TB, ctx context.Context, prefix string, count int) {
	tb.Helper()
	rows, err := f.kv.List(ctx, prefix)
	if err != nil {
		tb.Fatal(err)
	}
	if count >= 0 && len(rows) != count {
		tb.Fatalf("fixture rows under %q: got %d, wanted %d", prefix, len(rows), count)
	}
	if len(rows) == 0 {
		return
	}
	writes := make([]authoritykv.Write, 0, len(rows))
	for _, row := range rows {
		writes = append(writes, authoritykv.Write{Key: row.Key, Delete: true})
	}
	if ok, err := f.kv.Transact(ctx, nil, writes); err != nil || !ok {
		tb.Fatalf("prune benchmark namespace: %v", err)
	}
}
