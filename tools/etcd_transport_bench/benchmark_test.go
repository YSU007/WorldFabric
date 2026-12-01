package etcdtransport

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

const tickStep = 50 * time.Millisecond

var tickCutoff = time.Unix(1_800_000_000, 0).UTC()

type workload struct {
	name       string
	total, hot int
}

var workloads = [...]workload{
	{"owner512-hot37", 512, 37},
	{"owner1250-hot64", 1250, 64},
	{"owner512-hot94", 512, authority.MaxMotionBatch},
}

func BenchmarkEtcdTickTransport(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("set DWE_BENCH_ETCD to a fresh loopback etcd client endpoint")
	}
	if !localEndpoint(endpoint) {
		b.Fatal("DWE_BENCH_ETCD must select exactly one HTTP loopback IP and port")
	}
	wantRole := os.Getenv("DWE_BENCH_ROLE")
	if wantRole != "leader" && wantRole != "follower" {
		b.Fatal("DWE_BENCH_ROLE must select the role of the same endpoint for both arms")
	}
	for _, plan := range workloads {
		b.Run(plan.name, func(b *testing.B) {
			for _, mode := range []string{"json", "grpc"} {
				b.Run(mode, func(b *testing.B) {
					runTickTransport(b, endpoint, wantRole, plan, mode)
				})
			}
		})
	}
}

func localEndpoint(value string) bool {
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	ip := net.ParseIP(u.Hostname())
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	return ip != nil && ip.IsLoopback() && err == nil && port != 0
}

type phaseMeter struct {
	total time.Duration
	count wireCount
}

func (m *phaseMeter) add(start time.Time, count wireCount) {
	m.total += time.Since(start)
	m.count.ranges += count.ranges
	m.count.txns += count.txns
	m.count.requestBytes += count.requestBytes
	m.count.responseBytes += count.responseBytes
}

func (m phaseMeter) report(b *testing.B, name string) {
	ops := float64(b.N)
	b.ReportMetric(float64(m.total.Nanoseconds())/ops, name+"_ns/op")
	b.ReportMetric(float64(m.count.ranges)/ops, name+"_range_rpc/op")
	b.ReportMetric(float64(m.count.txns)/ops, name+"_txn_rpc/op")
	b.ReportMetric(float64(m.count.requestBytes)/ops, name+"_request_payload_B/op")
	b.ReportMetric(float64(m.count.responseBytes)/ops, name+"_response_payload_B/op")
}

func runTickTransport(b *testing.B, endpoint, wantRole string, plan workload, mode string) {
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	httpTransport := http.DefaultTransport.(*http.Transport).Clone()
	defer httpTransport.CloseIdleConnections()
	var httpWire, grpcWire wireMeter
	gateway, err := authoritykv.NewEtcd([]string{endpoint}, &http.Client{Transport: countedHTTP{httpTransport, &httpWire}})
	if err != nil {
		b.Fatal(err)
	}
	grpcClient, err := clientv3.New(clientv3.Config{
		Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second, MaxUnaryRetries: 1,
		DialOptions: []grpc.DialOption{grpc.WithDisableRetry(), grpc.WithStatsHandler(countedGRPC{&grpcWire})},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer grpcClient.Close()
	var kv authoritykv.Store = gateway
	wire := &httpWire
	if mode == "grpc" {
		kv = &nativeKV{gateway, grpcClient}
		wire = &grpcWire
	}
	var entropy [10]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		b.Fatal(err)
	}
	namespace := "transport-bench-" + hex.EncodeToString(entropy[:])
	prefix := "authority/" + encodedPart(namespace) + "/"
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := grpcClient.Delete(cleanup, prefix, clientv3.WithPrefix()); err != nil {
			b.Errorf("clear benchmark namespace: %v", err)
		}
	}()
	member := mesh.Member{Node: "owner-0", Cell: "owner-0", Incarnation: "fixture", Endpoint: endpoint}
	actor := mesh.Identity{Node: member.Node, Incarnation: member.Incarnation}
	store, err := authority.New(kv, namespace)
	if err != nil {
		b.Fatal(err)
	}
	seedFixture(b, ctx, store, gateway, prefix, member, plan)
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		b.Fatal(err)
	}
	warm, _, _, err := index.ListForFusedTick(ctx, actor, true)
	if err != nil || len(warm.Records) != plan.total {
		b.Fatalf("warm sample rows=%d err=%v", len(warm.Records), err)
	}
	server := endpointStatus(b, ctx, grpcClient, endpoint, wantRole)
	b.Logf("endpoint_role=%s member=%016x leader=%016x term=%d cluster_protocol=%s",
		wantRole, server.member, server.leader, server.term, server.version)
	gatewayAfterSetup := httpWire.snapshot()
	var readMeter, casMeter phaseMeter
	probe := struct {
		writer *authority.MotionWriter
		rows   []authority.Record
	}{}
	var lastRevision int64
	fit := plan.hot+3 <= authoritykv.MaxReadBatch
	readRanges := int64(1)
	if fit {
		readRanges = 0
	}
	b.ReportAllocs()
	b.ResetTimer()
	for round := range b.N {
		b.StartTimer()
		before := wire.snapshot()
		start := time.Now()
		snapshot, proof, sampleStats, err := index.ListForFusedTick(ctx, actor, true)
		read := wire.snapshot().since(before)
		readMeter.add(start, read)
		if err != nil || proof == nil || len(snapshot.Records) != plan.total || len(snapshot.Indexed) != plan.total {
			b.Fatalf("measured read lacks complete sample and proof: %v", err)
		}
		topology, writer, err := proof.Topology(ctx, true)
		if err != nil || writer == nil {
			b.Fatalf("measured read lacks motion writer: %v", err)
		}
		rows := snapshot.Records[:plan.hot]
		before = wire.snapshot()
		start = time.Now()
		updated, readback, err := writer.CommitWithReadback(ctx, rows, tickCutoff, tickStep)
		cas := wire.snapshot().since(before)
		casMeter.add(start, cas)
		b.StopTimer()
		if err != nil || readback || len(updated) != plan.hot {
			b.Fatalf("round=%d updated=%d readback=%t err=%v", round, len(updated), readback, err)
		}
		if snapshot.Revision < lastRevision ||
			topology.Revision <= 0 || topology.Revision > snapshot.Revision || writer.TopologyRevision() != topology.Revision ||
			sampleStats.FusionAttempted != fit || sampleStats.FusionUsed != fit || sampleStats.FusionMiss || sampleStats.FusionLimited {
			b.Fatalf("round=%d sample revision=%d topology revision=%d stats=%+v", round, snapshot.Revision, topology.Revision, sampleStats)
		}
		if read.ranges != readRanges || read.txns != 1 || cas.ranges != 0 || cas.txns != 1 ||
			read.requestBytes <= 0 || read.responseBytes <= 0 || cas.requestBytes <= 0 || cas.responseBytes <= 0 {
			b.Fatalf("round=%d wrong request plan: read=%+v CAS=%+v", round, read, cas)
		}
		lastRevision = updated[0].Revision
		if lastRevision <= snapshot.Revision {
			b.Fatalf("motion acknowledgement revision %d did not follow snapshot %d", lastRevision, snapshot.Revision)
		}
		for i, row := range updated {
			id := foundation.EntityID(i + 1)
			if snapshot.Indexed[i] != id || row.Revision != lastRevision ||
				row.Authority != rows[i].Authority || row.Fencing != rows[i].Fencing {
				b.Fatalf("round=%d entity=%d inconsistent acknowledged record", round, id)
			}
			checkState(b, row, id, round+1, true)
		}
		probe.writer, probe.rows = writer, rows[:2]
	}
	if mode == "grpc" && httpWire.snapshot() != gatewayAfterSetup {
		b.Fatal("native arm used the gateway during a timed cycle")
	}
	if endpointStatus(b, ctx, grpcClient, endpoint, wantRole) != server {
		b.Fatal("etcd endpoint identity, leadership or term changed during measurement")
	}
	readMeter.report(b, "sample")
	casMeter.report(b, "cas")
	b.ReportMetric(float64(plan.total), "markers/op")
	b.ReportMetric(float64(plan.hot), "moving_rows/op")
	b.ReportMetric(float64(plan.hot+2), "cas_plan_compares/op")
	stored, err := store.List(ctx)
	if err != nil || len(stored) != plan.total {
		b.Fatalf("final canonical rows=%d err=%v", len(stored), err)
	}
	for i, row := range stored {
		moving := i < plan.hot
		checkState(b, row, foundation.EntityID(i+1), b.N, moving)
		if moving && row.Revision != lastRevision {
			b.Fatalf("final canonical entity %d revision=%d want=%d", row.Authority.Entity, row.Revision, lastRevision)
		}
	}
	if _, err := probe.writer.Commit(ctx, probe.rows, tickCutoff, tickStep); !errors.Is(err, authority.ErrConflict) {
		b.Fatalf("old canonical revision was accepted: %v", err)
	}
	testFences(b, ctx, gateway, index, store, prefix, member, actor, lastRevision)
}

type endpointSnapshot struct {
	cluster, member, leader, term uint64
	version                       string
}

func endpointStatus(b *testing.B, ctx context.Context, client *clientv3.Client, endpoint, wantRole string) endpointSnapshot {
	b.Helper()
	status, err := client.Status(ctx, endpoint)
	if err != nil {
		b.Fatal(err)
	}
	if status.Header == nil || status.Header.ClusterId == 0 || status.Header.MemberId == 0 || status.Leader == 0 || status.RaftTerm == 0 ||
		status.IsLearner || len(status.Errors) != 0 || (status.Header.MemberId == status.Leader) != (wantRole == "leader") {
		b.Fatalf("endpoint is not a healthy %s voter: %+v", wantRole, status)
	}
	return endpointSnapshot{status.Header.ClusterId, status.Header.MemberId, status.Leader, status.RaftTerm, status.Version}
}

func encodedPart(value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(value))
}

func seedFixture(b testing.TB, ctx context.Context, store *authority.Store, kv authoritykv.RevisionStore, prefix string, member mesh.Member, plan workload) {
	b.Helper()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -1, Y: -1}, Max: foundation.Vec2{X: 1 << 30, Y: 2}}
	if _, err := store.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}); err != nil {
		b.Fatal(err)
	}
	if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
		b.Fatal(err)
	}
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	workPrefix := prefix + "work/v1/" + encodedPart(string(member.Node)) + "/"
	writes := make([]authoritykv.Write, 0, 96)
	for i := range plan.total {
		id := foundation.EntityID(i + 1)
		part := strconv.FormatUint(uint64(id), 16)
		data, err := json.Marshal(fixtureRecord(member, id, i < plan.hot))
		if err != nil {
			b.Fatal(err)
		}
		writes = append(writes,
			authoritykv.Write{Key: prefix + "records/" + part, Data: data},
			authoritykv.Write{Key: workPrefix + part, Data: []byte{1}},
		)
		if len(writes) == cap(writes) || i+1 == plan.total {
			ok, _, err := kv.TransactRevision(ctx, nil, writes)
			if !ok || err != nil {
				b.Fatalf("seed rows failed: %t %v", ok, err)
			}
			writes = writes[:0]
		}
	}
}

var components = map[string]entity.Component{
	"public":  {Public: true, Data: []byte(strings.Repeat("p", 128))},
	"private": {Data: []byte(strings.Repeat("v", 1024))},
}

func fixtureRecord(member mesh.Member, id foundation.EntityID, moving bool) authority.Record {
	var velocity foundation.Vec2
	if moving {
		velocity.X = 20
	}
	record := authority.Record{
		Authority: mesh.Authority{Entity: id, Node: member.Node, Cell: member.Cell, Epoch: 1, Incarnation: member.Incarnation, Endpoint: member.Endpoint},
		Fencing:   fmt.Sprintf("fixture-fence-%06d", id),
		State: entity.Snapshot{ID: id, Version: 1, ViewVersion: 1, Spec: entity.Spec{
			Kind: "fixture", Position: foundation.Vec2{X: float64(id)}, Velocity: velocity, Components: components,
		}},
	}
	if id == 1 {
		record.Timers = []authority.Timer{{
			ID: "future", At: tickCutoff.Add(time.Hour),
			Command: entity.Command{Target: id, Kind: entity.SetVelocity},
		}}
	}
	return record
}

func checkState(b testing.TB, row authority.Record, id foundation.EntityID, rounds int, moving bool) {
	b.Helper()
	expected := fixtureRecord(mesh.Member{Node: "owner-0", Cell: "owner-0", Incarnation: "fixture", Endpoint: row.Authority.Endpoint}, id, moving)
	if moving {
		expected.State.Position.X += float64(rounds)
		expected.State.Version += foundation.Version(rounds)
		expected.State.ViewVersion += foundation.Version(rounds)
	}
	if row.Authority != expected.Authority || row.Fencing != expected.Fencing || row.Deleted || row.Migration != nil ||
		row.State.ID != id || row.State.Position != expected.State.Position || row.State.Velocity != expected.State.Velocity ||
		row.State.Version != expected.State.Version || row.State.ViewVersion != expected.State.ViewVersion ||
		row.State.Kind != expected.State.Kind || len(row.State.Components) != len(components) || len(row.Timers) != len(expected.Timers) {
		b.Fatalf("entity %d differs from deterministic motion plan: version=%d view=%d position=%+v", id, row.State.Version, row.State.ViewVersion, row.State.Position)
	}
	for name, component := range components {
		got := row.State.Components[name]
		if got.Public != component.Public || !slices.Equal(got.Data, component.Data) {
			b.Fatalf("entity %d changed component %q", id, name)
		}
	}
	if id == 1 && (row.Timers[0].ID != "future" || !row.Timers[0].At.Equal(expected.Timers[0].At) ||
		row.Timers[0].Command.Kind != entity.SetVelocity || row.Timers[0].Command.Target != id) {
		b.Fatal("motion changed the pending timer")
	}
}

func testFences(b testing.TB, ctx context.Context, kv authoritykv.RevisionStore, index *authority.WorkIndex, store *authority.Store,
	prefix string, member mesh.Member, actor mesh.Identity, lastRevision int64,
) {
	b.Helper()
	current := func() (*authority.MotionWriter, []authority.Record) {
		b.Helper()
		work, proof, _, err := index.ListForFusedTick(ctx, actor, true)
		if err != nil || proof == nil || len(work.Records) < 2 || work.Records[0].Revision != lastRevision {
			b.Fatalf("probe lacks current canonical state: %v", err)
		}
		_, writer, err := proof.Topology(ctx, true)
		if err != nil {
			b.Fatal(err)
		}
		return writer, work.Records[:2]
	}
	writer, rows := current()
	topology, found, err := kv.Get(ctx, prefix+"topology")
	if !found || err != nil {
		b.Fatalf("read topology fence: %t %v", found, err)
	}
	ok, _, err := kv.TransactRevision(ctx,
		[]authoritykv.Check{{Key: topology.Key, Revision: topology.Revision}},
		[]authoritykv.Write{{Key: topology.Key, Data: topology.Data}},
	)
	if !ok || err != nil {
		b.Fatalf("advance topology revision: %t %v", ok, err)
	}
	if _, err := writer.Commit(ctx, rows, tickCutoff, tickStep); !errors.Is(err, authority.ErrFenced) {
		b.Fatalf("old topology revision was accepted: %v", err)
	}
	writer, rows = current()
	member.Incarnation = "replacement"
	if err := store.Attach(ctx, member); err != nil {
		b.Fatal(err)
	}
	if _, err := writer.Commit(ctx, rows, tickCutoff, tickStep); !errors.Is(err, authority.ErrFenced) {
		b.Fatalf("old member incarnation was accepted: %v", err)
	}
	for _, expected := range rows {
		after, err := store.Get(ctx, expected.Authority.Entity)
		if err != nil || after.Revision != expected.Revision || after.Authority != expected.Authority || after.Fencing != expected.Fencing ||
			after.State.Version != expected.State.Version || after.State.Position != expected.State.Position {
			b.Fatalf("rejected CAS changed canonical entity %d: %v", expected.Authority.Entity, err)
		}
	}
}

func TestFixtureUsesProductionReadAndFences(t *testing.T) {
	for _, plan := range workloads {
		t.Run(plan.name, func(t *testing.T) {
			ctx := context.Background()
			kv := authoritykv.NewMemory()
			const namespace = "transport-fixture"
			prefix := "authority/" + encodedPart(namespace) + "/"
			store, err := authority.New(kv, namespace)
			if err != nil {
				t.Fatal(err)
			}
			member := mesh.Member{Node: "owner-0", Cell: "owner-0", Incarnation: "fixture", Endpoint: "http://127.0.0.1:2379"}
			actor := mesh.Identity{Node: member.Node, Incarnation: member.Incarnation}
			seedFixture(t, ctx, store, kv, prefix, member, plan)
			index, err := store.EnsureRevisionedWorkIndex(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, _, err := index.ListForFusedTick(ctx, actor, true); err != nil {
				t.Fatal(err)
			}
			work, proof, stats, err := index.ListForFusedTick(ctx, actor, true)
			if err != nil || proof == nil || len(work.Records) != plan.total ||
				stats.FusionUsed != (plan.hot+3 <= authoritykv.MaxReadBatch) {
				t.Fatalf("unexpected fixture sample: rows=%d stats=%+v err=%v", len(work.Records), stats, err)
			}
			_, writer, err := proof.Topology(ctx, true)
			if err != nil {
				t.Fatal(err)
			}
			old := work.Records[:plan.hot]
			rows, err := writer.Commit(ctx, old, tickCutoff, tickStep)
			if err != nil || len(rows) != plan.hot {
				t.Fatalf("fixture motion committed %d rows: %v", len(rows), err)
			}
			for i, record := range rows {
				checkState(t, record, foundation.EntityID(i+1), 1, true)
			}
			if _, err := writer.Commit(ctx, old[:2], tickCutoff, tickStep); !errors.Is(err, authority.ErrConflict) {
				t.Fatalf("old canonical revision was accepted: %v", err)
			}
			testFences(t, ctx, kv, index, store, prefix, member, actor, rows[0].Revision)
		})
	}
}
