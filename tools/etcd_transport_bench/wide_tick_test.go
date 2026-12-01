package etcdtransport

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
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

const (
	wideCohorts = 20
	wideMovers  = 1250
	wideInputs  = 12
)

type wideKV interface {
	authoritykv.ScopedStore
	authoritykv.RevisionStore
	authoritykv.IdentifiedStore
	authoritykv.ClusterRevisionStore
}

type wideTickArm struct {
	store    *authority.Store
	index    *authority.WorkIndex
	member   mesh.Member
	physical wideKV
	prefix   string
	baseline []authority.Record
	scratch  authority.WorkTickScratch
}

func wideWorld() mesh.Topology {
	bounds := foundation.Bounds{Min: foundation.Vec2{}, Max: foundation.Vec2{X: 1 << 32, Y: 4096}}
	return mesh.Topology{Version: 1, Bounds: bounds, Assignments: []mesh.Assignment{{Node: "owner-0", Cell: "cell-0", Bounds: bounds}}}
}

func newWideArm(t testing.TB, ctx context.Context, kv wideKV, namespace, endpoint string) *wideTickArm {
	t.Helper()
	arm := &wideTickArm{physical: kv, prefix: "authority/" + encodedPart(namespace) + "/",
		member: mesh.Member{Node: "owner-0", Cell: "cell-0", Incarnation: "fixture", Endpoint: endpoint}}
	store, err := authority.OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, kv, namespace, wideWorld(), nil)
	if err != nil {
		t.Fatal(err)
	}
	arm.store = store
	arm.index, err = store.EnsureRevisionedWorkIndexWithCacheRows(ctx, 16384)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Attach(ctx, arm.member); err != nil {
		t.Fatal(err)
	}
	arm.seed(t, ctx)
	arm.index.EnableRosterWriteAcknowledgements()
	arm.index.EnableShardedColdRoster()
	// The first sample installs its complete marker roster and physical bases.
	// The first write installs the twenty live motion pages.
	arm.tick(t, ctx, 0, false, nil, nil)
	return arm
}

func (a *wideTickArm) seed(t testing.TB, ctx context.Context) {
	t.Helper()
	key := a.prefix + "next-id"
	actor := mesh.Identity{Node: a.member.Node, Incarnation: a.member.Incarnation}
	for group := range wideCohorts {
		firstID := group * authority.WideMotionPageWidth
		if group != 0 {
			row, present, err := a.physical.Get(ctx, key)
			if err != nil || !present {
				t.Fatalf("load fixture sequence: present=%t err=%v", present, err)
			}
			applied, _, err := a.physical.TransactRevision(ctx, []authoritykv.Check{{Key: key, Revision: row.Revision}},
				[]authoritykv.Write{{Key: key, Data: []byte(strconv.Itoa(firstID))}})
			if !applied || err != nil {
				t.Fatalf("advance isolated sparse fixture sequence: applied=%t err=%v", applied, err)
			}
		}
		count := wideMovers / wideCohorts
		if group < wideMovers%wideCohorts {
			count++
		}
		for offset := range count {
			id := firstID + offset + 1
			row, err := a.store.Create(ctx, actor, entity.Spec{Kind: "fixture",
				Position: foundation.Vec2{X: float64(id), Y: float64(group + 1)}, Velocity: foundation.Vec2{X: 20},
				Components: map[string]entity.Component{"hp": {Public: true, Data: []byte("100")}}})
			if err != nil || row.Authority.Entity != foundation.EntityID(id) || row.Authority.Epoch == 0 || row.Fencing == "" {
				t.Fatalf("seed physical mover %d: id=%d epoch=%d err=%v", id, row.Authority.Entity, row.Authority.Epoch, err)
			}
			a.baseline = append(a.baseline, row)
		}
	}
}

func wideInputRow(i int) int {
	return i*(wideMovers/wideCohorts) + min(i, wideMovers%wideCohorts)
}

func wideTickCommands(records []authority.Record, tick int) []authority.MotionVelocityInput {
	inputs := make([]authority.MotionVelocityInput, 0, wideInputs)
	for i := range wideInputs {
		// Change the same twelve moving entities at a sustained cadence, spread
		// across different pages. Change velocity so each receipt represents an input.
		id := records[wideInputRow(i)].Authority.Entity
		command := entity.Command{Target: id, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: float64(21 + tick%2)}}
		digest := sha256.Sum256(fmt.Appendf(nil, "wide-motion-velocity/%d/%d/%g", tick, id, command.Vector.X))
		inputs = append(inputs, authority.MotionVelocityInput{Key: authority.CommandKey{
			ID: fmt.Sprintf("wide-input-%d-%d", tick, id), Digest: hex.EncodeToString(digest[:])},
			Command: command, Condition: entity.PublicUintCondition{Kind: "fixture", Key: "hp", NonZero: true}})
	}
	return inputs
}

type wideSample struct {
	proof  *authority.WorkTickTopology
	writer *authority.MotionWriter
	rows   []authority.Record
}

func (a *wideTickArm) sample(t testing.TB, ctx context.Context, warmed bool) wideSample {
	t.Helper()
	snapshot, proof, stats, err := a.index.ListForCompactMotionWorkerTickInto(ctx, a.member, true, &a.scratch)
	if err != nil || proof == nil || len(snapshot.Records) != wideMovers {
		t.Fatalf("v3 work sample: rows=%d stats=%+v err=%v", len(snapshot.Records), stats, err)
	}
	if warmed && (stats.MarkerRosterStampProofs != 1 || stats.CanonicalRequests != 0 || stats.CompactGuardReuseRows != wideMovers) {
		t.Fatalf("work sample left the measured roster proof path: %+v", stats)
	}
	_, writer, err := proof.Topology(ctx, true)
	if err != nil || writer == nil {
		t.Fatalf("v3 motion writer: %v", err)
	}
	writer.EnableSampledPageGuardBudget()
	writer.EnableGuardedStops()
	writer.EnableGuardedOverlayPrune(func(uint64, uint64) {})
	return wideSample{proof: proof, writer: writer, rows: snapshot.Records}
}

func (a *wideTickArm) tick(t testing.TB, ctx context.Context, tick int, warmed bool,
	read, cas func(time.Time),
) ([]authority.Record, []authority.MotionVelocityInput) {
	t.Helper()
	start := time.Now()
	sample := a.sample(t, ctx, warmed)
	if read != nil {
		read(start)
	}
	var inputs []authority.MotionVelocityInput
	if warmed {
		inputs = wideTickCommands(sample.rows, tick)
	}
	now := tickCutoff.Add(time.Duration(tick) * tickStep)
	start = time.Now()
	for i, input := range inputs {
		plan, ok := sample.writer.PrepareGuardedVelocityInput(sample.rows[wideInputRow(i)], input, now, tickStep)
		if !ok {
			t.Fatalf("guarded input plan rejected at stable page %d", i)
		}
		inputs[i].Plan = plan
	}
	n := sample.writer.FittingV2PageGuardedBatch(sample.rows, inputs, now, tickStep)
	if n != wideMovers {
		t.Fatalf("sampled guard budget fits %d of %d movers; splitting would invalidate the pair", n, wideMovers)
	}
	updated, applied, err := sample.writer.TryCommitPageGuardedInputs(ctx, sample.rows, inputs, now, tickStep, nil)
	if !applied || err != nil || len(updated) != wideMovers {
		t.Fatalf("candidate single fenced CAS: applied=%t rows=%d err=%v", applied, len(updated), err)
	}
	sample.proof.PublishRosterAcknowledgements(sample.writer)
	if cas != nil {
		cas(start)
	}
	a.scratch.Reset()
	return updated, inputs
}

// The receipt records the command effect just before the position step,
// which increments both versions once. The receipt and the step share the
// fenced transaction revision.
func appendWideReceipts(receipts []authority.JournalEntry, rows []authority.Record,
	inputs []authority.MotionVelocityInput,
) []authority.JournalEntry {
	for i, input := range inputs {
		row := rows[wideInputRow(i)]
		command := input.Command
		receipts = append(receipts, authority.JournalEntry{
			Entity: command.Target, ID: input.Key.ID, Digest: input.Key.Digest, Outcome: authority.Applied,
			Owner: row.Authority.Node, Epoch: row.Authority.Epoch, Version: row.State.Version - 1,
			ViewVersion: row.State.ViewVersion - 1, Effect: &command, Revision: row.Revision,
		})
	}
	return receipts
}

func (a *wideTickArm) checkDurable(t testing.TB, ctx context.Context, updates []authority.Record, receipts []authority.JournalEntry) {
	t.Helper()
	for i, next := range updates {
		original := a.baseline[i]
		row, err := a.store.Get(ctx, next.Authority.Entity)
		if err != nil || !sameWideRecord(row, next) || row.Authority != original.Authority || row.Fencing != original.Fencing || row.State.Version <= original.State.Version {
			t.Fatalf("durable row %d differs from acknowledged state or original authority: err=%v", next.Authority.Entity, err)
		}
	}
	pages, err := a.physical.List(ctx, a.prefix+"motion-pages/v3-512/")
	if err != nil || len(pages) != wideCohorts {
		t.Fatalf("durable wide page count=%d err=%v", len(pages), err)
	}
	// ResolveCommand returns the current entity. Use the immutable journal
	// effect to check earlier velocities after later commands changed them.
	remaining := make(map[string]authority.JournalEntry, len(receipts))
	for _, receipt := range receipts {
		remaining[receipt.ID] = receipt
	}
	if len(remaining) != len(receipts) {
		t.Fatal("fixture expected a repeated command ID")
	}
	_, err = a.store.ReplayJournalFrom(ctx, authority.JournalCursor{}, func(entry authority.JournalEntry) error {
		expected, found := remaining[entry.ID]
		if !found || !reflect.DeepEqual(entry, expected) {
			return fmt.Errorf("unexpected durable receipt %s: expected=%t revision=%d expected_revision=%d",
				entry.ID, found, entry.Revision, expected.Revision)
		}
		delete(remaining, entry.ID)
		return nil
	})
	if err != nil || len(remaining) != 0 {
		t.Fatalf("durable receipt history: missing=%d err=%v", len(remaining), err)
	}
}

func sameWideRecord(a, b authority.Record) bool {
	return a.Authority == b.Authority && reflect.DeepEqual(a.State, b.State) &&
		reflect.DeepEqual(a.Timers, b.Timers) && reflect.DeepEqual(a.Migration, b.Migration) && a.Deleted == b.Deleted
}

func checkWidePair(t testing.TB, a, b []authority.Record) {
	t.Helper()
	for i := range a {
		if !sameWideRecord(a[i], b[i]) {
			t.Fatalf("operation arms diverged at entity %d", a[i].Authority.Entity)
		}
	}
}

func (a *wideTickArm) checkRejected(t testing.TB, ctx context.Context, key string, tick int) {
	t.Helper()
	sample := a.sample(t, ctx, false)
	defer a.scratch.Reset()
	physicalKey := a.prefix + key
	value, present, err := a.physical.Get(ctx, physicalKey)
	if err != nil || !present {
		t.Fatalf("load physical fence %s: present=%t err=%v", key, present, err)
	}
	ok, _, err := a.physical.TransactRevision(ctx, []authoritykv.Check{{Key: physicalKey, Revision: value.Revision}},
		[]authoritykv.Write{{Key: physicalKey, Data: value.Data, LeaseID: value.LeaseID}})
	if err != nil || !ok {
		t.Fatalf("change only physical fence %s: applied=%t err=%v", key, ok, err)
	}
	// Math and command state are unchanged. Only the sampled physical fence changed.
	before, err := a.store.Get(ctx, sample.rows[0].Authority.Entity)
	if err != nil {
		t.Fatal(err)
	}
	inputs := wideTickCommands(sample.rows, tick)
	updated, committed, err := sample.writer.TryCommitPageGuardedInputs(ctx, sample.rows, inputs, tickCutoff.Add(time.Duration(tick)*tickStep), tickStep, nil)
	if committed || len(updated) != 0 || (err != nil && !errors.Is(err, authority.ErrConflict) && !errors.Is(err, authority.ErrFenced)) {
		t.Fatalf("stale fence %s: committed=%t rows=%d err=%v", key, committed, len(updated), err)
	}
	after, err := a.store.Get(ctx, before.Authority.Entity)
	if err != nil || !sameWideRecord(before, after) || before.Fencing != after.Fencing {
		t.Fatalf("stale fence %s changed durable movement: err=%v", key, err)
	}
	for _, input := range inputs {
		if found, err := a.store.LookupReceipt(ctx, input.Command.Target, input.Key); err != nil || found {
			t.Fatalf("stale fence %s wrote receipt %s: found=%t err=%v", key, input.Key.ID, found, err)
		}
	}
}

func BenchmarkWideGuardedTickTransport(b *testing.B) {
	b.StopTimer()
	endpoint, role := os.Getenv("DWE_BENCH_ETCD"), os.Getenv("DWE_BENCH_ROLE")
	if endpoint == "" {
		b.Skip("set DWE_BENCH_ETCD to an isolated loopback etcd voter")
	}
	if !localEndpoint(endpoint) || (role != "leader" && role != "follower") {
		b.Fatal("one pinned loopback voter endpoint and its explicit role are required")
	}
	if os.Getenv("DWE_BENCH_DEDICATED") != "yes" {
		b.Fatal("set DWE_BENCH_DEDICATED=yes only for a dedicated synchronous three-voter fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	var jsonWire, grpcWire wireMeter
	gateway, err := authoritykv.NewEtcd([]string{endpoint}, &http.Client{Transport: countedHTTP{transport, &jsonWire}})
	if err != nil {
		b.Fatal(err)
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second, MaxUnaryRetries: 1,
		DialOptions: []grpc.DialOption{grpc.WithDisableRetry(), grpc.WithStatsHandler(countedGRPC{&grpcWire})},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = client.Close() })
	initial := endpointStatus(b, ctx, client, endpoint, role)
	if initial.version != "3.7.1" {
		b.Fatalf("expected etcd 3.7.1, got %s", initial.version)
	}
	voters := wideVotingMembers(b, ctx, client, initial)

	var nonce [10]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		b.Fatal(err)
	}
	type trial struct {
		name        string
		backend     wideKV
		wire, other *wireMeter
		arm         *wideTickArm
		read, cas   phaseMeter
		result      []authority.Record
		receipts    []authority.JournalEntry
	}
	trials := []trial{{name: "json", backend: gateway, wire: &jsonWire, other: &grpcWire},
		{name: "grpc", backend: &nativeKV{gateway, client}, wire: &grpcWire, other: &jsonWire}}
	for i := range trials {
		q := &trials[i]
		ns := "wide-transport-" + hex.EncodeToString(nonce[:]) + "-" + q.name
		b.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := client.Delete(cleanup, "authority/"+encodedPart(ns)+"/", clientv3.WithPrefix()); err != nil {
				b.Errorf("clear isolated namespace %s: %v", ns, err)
			}
		})
		q.arm = newWideArm(b, ctx, q.backend, ns, endpoint)
	}

	b.ResetTimer()
	for i := range b.N {
		order := [2]int{i % 2, 1 - i%2}
		for _, index := range order {
			q := &trials[index]
			base, unrelated := q.wire.snapshot(), q.other.snapshot()
			var sampleNs, motionNs int64
			var sampleCount, motionCount wireCount
			read := func(start time.Time) {
				delta := q.wire.snapshot().since(base)
				sampleNs, sampleCount = time.Since(start).Nanoseconds(), delta
				if delta.txns != 1 || delta.ranges != 0 || q.other.snapshot() != unrelated {
					b.Fatalf("%s proof used an unexpected transport or read count: %+v", q.name, delta)
				}
				q.read.add(start, delta)
				base = q.wire.snapshot()
			}
			cas := func(start time.Time) {
				delta := q.wire.snapshot().since(base)
				motionNs, motionCount = time.Since(start).Nanoseconds(), delta
				if delta.txns != 1 || delta.ranges != 0 || q.other.snapshot() != unrelated {
					b.Fatalf("%s CAS replayed, split or used the other transport: %+v", q.name, delta)
				}
				q.cas.add(start, delta)
			}
			b.StartTimer()
			result, inputs := q.arm.tick(b, ctx, i+1, true, read, cas)
			b.StopTimer()
			q.result = result
			q.receipts = appendWideReceipts(q.receipts, result, inputs)
			b.Logf("pair=%d transport=%s roster_ns=%d roster_request_B=%d roster_response_B=%d motion_ns=%d motion_request_B=%d motion_response_B=%d",
				i+1, q.name, sampleNs, sampleCount.requestBytes, sampleCount.responseBytes, motionNs, motionCount.requestBytes, motionCount.responseBytes)
		}
		checkWidePair(b, trials[0].result, trials[1].result)
	}
	for i := range trials {
		q := &trials[i]
		q.arm.checkDurable(b, ctx, q.result, q.receipts)
		owner := encodedPart(string(q.arm.member.Node))
		q.arm.checkRejected(b, ctx, "motion-pages/v3-512/"+owner+"/0", b.N+1)
		q.arm.checkRejected(b, ctx, "members/"+owner, b.N+2)
		q.arm.checkRejected(b, ctx, "topology", b.N+3)
		q.read.report(b, q.name+"_roster")
		q.cas.report(b, q.name+"_cas")
	}
	if got := endpointStatus(b, ctx, client, endpoint, role); got != initial {
		b.Fatalf("endpoint cluster, member, leader, term or version changed: before=%+v after=%+v", initial, got)
	}
	if got := wideVotingMembers(b, ctx, client, initial); got != voters {
		b.Fatalf("cluster voter set changed: before=%v after=%v", voters, got)
	}
	b.Logf("cluster=%016x member=%016x leader=%016x term=%d version=%s movers=%d sparse_512_id_cohorts=%d guarded_inputs_per_tick=%d",
		initial.cluster, initial.member, initial.leader, initial.term, initial.version, wideMovers, wideCohorts, wideInputs)
}

func wideVotingMembers(b *testing.B, ctx context.Context, client *clientv3.Client, server endpointSnapshot) [3]uint64 {
	b.Helper()
	list, err := client.MemberList(ctx)
	if err != nil || list.Header == nil || list.Header.ClusterId != server.cluster || len(list.Members) != 3 {
		b.Fatalf("dedicated three-voter shape: %+v err=%v", list, err)
	}
	var voters [3]uint64
	for i, member := range list.Members {
		if member.ID == 0 || member.IsLearner {
			b.Fatalf("invalid test voting member: %+v", member)
		}
		voters[i] = member.ID
	}
	slices.Sort(voters[:])
	if voters[0] == voters[1] || voters[1] == voters[2] ||
		!slices.Contains(voters[:], server.member) || !slices.Contains(voters[:], server.leader) {
		b.Fatalf("member or leader is absent from three distinct voters: %v", voters)
	}
	return voters
}
