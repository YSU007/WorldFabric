package authority

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

const mmoEncodingStep = 50 * time.Millisecond

type mmoRecordEncodingFixture struct {
	store   *Store
	members [2]mesh.Member
	rows    []Record
	moves   []HandoffRef
}

// BenchmarkNativeMMORecordEncoding runs the actual authority Prepare and
// transfer commit paths with normal MMO public player components. JSON and
// compact arms use the same workload and existing transaction fences. It
// reports the actual JSON gateway HTTP body byte counts, excluding headers,
// setup/warmup, and per-iteration validation and cleanup.
func BenchmarkNativeMMORecordEncoding(b *testing.B) {
	endpoint := os.Getenv("DWE_BENCH_ETCD")
	if endpoint == "" {
		b.Skip("DWE_BENCH_ETCD points at an isolated native etcd cluster")
	}
	for _, width := range []int{1, 4} {
		b.Run(fmt.Sprintf("entities_%d", width), func(b *testing.B) {
			for _, targetCommit := range []bool{false, true} {
				protocol := "classic"
				if targetCommit {
					protocol = "target_commit"
				}
				b.Run(protocol, func(b *testing.B) {
					b.Run("json", func(b *testing.B) {
						benchmarkNativeMMORecordEncoding(b, endpoint, width, targetCommit, false)
					})
					b.Run("compact", func(b *testing.B) {
						benchmarkNativeMMORecordEncoding(b, endpoint, width, targetCommit, true)
					})
				})
			}
		})
	}
}

func benchmarkNativeMMORecordEncoding(b *testing.B, endpoint string, width int, targetCommit, compact bool) {
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	transport := new(countedScanHTTP)
	kv, err := authoritykv.NewEtcd([]string{endpoint}, &http.Client{Transport: transport})
	if err != nil {
		b.Fatal(err)
	}
	f := newMMORecordEncodingFixture(b, ctx, kv, width, compact)
	var measured [4]countedScanHTTP
	names := [4]string{"prepare", "ready", "commit", "activate"}
	wantCalls := [4]int{2, 2, 1, 1}
	if targetCommit {
		names = [4]string{"prepare", "finalize", "target_confirm", "source_confirm"}
		wantCalls = [4]int{2, 2, 1, 1}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i <= b.N; i++ {
		if i > 0 {
			f.reverseAndWarm(b, ctx, i%2)
			b.StartTimer()
		}
		var snapshots [5]countedScanHTTP
		snapshots[0] = *transport
		rows := f.cross(b, ctx, i, targetCommit, func(stage int) { snapshots[stage+1] = *transport })
		if i > 0 {
			b.StopTimer()
			for j, phase := range names {
				before, after := snapshots[j], snapshots[j+1]
				calls := after.transactions - before.transactions
				if calls != wantCalls[j] || after.ranges != before.ranges {
					b.Fatalf("%s: got %d transactions, %d ranges", phase, calls, after.ranges-before.ranges)
				}
				measured[j].transactions += calls
				measured[j].requestBytes += after.requestBytes - before.requestBytes
				measured[j].bytes += after.bytes - before.bytes
			}
		}
		f.verify(b, ctx, rows, i, compact)
		f.removeConsumedStamps(b, ctx)
		f.rows = rows
	}
	var total countedScanHTTP
	for i, phase := range names {
		stats := measured[i]
		b.ReportMetric(float64(stats.requestBytes)/float64(b.N), phase+"_request_B/op")
		b.ReportMetric(float64(stats.bytes)/float64(b.N), phase+"_response_B/op")
		total.requestBytes += stats.requestBytes
		total.bytes += stats.bytes
		total.transactions += stats.transactions
	}
	b.ReportMetric(float64(total.transactions)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(total.requestBytes)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(total.bytes)/float64(b.N), "response_B/op")
	b.ReportMetric(float64(b.N*width)/b.Elapsed().Seconds(), "entities/s")
}

func newMMORecordEncodingFixture(tb testing.TB, ctx context.Context, kv authoritykv.Store, width int, compact bool) *mmoRecordEncodingFixture {
	tb.Helper()
	suffix, err := newFence()
	if err != nil {
		tb.Fatal(err)
	}
	store, err := New(kv, "mmo-record-encoding-"+suffix)
	if err != nil {
		tb.Fatal(err)
	}
	store.compactRecords = compact
	tb.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := cleanMMORecordEncodingFixture(cleanup, kv, store.prefix); err != nil {
			tb.Error(err)
		}
	})
	if _, err := store.EnsureRevisionedWorkIndex(ctx); err != nil {
		tb.Fatal(err)
	}
	f := &mmoRecordEncodingFixture{
		store: store, rows: make([]Record, width), moves: make([]HandoffRef, width),
		members: [2]mesh.Member{
			{Node: "node-1", Cell: "cell-1", Incarnation: "bc2f58a1eb3b97fb6e0b75202b8b26cf", Endpoint: "http://127.0.0.1:10001"},
			{Node: "node-2", Cell: "cell-2", Incarnation: "eb961fb7dd75105329cd3ebe93bcd0a2", Endpoint: "http://127.0.0.1:10002"},
		},
	}
	for _, member := range f.members {
		if native, ok := kv.(*authoritykv.Etcd); ok {
			lease, err := native.GrantLease(ctx, 300)
			if err != nil {
				tb.Fatal(err)
			}
			if err := store.AttachLeased(ctx, member, lease.ID); err != nil {
				tb.Fatal(err)
			}
		} else if err := store.Attach(ctx, member); err != nil {
			tb.Fatal(err)
		}
	}
	assignments := make([]mesh.Assignment, 4)
	for i := range assignments {
		bounds := foundation.Bounds{
			Min: foundation.Vec2{X: float64(1024 * i)},
			Max: foundation.Vec2{X: float64(1024 * (i + 1)), Y: 4096},
		}
		assignments[i] = mesh.Assignment{
			Node: foundation.NodeID(fmt.Sprintf("node-%d", i)),
			Cell: foundation.CellID(fmt.Sprintf("cell-%d", i)), Bounds: bounds,
		}
	}
	world := foundation.Bounds{Max: foundation.Vec2{X: 4096, Y: 4096}}
	if _, err := store.EnsureTopology(ctx, world, assignments); err != nil {
		tb.Fatal(err)
	}
	for i := range f.rows {
		row, err := store.Create(ctx, memberIdentity(f.members[0]), entity.Spec{
			Kind:     mmo.KindPlayer,
			Position: foundation.Vec2{X: 2048 - .2, Y: 2048 + float64(i-2)*.3375},
			Velocity: foundation.Vec2{X: 8},
			Components: map[string]entity.Component{
				mmo.NameKey:   {Public: true, Data: []byte(fmt.Sprintf("bot-%d", 208+i*3))},
				mmo.HealthKey: {Public: true, Data: []byte("100")},
			},
		})
		if err != nil {
			tb.Fatal(err)
		}
		f.rows[i] = row
		f.moves[i].Entity = row.Authority.Entity
	}
	return f
}

// reverseAndWarm moves back toward the seam between timed cohorts. The
// velocity change follows the existing JSON writer path, then MotionWriter
// rewrites the migration-bearing row in the selected writer format.
func (f *mmoRecordEncodingFixture) reverseAndWarm(tb testing.TB, ctx context.Context, sourceIndex int) {
	tb.Helper()
	source := memberIdentity(f.members[sourceIndex])
	for _, row := range f.rows {
		state := row.State
		err := state.ApplyKinematics(entity.Command{
			Target: state.ID, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -state.Velocity.X},
		})
		if err != nil {
			tb.Fatal(err)
		}
		if _, err := f.store.Commit(ctx, source, row, Update{State: state, Timers: row.Timers}); err != nil {
			tb.Fatal(err)
		}
	}
	current, err := f.store.ListTick(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	writer, err := f.store.PrepareMotion(ctx, source)
	if err != nil {
		tb.Fatal(err)
	}
	rows, err := writer.Commit(ctx, current, time.Now(), time.Millisecond)
	if err != nil || len(rows) != len(f.rows) {
		tb.Fatalf("warm same-cell motion: %d rows, %v", len(rows), err)
	}
	f.rows = rows
}

func (f *mmoRecordEncodingFixture) cross(tb testing.TB, ctx context.Context, i int, targetCommit bool, phaseDone func(int)) []Record {
	tb.Helper()
	source := memberIdentity(f.members[i%2])
	targetMember := f.members[(i+1)%2]
	target := memberIdentity(targetMember)
	for j := range f.moves {
		id, err := newFence()
		if err != nil {
			tb.Fatal(err)
		}
		f.moves[j].ID = id
	}
	prepared, err := f.store.BeginTickHandoffBatch(ctx, source, TickHandoffBatch{
		TargetNode: target.Node, TargetCell: targetMember.Cell, GeometryVersion: 1,
		Cutoff: time.Now(), Step: mmoEncodingStep, Moves: f.moves, TargetCommit: targetCommit,
	})
	if err != nil || len(prepared.Included) != len(f.rows) {
		tb.Fatalf("prepare: %d rows, %v", len(prepared.Included), err)
	}
	phaseDone(0)
	if targetCommit {
		if err := f.store.FinalizeTickHandoffBatch(ctx, target, source, f.moves, prepared.Revision); err != nil {
			tb.Fatalf("target finalize: %v", err)
		}
		phaseDone(1)
		if _, err := f.store.ConfirmFinalizedTickHandoffBatch(ctx, target, source, f.moves); err != nil {
			tb.Fatalf("target witness: %v", err)
		}
		phaseDone(2)
		rows, err := f.store.ConfirmFinalizedTickHandoffBatch(ctx, target, source, f.moves)
		if err != nil {
			tb.Fatalf("source witness: %v", err)
		}
		phaseDone(3)
		return rows
	}
	if err := f.store.MarkHandoffBatchReady(ctx, target, source, f.moves); err != nil {
		tb.Fatalf("target ready: %v", err)
	}
	phaseDone(1)
	if _, err := f.store.CommitTickHandoffBatch(ctx, source, source, target, f.moves, prepared); err != nil {
		tb.Fatalf("source commit: %v", err)
	}
	phaseDone(2)
	rows, err := f.store.ConfirmHandoffBatch(ctx, target, source, f.moves)
	if err != nil {
		tb.Fatalf("target confirm: %v", err)
	}
	phaseDone(3)
	return rows
}

func (f *mmoRecordEncodingFixture) verify(tb testing.TB, ctx context.Context, rows []Record, iteration int, compact bool) {
	tb.Helper()
	if len(rows) != len(f.rows) {
		tb.Fatalf("confirmation: got %d rows, want %d", len(rows), len(f.rows))
	}
	target := memberIdentity(f.members[(iteration+1)%2])
	for i, row := range rows {
		old, ref := f.rows[i], f.moves[i]
		nextX := math.FMA(old.State.Velocity.X, mmoEncodingStep.Seconds(), old.State.Position.X)
		if row.Authority.Entity != ref.Entity || identity(row.Authority) != target ||
			row.Authority.Epoch != old.Authority.Epoch+1 || row.State.Version != old.State.Version+1 ||
			row.State.ViewVersion != old.State.ViewVersion+1 || row.State.Position.X != nextX ||
			row.State.Position.Y != old.State.Position.Y || row.Fencing == old.Fencing ||
			row.Migration == nil || row.Migration.ID != ref.ID || row.Migration.Stage != Committed ||
			row.Fencing != row.Migration.TargetFencing || row.Revision != rows[0].Revision ||
			!bytes.Equal(row.State.Components[mmo.NameKey].Data, old.State.Components[mmo.NameKey].Data) ||
			!bytes.Equal(row.State.Components[mmo.HealthKey].Data, old.State.Components[mmo.HealthKey].Data) {
			tb.Fatalf("invalid committed row: %+v", row)
		}
		raw, found, err := f.store.kv.Get(ctx, f.store.recordKey(ref.Entity))
		if err != nil || !found || bytes.HasPrefix(raw.Data, []byte(compactRecordMagic)) != compact {
			tb.Fatalf("physical format: found=%t compact=%t err=%v", found, compact, err)
		}
		stamp, err := f.store.InspectMigration(ctx, ref.Entity, ref.ID)
		if err != nil || stamp.Evidence != MigrationEvidenceTerminal || stamp.Revision != row.Revision {
			tb.Fatalf("invalid durable terminal stamp: %+v %v", stamp, err)
		}
	}
}

func (f *mmoRecordEncodingFixture) removeConsumedStamps(tb testing.TB, ctx context.Context) {
	tb.Helper()
	// The isolated fixture never replays successful historical IDs. Delete
	// the verified private test stamps outside the measured interval.
	writes := make([]authoritykv.Write, len(f.moves))
	for i, ref := range f.moves {
		writes[i] = authoritykv.Write{Key: f.store.migrationKey(ref.Entity, ref.ID), Delete: true}
	}
	if ok, err := f.store.kv.Transact(ctx, nil, writes); err != nil || !ok {
		tb.Fatalf("remove fixture terminal stamps: %t %v", ok, err)
	}
}

func cleanMMORecordEncodingFixture(ctx context.Context, kv authoritykv.Store, prefix string) error {
	const deleteBatch = 32
	var pending [deleteBatch]authoritykv.Write
	for {
		rows, _, err := authoritykv.ReadPage(ctx, kv, prefix, "", deleteBatch)
		if err != nil || len(rows) == 0 {
			return err
		}
		for i, row := range rows {
			pending[i] = authoritykv.Write{Key: row.Key, Delete: true}
		}
		ok, err := kv.Transact(ctx, nil, pending[:len(rows)])
		if err != nil {
			return fmt.Errorf("cleanup fixture namespace: %w", err)
		}
		if !ok {
			return fmt.Errorf("cleanup fixture namespace: %w", ErrConflict)
		}
	}
}

func TestMMORecordEncodingFixtureTransfers(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"classic/json", "classic/compact", "target_commit/json", "target_commit/compact"} {
		t.Run(name, func(t *testing.T) {
			f := newMMORecordEncodingFixture(t, ctx, authoritykv.NewMemory(), 4, strings.HasSuffix(name, "/compact"))
			targetCommit := strings.HasPrefix(name, "target_commit/")
			for i := range 3 {
				if i > 0 {
					f.reverseAndWarm(t, ctx, i%2)
				}
				var phases []int
				rows := f.cross(t, ctx, i, targetCommit, func(j int) { phases = append(phases, j) })
				if !slices.Equal(phases, []int{0, 1, 2, 3}) {
					t.Fatalf("unexpected stages: %v", phases)
				}
				f.verify(t, ctx, rows, i, f.store.compactRecords)
				f.removeConsumedStamps(t, ctx)
				f.rows = rows
			}
		})
	}
}
