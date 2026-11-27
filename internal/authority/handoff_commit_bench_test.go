package authority

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

// BenchmarkNativeTickHandoffCommit measures Commit after a real target Ready
// transaction. The members, timers and state progress identically in both arms.
func BenchmarkNativeTickHandoffCommit(b *testing.B) {
	for _, width := range []int{1, MaxHandoffBatch} {
		for _, size := range []int{32, 4 << 10} {
			for _, fast := range []bool{false, true} {
				mode, transactions := "read-then-cas", 2
				switch {
				case fast && width == MaxHandoffBatch && size == 4<<10:
					mode = "budget-fallback"
				case fast:
					mode, transactions = "value-cas", 1
				}
				b.Run(fmt.Sprintf("width-%d/bytes-%d/%s", width, size, mode), func(b *testing.B) {
					benchmarkNativeTickHandoffCommit(b, width, size, fast, transactions)
				})
			}
		}
	}
}

func benchmarkNativeTickHandoffCommit(b *testing.B, width, size int, fast bool, wantTxns int) {
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	s, transport, members := nativeHandoffStore(ctx, b)
	rows := make([]Record, width)
	moves := make([]HandoffRef, width)
	cutoff := time.Unix(10_000, 0).UTC()
	component := bytes.Repeat([]byte{8}, size)
	for i := range rows {
		actor := memberIdentity(members[0])
		row, err := s.Create(ctx, actor, entity.Spec{
			Kind: "mover", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 10},
			Components: map[string]entity.Component{"private": {Data: component}},
		})
		if err != nil {
			b.Fatal(err)
		}
		id := row.Authority.Entity
		timer := Timer{ID: "future", At: cutoff.Add(time.Minute), Command: entity.Command{
			Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 4},
		}}
		rows[i], err = s.Commit(ctx, actor, row, Update{State: row.State, Timers: []Timer{timer}})
		if err != nil {
			b.Fatal(err)
		}
		moves[i].Entity = id
	}
	var total countedScanHTTP
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		source, member := memberIdentity(members[i%2]), members[(i+1)%2]
		target := memberIdentity(member)
		velocity := float64(10 - 20*(i%2))
		intent := "commit-" + strconv.Itoa(i)
		for j, row := range rows {
			moves[j].ID = intent
			if i == 0 {
				continue
			}
			state := row.State
			if err := state.ApplyKinematics(entity.Command{
				Target: row.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: velocity},
			}); err != nil {
				b.Fatal(err)
			}
			var err error
			rows[j], err = s.Commit(ctx, source, row, Update{State: state, Timers: row.Timers})
			if err != nil {
				b.Fatal(err)
			}
		}
		prepared, err := s.BeginTickHandoffBatch(ctx, source, TickHandoffBatch{
			TargetNode: target.Node, TargetCell: member.Cell, GeometryVersion: 1, Cutoff: cutoff, Step: time.Second, Moves: moves,
		})
		if err != nil || len(prepared.Included) != width {
			b.Fatalf("prepare: %d rows, %v", len(prepared.Included), err)
		}
		if _, err := s.AdvanceBatch(ctx, target, source, target, moves, TargetReady); err != nil {
			b.Fatal(err)
		}
		*transport = countedScanHTTP{}
		b.StartTimer()
		if fast {
			rows, err = s.CommitTickHandoffBatch(ctx, source, source, target, moves, prepared)
		} else {
			rows, err = s.AdvanceBatch(ctx, source, source, target, moves, Committed)
		}
		b.StopTimer()
		if err != nil || len(rows) != width || transport.ranges != 0 || transport.transactions != wantTxns {
			b.Fatalf("commit: %d rows, %d Txn, %d Range, %v", len(rows), transport.transactions, transport.ranges, err)
		}
		total.transactions += transport.transactions
		total.bytes += transport.bytes
		total.requestBytes += transport.requestBytes
	}
	b.ReportMetric(float64(total.transactions)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(total.bytes)/float64(b.N), "response_B/op")
	b.ReportMetric(float64(total.requestBytes)/float64(b.N), "request_B/op")
	finalX := float64(2 + 10*(b.N%2))
	for _, row := range rows {
		if row.Authority.Epoch != foundation.Epoch(b.N)+1 || row.Authority.Node != members[b.N%2].Node ||
			row.State.Position.X != finalX || row.Migration.Stage != Committed || len(row.Timers) != 1 ||
			row.Fencing != row.Migration.TargetFencing || !bytes.Equal(row.State.Components["private"].Data, component) {
			b.Fatalf("commit did not keep owner, fences, state or timer: %d", row.Authority.Entity)
		}
	}
}
