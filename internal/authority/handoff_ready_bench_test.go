package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkNativeTickHandoffReady(b *testing.B) {
	for _, size := range []struct{ width, private int }{{1, 32}, {1, 4096}, {MaxHandoffBatch, 32}} {
		for _, exact := range []bool{false, true} {
			name := "read-then-cas"
			if exact {
				name = "sealed-cas"
			}
			b.Run(fmt.Sprintf("width-%d/bytes-%d/%s", size.width, size.private, name), func(b *testing.B) {
				benchmarkNativeTickHandoffReady(b, size.width, size.private, exact)
			})
		}
	}
}

func benchmarkNativeTickHandoffReady(b *testing.B, width, private int, exact bool) {
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	s, transport, members := nativeHandoffStore(ctx, b)
	source, target := memberIdentity(members[0]), memberIdentity(members[1])
	worker := &Store{kv: s.kv, prefix: s.prefix}
	worker.EnableSealedReadyTopology()
	if _, err := worker.TopologyState(ctx); err != nil {
		b.Fatal(err)
	}
	request := TickHandoffBatch{
		TargetNode: target.Node, TargetCell: members[1].Cell, GeometryVersion: 1,
		Cutoff: time.Unix(10_000, 0).UTC(), Step: time.Second, CaptureReady: exact,
		Moves: make([]HandoffRef, width),
	}
	wire := mesh.MigrationBatchNotice{Source: source, Moves: make([]mesh.MigrationNotice, width)}
	reset := make([]authoritykv.Write, 0, 2*width)
	component := bytes.Repeat([]byte{6}, private)
	for i := range request.Moves {
		row, err := s.Create(ctx, source, entity.Spec{
			Kind: "mover", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 10},
			Components: map[string]entity.Component{"private": {Data: component}},
		})
		if err != nil {
			b.Fatal(err)
		}
		id := row.Authority.Entity
		timer := Timer{ID: "future", At: request.Cutoff.Add(time.Minute), Command: entity.Command{
			Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 4},
		}}
		row, err = s.Commit(ctx, source, row, Update{State: row.State, Timers: []Timer{timer}})
		if err != nil {
			b.Fatal(err)
		}
		request.Moves[i].Entity, wire.Moves[i].Entity = id, id
		encoded, err := json.Marshal(row)
		if err != nil {
			b.Fatal(err)
		}
		// Ready only adds target index membership. Restore the isolated
		// source row and remove that membership outside the timed sample.
		reset = append(reset, authoritykv.Write{Key: s.recordKey(id), Data: encoded},
			authoritykv.Write{Key: s.workKey(target.Node, id), Delete: true})
	}
	var total countedScanHTTP
	var peerBytes int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if i != 0 {
			if ok, err := s.kv.Transact(ctx, nil, reset); !ok || err != nil {
				b.Fatalf("reset native Ready fixture: %t, %v", ok, err)
			}
		}
		intent := "ready-" + strconv.Itoa(i)
		for j := range request.Moves {
			request.Moves[j].ID, wire.Moves[j].MigrationID = intent, intent
		}
		prepared, err := s.BeginTickHandoffBatch(ctx, source, request)
		if err != nil || len(prepared.Included) != width {
			b.Fatalf("prepare Ready fixture: %d rows, %v", len(prepared.Included), err)
		}
		var proof mesh.SealedReadyNotice
		if exact {
			payload, ok := prepared.SealedReady(wire)
			if !ok {
				b.Fatal("missing exact Ready proof")
			}
			data, err := json.Marshal(payload)
			if err != nil {
				b.Fatal(err)
			}
			peerBytes += int64(len(data))
			if err := json.Unmarshal(data, &proof); err != nil {
				b.Fatal(err)
			}
		} else {
			data, err := json.Marshal(wire)
			if err != nil {
				b.Fatal(err)
			}
			peerBytes += int64(len(data))
		}
		*transport = countedScanHTTP{}
		b.StartTimer()
		wantTxns := 2
		if exact {
			wantTxns = 1
			err = worker.ReadyTickHandoffBatch(ctx, members[1], proof)
		} else {
			_, err = worker.AdvanceBatch(ctx, target, source, target, request.Moves, TargetReady)
		}
		b.StopTimer()
		if err != nil || transport.ranges != 0 || transport.transactions != wantTxns {
			b.Fatalf("Ready applied with %d transactions, %d range requests, %v", transport.transactions, transport.ranges, err)
		}
		total.transactions += transport.transactions
		total.bytes += transport.bytes
		total.requestBytes += transport.requestBytes
	}
	for _, ref := range request.Moves {
		row, err := worker.Get(ctx, ref.Entity)
		if err != nil || row.Migration == nil || row.Migration.ID != ref.ID || row.Migration.Stage != TargetReady ||
			identity(row.Authority) != source || row.State.Position.X != 2 || row.Migration.Destination.Position.X != 12 ||
			len(row.Timers) != 1 || !sameTimers(row.Timers, row.Migration.Timers) || !bytes.Equal(row.State.Components["private"].Data, component) {
			b.Fatalf("native Ready changed source authority or sealed state: entity=%d, %v", ref.Entity, err)
		}
	}
	b.ReportMetric(float64(total.transactions)/float64(b.N), "txn_http/op")
	b.ReportMetric(float64(total.bytes)/float64(b.N), "response_B/op")
	b.ReportMetric(float64(total.requestBytes)/float64(b.N), "request_B/op")
	b.ReportMetric(float64(peerBytes)/float64(b.N), "peer_json_B/op")
}
