package authority

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

// This probe runs the released authority operations. It measures a possible
// encoding of their actual record values without changing the stored data.
type mmoEncodingProbe struct {
	*authoritykv.Memory
	prefix             string
	read, put, compare mmoEncodingBytes
}

type mmoEncodingBytes struct {
	count, recordCount    int
	before, after         int
	wireBefore, wireAfter int
}

func (counts *mmoEncodingBytes) add(prefix, key string, raw []byte) {
	counts.count++
	candidate := raw
	if strings.HasPrefix(key, prefix) {
		counts.recordCount++
		candidate = estimateCompactMMORecord(raw)
	}
	counts.before += len(raw)
	counts.after += len(candidate)
	counts.wireBefore += base64.StdEncoding.EncodedLen(len(raw))
	counts.wireAfter += base64.StdEncoding.EncodedLen(len(candidate))
}

func (kv *mmoEncodingProbe) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	values, err := kv.Memory.GetMany(ctx, keys)
	for _, value := range values {
		kv.read.add(kv.prefix, value.Key, value.Data)
	}
	return values, err
}

func (kv *mmoEncodingProbe) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	return kv.TransactValueRevision(ctx, checks, nil, writes)
}

func (kv *mmoEncodingProbe) TransactValueRevision(ctx context.Context, checks []authoritykv.Check,
	values []authoritykv.ValueCheck, writes []authoritykv.Write,
) (bool, int64, error) {
	for _, write := range writes {
		if !write.Delete {
			kv.put.add(kv.prefix, write.Key, write.Data)
		}
	}
	for _, value := range values {
		kv.compare.add(kv.prefix, value.Key, value.Data)
	}
	return kv.Memory.TransactValueRevision(ctx, checks, values, writes)
}

func estimateCompactMMORecord(raw []byte) []byte {
	// Reserve one format byte, a codec version and the decoded length.
	out := bytes.NewBuffer([]byte{0x1f, 1, 0, 0, 0, 0})
	writer, _ := flate.NewWriter(out, flate.BestSpeed)
	_, _ = writer.Write(raw)
	_ = writer.Close()
	if out.Len() >= len(raw) {
		return raw
	}
	return out.Bytes()
}

func TestMMOAuthorityRecordEncodingEstimate(t *testing.T) {
	ctx := context.Background()
	kv := &mmoEncodingProbe{Memory: authoritykv.NewMemory()}
	store, err := New(kv, Namespace("capacity", "overworld"))
	if err != nil {
		t.Fatal(err)
	}
	kv.prefix = store.prefix + "records/"
	token := func(label string) string {
		value := sha256.Sum256([]byte(label))
		return fmt.Sprintf("%x", value[:16])
	}
	west := testMember("node-1", "cell-1", token("west-incarnation"))
	east := testMember("node-2", "cell-2", token("east-incarnation"))
	assignments := make([]mesh.Assignment, 4)
	for i := range assignments {
		name := fmt.Sprintf("node-%d", i)
		cell := fmt.Sprintf("cell-%d", i)
		bounds := foundation.Bounds{
			Min: foundation.Vec2{X: float64(1024 * i)},
			Max: foundation.Vec2{X: float64(1024 * (i + 1)), Y: 4096},
		}
		assignments[i] = mesh.Assignment{Node: foundation.NodeID(name), Cell: foundation.CellID(cell), Bounds: bounds}
	}
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	world := foundation.Bounds{Max: foundation.Vec2{X: 4096, Y: 4096}}
	if _, err := store.EnsureTopology(ctx, world, assignments); err != nil {
		t.Fatal(err)
	}
	const movers = 4
	var entries []HandoffRef
	for i := range movers {
		record, err := store.Create(ctx, memberIdentity(west), entity.Spec{
			Kind:     mmo.KindPlayer,
			Position: foundation.Vec2{X: 2048 - .2, Y: 2048 + float64(i-2)*.3375},
			Velocity: foundation.Vec2{X: 8},
			Components: map[string]entity.Component{
				mmo.NameKey:   {Public: true, Data: []byte(fmt.Sprintf("bot-%d", 208+i*3))},
				mmo.HealthKey: {Public: true, Data: []byte("100")},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, HandoffRef{Entity: record.Authority.Entity, ID: token(fmt.Sprintf("migration-%d", i))})
	}
	report := func(stage string) {
		t.Helper()
		canonical := mmoEncodingBytes{}
		for _, entry := range entries {
			value, found, err := kv.Get(ctx, store.recordKey(entry.Entity))
			if err != nil || !found {
				t.Fatalf("read durable record: %t %v", found, err)
			}
			canonical.add(kv.prefix, value.Key, value.Data)
			candidate := estimateCompactMMORecord(value.Data)
			if len(candidate) != len(value.Data) {
				reader := flate.NewReader(bytes.NewReader(candidate[6:]))
				decoded, err := io.ReadAll(io.LimitReader(reader, int64(len(value.Data)+1)))
				closeErr := reader.Close()
				if err != nil || closeErr != nil || !bytes.Equal(decoded, value.Data) {
					t.Fatalf("lossy estimate: %v %v", err, closeErr)
				}
			}
		}
		t.Logf("%s canonical rows=%d rows_B=%d->%d read=%+v put=%+v value_cmp=%+v",
			stage, canonical.count, canonical.before, canonical.after, kv.read, kv.put, kv.compare)
		kv.read, kv.put, kv.compare = mmoEncodingBytes{}, mmoEncodingBytes{}, mmoEncodingBytes{}
	}
	report("Spawn")
	before, err := store.BeginTickHandoffBatch(ctx, memberIdentity(west), TickHandoffBatch{
		TargetNode: east.Node, TargetCell: east.Cell, GeometryVersion: 1,
		Cutoff: time.Now(), Step: 50 * time.Millisecond, Moves: entries,
	})
	if err != nil || len(before.Included) != movers {
		t.Fatalf("Prepare: %+v %v", before, err)
	}
	report("Prepare")
	if err := store.MarkHandoffBatchReady(ctx, memberIdentity(east), memberIdentity(west), entries); err != nil {
		t.Fatal(err)
	}
	report("Ready")
	committed, err := store.CommitTickHandoffBatch(ctx, memberIdentity(west), memberIdentity(west), memberIdentity(east), entries, before)
	if err != nil || len(committed) != movers || kv.compare.count != movers {
		t.Fatalf("Commit did not compare the exact Ready rows: %v %v", committed, err)
	}
	report("Commit")
	rows, err := store.ListTick(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := store.PrepareMotion(ctx, memberIdentity(east))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Commit(ctx, rows, time.Now(), 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	report("Motion-after-crossing")
}
