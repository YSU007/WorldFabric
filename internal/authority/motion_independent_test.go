package authority

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type independentMotionFixture struct {
	*authoritykv.Memory
	rowCalls, flatCalls int
	reply               func(context.Context, [2]authoritykv.Check, []authoritykv.RowCAS) (authoritykv.RowCASResult, error)
	lastFences          [2]authoritykv.Check
	lastRows            []authoritykv.RowCAS
}

func (m *independentMotionFixture) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	m.flatCalls++
	return m.Memory.TransactRevision(ctx, checks, writes)
}

func (m *independentMotionFixture) CompareAndPutRows(ctx context.Context, fences [2]authoritykv.Check, rows []authoritykv.RowCAS) (authoritykv.RowCASResult, error) {
	m.rowCalls++
	m.lastFences, m.lastRows = fences, rows
	if m.reply != nil {
		return m.reply(ctx, fences, rows)
	}
	return m.settleRows(ctx, fences, rows)
}

// The fixture has no concurrent writers between its snapshot and commit.
// The original storage CAS still verifies the chosen revisions together.
func (m *independentMotionFixture) settleRows(ctx context.Context, fences [2]authoritykv.Check, rows []authoritykv.RowCAS) (authoritykv.RowCASResult, error) {
	keys := []string{fences[0].Key, fences[1].Key}
	for _, row := range rows {
		keys = append(keys, row.Key)
	}
	values, err := m.Memory.GetMany(ctx, keys)
	if err != nil {
		return authoritykv.RowCASResult{}, err
	}
	revisions := make(map[string]int64, len(values))
	for _, value := range values {
		revisions[value.Key] = value.Revision
	}
	if revisions[fences[0].Key] != fences[0].Revision || revisions[fences[1].Key] != fences[1].Revision {
		return authoritykv.RowCASResult{}, nil
	}
	ack := authoritykv.RowCASResult{FencesMatched: true, Applied: make([]bool, len(rows))}
	checks := append([]authoritykv.Check{}, fences[:]...)
	var writes []authoritykv.Write
	for i, row := range rows {
		if revisions[row.Key] != row.Revision {
			continue
		}
		ack.Applied[i] = true
		checks = append(checks, authoritykv.Check{Key: row.Key, Revision: row.Revision})
		writes = append(writes, authoritykv.Write{Key: row.Key, Data: row.Data})
	}
	if len(writes) == 0 {
		return ack, nil
	}
	ok, revision, err := m.Memory.TransactRevision(ctx, checks, writes)
	if err != nil || !ok {
		return authoritykv.RowCASResult{}, errors.Join(authoritykv.ErrResultUnknown, err)
	}
	ack.Revision = revision
	return ack, nil
}

func TestIndependentMotionCommitsOneFencedSubset(t *testing.T) {
	ctx := context.Background()
	kv := &independentMotionFixture{Memory: authoritykv.NewMemory()}
	store, source, _ := setupTopology(t, kv)
	first := createMover(t, store, source, 2)
	stale := createMover(t, store, source, 4)
	last := createMover(t, store, source, 6)
	now := time.Unix(1_789_000_000, 0).UTC()
	timer := Timer{ID: "future", At: now.Add(time.Hour), Command: entity.Command{
		Target: first.Authority.Entity, Kind: entity.SetVelocity,
	}}
	receipt := commandKey("prior", "prior command")
	first, err := store.Commit(ctx, source, first, Update{State: first.State, Timers: []Timer{timer}, Key: &receipt})
	if err != nil {
		t.Fatal(err)
	}
	writer, rows := motionRows(t, store, source)
	if !store.SupportsIndependentMotion() || len(rows) != 3 {
		t.Fatalf("invalid row CAS fixture: supports=%t rows=%d", store.SupportsIndependentMotion(), len(rows))
	}
	for _, test := range []struct {
		rows   []Record
		cutoff time.Time
	}{
		{rows, timer.At},
		{[]Record{rows[2], rows[2]}, now},
	} {
		if result, err := writer.CommitIndependent(ctx, test.rows, test.cutoff, time.Second); !errors.Is(err, ErrMotionRecord) ||
			result.UsedRowCAS || kv.rowCalls != 0 {
			t.Fatalf("ineligible plan reached row CAS: %+v, %v", result, err)
		}
	}
	stale.State.Velocity.X = -1
	stale.State.Version++
	stale, err = store.Commit(ctx, source, stale, Update{State: stale.State, Timers: stale.Timers})
	if err != nil {
		t.Fatal(err)
	}
	kv.flatCalls = 0
	// The writer must prepare from the private sampled state.
	rows[0].State.Components["private"].Data[0] = 'X'
	rows[0].Timers[0].At = now
	result, err := writer.CommitIndependent(ctx, rows, now, time.Second)
	if err != nil || !result.UsedRowCAS || result.Readback || !slices.Equal(result.Applied, []bool{true, false, true}) ||
		len(result.Records) != len(rows) || kv.rowCalls != 1 || kv.flatCalls != 0 {
		t.Fatalf("subset result=%+v err=%v row calls=%d flat calls=%d", result, err, kv.rowCalls, kv.flatCalls)
	}
	revision := result.Records[0].Revision
	if revision <= stale.Revision || revision != result.Records[2].Revision || !reflect.DeepEqual(result.Records[1], Record{}) {
		t.Fatalf("inconsistent confirmed subset at revision %d", revision)
	}
	if kv.lastFences != ([2]authoritykv.Check{writer.memberCheck, writer.topologyCheck}) || len(kv.lastRows) != len(rows) {
		t.Fatal("backend did not observe exact shared fences")
	}
	for i, row := range kv.lastRows {
		if row.Key != store.recordKey(rows[i].Authority.Entity) || row.Revision != rows[i].Revision {
			t.Fatalf("backend received a wrong canonical revision for input %d: %+v", i, row)
		}
	}
	for i, previous := range []Record{first, stale, last} {
		current := storedRecord(t, store, previous.Authority.Entity)
		if i == 1 {
			if !reflect.DeepEqual(current, stale) {
				t.Fatalf("independent motion wrote the stale position or velocity: %+v", current)
			}
			continue
		}
		if !reflect.DeepEqual(current, result.Records[i]) || current.State.Position.X != previous.State.Position.X+1 ||
			current.Authority != previous.Authority || current.Fencing != previous.Fencing ||
			current.State.Version != previous.State.Version+1 || !reflect.DeepEqual(current.Timers, previous.Timers) ||
			!reflect.DeepEqual(current.State.Components, previous.State.Components) {
			t.Fatalf("independent acknowledgement differs from canonical motion: %+v", current)
		}
	}
	if found, err := store.LookupReceipt(ctx, first.Authority.Entity, receipt); err != nil || !found {
		t.Fatalf("prior receipt lost: found=%t err=%v", found, err)
	}
	skipped, err := writer.CommitIndependent(ctx, rows, now, time.Second)
	if err != nil || !skipped.UsedRowCAS || skipped.Readback || !slices.Equal(skipped.Applied, []bool{false, false, false}) ||
		!reflect.DeepEqual(skipped.Records, make([]Record, len(rows))) || kv.rowCalls != 2 || kv.flatCalls != 0 {
		t.Fatalf("old-tick retry did not skip all rows: %+v, %v", skipped, err)
	}
}

func TestIndependentMotionKeepsFenceAndUnknownOutcomesSeparate(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"member", "topology", "lost", "partial", "contradictory rejection", "malformed fence", "nonadvancing", "revision without rows"} {
		t.Run(mode, func(t *testing.T) {
			kv := &independentMotionFixture{Memory: authoritykv.NewMemory()}
			store, source, _ := setupTopology(t, kv)
			start := createMover(t, store, source, 2)
			writer, rows := motionRows(t, store, source)
			var want error = authoritykv.ErrResultUnknown
			switch mode {
			case "member":
				if err := store.Attach(ctx, testMember("one", "west", "new-incarnation")); err != nil {
					t.Fatal(err)
				}
				want = ErrMotionFence
			case "topology":
				if _, err := store.ApplyTopology(ctx, mesh.TopologyPlan{
					ID: "shrink", ExpectedVersion: 1, Assignments: topologyAssignments(8, source.Node),
				}); err != nil {
					t.Fatal(err)
				}
				want = ErrMotionFence
			default:
				kv.reply = func(ctx context.Context, fences [2]authoritykv.Check, rows []authoritykv.RowCAS) (authoritykv.RowCASResult, error) {
					switch mode {
					case "lost":
						committed, err := kv.settleRows(ctx, fences, rows)
						if err != nil || len(committed.Applied) != 1 || !committed.Applied[0] {
							t.Fatalf("fixture failed to apply before ACK loss: %+v %v", committed, err)
						}
						return authoritykv.RowCASResult{}, errors.Join(authoritykv.ErrResultUnknown, authoritykv.ErrTransactionLimit)
					case "partial":
						return authoritykv.RowCASResult{FencesMatched: true, Revision: start.Revision + 1}, nil
					case "contradictory rejection":
						return authoritykv.RowCASResult{FencesMatched: true, Applied: []bool{true}}, authoritykv.ErrTransactionLimit
					case "malformed fence":
						return authoritykv.RowCASResult{Applied: []bool{true}}, nil
					case "revision without rows":
						return authoritykv.RowCASResult{FencesMatched: true, Applied: []bool{false}, Revision: start.Revision + 1}, nil
					default:
						return authoritykv.RowCASResult{FencesMatched: true, Applied: []bool{true}, Revision: start.Revision}, nil
					}
				}
			}
			kv.flatCalls = 0
			result, err := writer.CommitIndependent(ctx, rows, time.Now(), time.Second)
			if !errors.Is(err, want) || (want == ErrMotionFence && !errors.Is(err, ErrFenced)) ||
				!result.UsedRowCAS || result.Readback || result.Applied != nil || result.Records != nil ||
				kv.rowCalls != 1 || kv.flatCalls != 0 {
				t.Fatalf("result=%+v err=%v row calls=%d flat calls=%d", result, err, kv.rowCalls, kv.flatCalls)
			}
			state := storedRecord(t, store, start.Authority.Entity).State
			wantX := start.State.Position.X
			if mode == "lost" {
				wantX++
			}
			if state.Position.X != wantX {
				t.Fatalf("unconfirmed or fenced rows retried: position=%v want=%v", state.Position.X, wantX)
			}
		})
	}
}

func TestIndependentMotionUsesFlatPathForIneligibleRecords(t *testing.T) {
	for _, mode := range []string{"edge marker", "edge with timer", "known backend limit", "no capability", "legacy readback"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			kv := &independentMotionFixture{Memory: authoritykv.NewMemory()}
			var backend authoritykv.Store = kv
			if mode == "no capability" {
				backend = kv.Memory
			} else if mode == "legacy readback" {
				backend = struct{ authoritykv.Store }{kv.Memory}
			}
			if mode == "known backend limit" {
				kv.reply = func(context.Context, [2]authoritykv.Check, []authoritykv.RowCAS) (authoritykv.RowCASResult, error) {
					return authoritykv.RowCASResult{}, authoritykv.ErrTransactionLimit
				}
			}
			store, source, target := setupTopology(t, backend)
			if store.SupportsIndependentMotion() != (backend == kv) {
				t.Fatal("row CAS capability disagrees with the actual backend")
			}
			now := time.Now().UTC()
			actor, position := source, 2.0
			edge := mode == "edge marker" || mode == "edge with timer"
			if edge {
				actor, position = target, 19.5
			}
			start := createMover(t, store, actor, position)
			if mode == "edge with timer" {
				timer := Timer{ID: "future", At: now.Add(time.Hour), Command: entity.Command{Target: start.Authority.Entity, Kind: entity.SetVelocity}}
				var err error
				start, err = store.Commit(ctx, actor, start, Update{State: start.State, Timers: []Timer{timer}})
				if err != nil {
					t.Fatal(err)
				}
			}
			writer, rows := motionRows(t, store, actor)
			kv.flatCalls = 0
			result, err := writer.CommitIndependent(ctx, rows, now, time.Second)
			if err != nil || result.UsedRowCAS || result.Readback != (mode == "legacy readback") ||
				len(result.Records) != 1 || !slices.Equal(result.Applied, []bool{true}) {
				t.Fatalf("fallback result=%+v err=%v", result, err)
			}
			var wantRowCalls int
			if mode == "known backend limit" {
				wantRowCalls = 1
			}
			if kv.rowCalls != wantRowCalls || (backend == kv && kv.flatCalls != 1) {
				t.Fatalf("fallback row calls=%d flat calls=%d", kv.rowCalls, kv.flatCalls)
			}
			current := storedRecord(t, store, start.Authority.Entity)
			if !reflect.DeepEqual(current, result.Records[0]) || current.Revision <= start.Revision {
				t.Fatalf("fallback result differs from storage: %+v", current)
			}
			if edge && (current.State.Velocity != (foundation.Vec2{}) || current.State.Position != start.State.Position ||
				current.State.ViewVersion != start.State.ViewVersion || !reflect.DeepEqual(current.Timers, start.Timers)) {
				t.Fatalf("edge fallback altered motion semantics: %+v", current)
			}
			if !edge && current.State.Position.X != start.State.Position.X+1 {
				t.Fatalf("flat fallback missed or repeated the captured step: %+v", current)
			}
			if mode == "edge marker" {
				marker, found, err := kv.Get(ctx, store.workKey(actor.Node, start.Authority.Entity))
				if err != nil || !found || marker.Revision != current.Revision || !slices.Equal(marker.Data, workIndexV1) {
					t.Fatalf("edge stop did not atomically refresh the work marker: %+v err=%v", marker, err)
				}
			}
			if mode == "known backend limit" {
				value, found, err := kv.Get(ctx, store.recordKey(start.Authority.Entity))
				if err != nil || !found || !slices.Equal(value.Data, kv.lastRows[0].Data) {
					t.Fatalf("size fallback did not write the same prepared record bytes: %v", err)
				}
			}
		})
	}
}
