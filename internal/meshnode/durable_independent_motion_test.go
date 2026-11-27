package meshnode

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

type controlledIndependentMotion struct {
	*authoritykv.Memory
	started chan [2]authoritykv.Check
	release chan struct{}
	calls   atomic.Uint64
}

func (kv *controlledIndependentMotion) CompareAndPutRows(ctx context.Context, fences [2]authoritykv.Check, rows []authoritykv.RowCAS) (authoritykv.RowCASResult, error) {
	if kv.calls.Add(1) == 1 {
		kv.started <- fences
		select {
		case <-kv.release:
		case <-ctx.Done():
			return authoritykv.RowCASResult{}, ctx.Err()
		}
	}
	keys := make([]string, 0, len(rows)+len(fences))
	for _, check := range fences {
		keys = append(keys, check.Key)
	}
	for _, row := range rows {
		keys = append(keys, row.Key)
	}
	values, err := kv.GetMany(ctx, keys)
	if err != nil {
		return authoritykv.RowCASResult{}, err
	}
	revisions := make(map[string]int64, len(values))
	for _, value := range values {
		revisions[value.Key] = value.Revision
	}
	for _, fence := range fences {
		if revisions[fence.Key] != fence.Revision {
			return authoritykv.RowCASResult{}, nil
		}
	}

	result := authoritykv.RowCASResult{FencesMatched: true, Applied: make([]bool, len(rows))}
	checks := append(make([]authoritykv.Check, 0, len(keys)), fences[:]...)
	writes := make([]authoritykv.Write, 0, len(rows))
	for i, row := range rows {
		revision := revisions[row.Key]
		checks = append(checks, authoritykv.Check{Key: row.Key, Revision: revision})
		if revision == row.Revision {
			result.Applied[i] = true
			writes = append(writes, authoritykv.Write{Key: row.Key, Data: row.Data})
		}
	}
	if len(writes) == 0 {
		return result, nil
	}
	ok, revision, err := kv.TransactRevision(ctx, checks, writes)
	if err != nil || !ok {
		return authoritykv.RowCASResult{}, errors.Join(authoritykv.ErrResultUnknown, err)
	}
	result.Revision = revision
	return result, nil
}

func startIndependentMotionTest(t *testing.T, ctx context.Context) (*Node, *controlledIndependentMotion, authority.Record, authority.Record) {
	t.Helper()
	kv := &controlledIndependentMotion{
		Memory:  authoritykv.NewMemory(),
		started: make(chan [2]authoritykv.Check, 1),
		release: make(chan struct{}),
	}
	node := newTickFixture(t, kv)
	node.config.TickInterval = time.Second
	node.config.DurableMotionRowCAS = true
	node.config.ConcurrentMotionInput = true
	spawn := func(x float64) authority.Record {
		row, err := node.store.Create(ctx, node.identity(), entity.Spec{
			Kind: "mover", Position: foundation.Vec2{X: x}, Velocity: foundation.Vec2{X: 1},
			Components: map[string]entity.Component{"health": {Public: true, Data: []byte("1")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	return node, kv, spawn(10), spawn(20)
}

func TestIndependentMotionConcurrentVelocityPreservesCutoffAndReceipt(t *testing.T) {
	for _, guarded := range []bool{false, true} {
		name := "ordinary"
		if guarded {
			name = "guarded"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			node, kv, mover, neighbor := startIndependentMotionTest(t, ctx)
			tick := make(chan error, 1)
			go func() { tick <- node.tick(ctx) }()
			select {
			case <-kv.started:
			case <-ctx.Done():
				t.Fatal("motion transaction was not reached")
			}
			command := entity.Command{Target: mover.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -1}}
			key, err := operationKey("command:", "concurrent-velocity", command)
			if err != nil {
				t.Fatal(err)
			}
			var condition *entity.PublicUintCondition
			if guarded {
				condition = &entity.PublicUintCondition{Kind: "mover", Key: "health", NonZero: true}
			}
			input := make(chan error, 1)
			go func() {
				_, err := node.commandVelocityLocal(ctx, command, *key, nil, condition)
				input <- err
			}()
			select {
			case err := <-input:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("unversioned velocity did not commit during the motion transaction")
			}
			close(kv.release)
			if err := <-tick; !errors.Is(err, authority.ErrConflict) {
				t.Fatalf("Tick returned %v for a skipped row", err)
			}
			confirmed := readTickMover(t, node, mover.Authority.Entity)
			advanced := readTickMover(t, node, neighbor.Authority.Entity)
			if confirmed.State.Position.X != 10 || confirmed.State.Velocity.X != -1 || confirmed.Authority != mover.Authority ||
				node.known[mover.Authority.Entity].revision != confirmed.Revision || advanced.State.Position.X != 21 {
				t.Fatalf("changed row was reintegrated or neighbor did not advance: mover=%+v neighbor=%+v", confirmed, advanced)
			}
			if kv.calls.Load() != 1 || node.load.motionBatches.rowCASSkipped.Load() != 1 || node.load.motionBatches.rows.Load() != 1 {
				t.Fatal("partial commit was retried or counted as a full write")
			}
			if _, err := node.commandVelocityLocal(ctx, command, *key, nil, condition); err != nil {
				t.Fatal(err)
			}
			if replay := readTickMover(t, node, mover.Authority.Entity); replay.Revision != confirmed.Revision {
				t.Fatal("same operation advanced the canonical revision")
			}
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			if next := readTickMover(t, node, mover.Authority.Entity); next.State.Position.X != 9 {
				t.Fatalf("next Tick did not use the acknowledged velocity: %+v", next)
			}
		})
	}
}

func TestIndependentMotionRejectsProjectionAfterOuterFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	node, kv, a, b := startIndependentMotionTest(t, ctx)
	tick := make(chan error, 1)
	go func() { tick <- node.tick(ctx) }()
	var fences [2]authoritykv.Check
	select {
	case fences = <-kv.started:
	case <-ctx.Done():
		t.Fatal("motion transaction was not reached")
	}
	topology, found, err := kv.Get(ctx, fences[1].Key)
	if err != nil || !found || topology.Revision != fences[1].Revision {
		t.Fatalf("could not replace the sampled topology revision: %v", err)
	}
	ok, _, err := kv.TransactRevision(ctx, fences[1:], []authoritykv.Write{{Key: topology.Key, Data: topology.Data}})
	if err != nil || !ok {
		t.Fatalf("update topology storage fence: %v", err)
	}
	close(kv.release)
	if err := <-tick; !errors.Is(err, authority.ErrMotionFence) {
		t.Fatalf("expected outer motion fence failure, got %v", err)
	}
	if node.projectedTopology.Load() != 0 || len(node.known) != 0 || node.load.motionBatches.rowCASFence.Load() != 1 {
		t.Fatal("an invalidated motion sample was published")
	}
	for _, row := range []authority.Record{a, b} {
		if stored := readTickMover(t, node, row.Authority.Entity); stored.Revision != row.Revision {
			t.Fatal("motion wrote after the shared topology fence changed")
		}
	}
}
