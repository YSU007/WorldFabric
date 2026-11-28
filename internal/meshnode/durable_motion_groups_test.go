package meshnode

import (
	"bytes"
	"context"
	"errors"
	"os"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type motionGroupTestKV struct {
	revisionedTickBackend
	submit func(context.Context, []authoritykv.Check, []authoritykv.Write) (bool, int64, error)
}

func (kv *motionGroupTestKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	if kv.submit != nil {
		return kv.submit(ctx, checks, writes)
	}
	return kv.revisionedTickBackend.TransactRevision(ctx, checks, writes)
}

func TestDurableMotionGroupsOverlapAndIsolateUnknownResult(t *testing.T) {
	testMotionGroupsOverlapAndIsolateUnknownResult(t, authoritykv.NewMemory(), mesh.DefaultDurableMotionBatchSize)
}

func TestDurableMotionGroupsNativeAppliedUnknown(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("set DWE_TEST_ETCD to an isolated native etcd")
	}
	store, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	testMotionGroupsOverlapAndIsolateUnknownResult(t, store, mesh.MaxDurableMotionBatchSize)
}

func testMotionGroupsOverlapAndIsolateUnknownResult(t *testing.T, backend revisionedTickBackend, size int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &motionGroupTestKV{revisionedTickBackend: backend}
	node := newTickFixtureWithWorkIndex(t, kv, true)
	node.config.DurableMotionParallelism = 2
	node.config.DurableMotionBatchSize = size
	initial := make([]authority.Record, size+1)
	for i := range initial {
		initial[i] = tickMover(t, node)
	}
	release := make(chan struct{})
	defer closeUnlessClosed(release)
	entered := make(chan struct{}, 1)
	acknowledged := make(chan struct{}, 1)
	var attempts atomic.Int32
	kv.submit = func(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
		attempts.Add(1)
		if len(writes) == size {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return false, 0, ctx.Err()
			}
			ok, _, err := kv.revisionedTickBackend.TransactRevision(ctx, checks, writes)
			if !ok || err != nil {
				return false, 0, errors.Join(authority.ErrConflict, err)
			}
			return false, 0, errors.Join(authoritykv.ErrResultUnknown, authoritykv.ErrTransactionLimit)
		}
		ok, rev, err := kv.revisionedTickBackend.TransactRevision(ctx, checks, writes)
		if len(writes) == 1 && ok && err == nil {
			select {
			case acknowledged <- struct{}{}:
			default:
			}
		}
		return ok, rev, err
	}
	done := make(chan error, 1)
	go func() { done <- node.durableTick(ctx, tickCombined) }()
	for _, signal := range []<-chan struct{}{entered, acknowledged} {
		select {
		case <-signal:
		case <-ctx.Done():
			t.Fatal("two disjoint motion groups did not overlap")
		}
	}
	if node.motionMu.TryRLock() {
		node.motionMu.RUnlock()
		t.Fatal("motion barrier released before both groups joined")
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, authoritykv.ErrResultUnknown) || errors.Is(err, authority.ErrMotionLimit) {
			t.Fatalf("lost acknowledgement changed error semantics: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("ambiguous group was replayed: %d write attempts", got)
	}
	observed := &node.load.motionBatches
	if observed.parallelWaves.Load() != 1 || observed.acknowledged.Load() != 1 ||
		observed.rows.Load() != 1 || observed.unknown.Load() != 1 || observed.splits.Load() != 0 {
		t.Fatal("the overlapping sibling must be counted as acknowledged and the applied batch as unknown")
	}
	for i, row := range initial {
		got := readTickMover(t, node, row.Authority.Entity)
		published := node.known[row.Authority.Entity]
		if got.Authority != row.Authority || got.Fencing != row.Fencing || got.State.Version != row.State.Version+1 ||
			got.State.Position.X != .001 ||
			(i < size && published.revision >= got.Revision) ||
			(i == size && published.revision != got.Revision) {
			t.Fatalf("unexpected canonical or projected group result for row %d: canonical=%+v projection=%+v", i, got, published)
		}
	}
}

func TestDurableMotionGroupsJoinOnCancelAndBoundToWave(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	deadline, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	kv := &motionGroupTestKV{revisionedTickBackend: authoritykv.NewMemory()}
	node := newTickFixtureWithWorkIndex(t, kv, true)
	node.config.DurableMotionParallelism = 2
	for range 2*node.config.MotionBatchSize() + 1 {
		tickMover(t, node)
	}
	release := make(chan struct{})
	defer closeUnlessClosed(release)
	started := make(chan struct{}, 3)
	canceled := make(chan struct{}, 3)
	var attempts atomic.Int32
	kv.submit = func(ctx context.Context, _ []authoritykv.Check, _ []authoritykv.Write) (bool, int64, error) {
		attempt := attempts.Add(1)
		started <- struct{}{}
		<-ctx.Done()
		canceled <- struct{}{}
		<-release
		err := ctx.Err()
		if attempt == 1 {
			err = errors.Join(err, authoritykv.ErrResultUnknown)
		}
		return false, 0, err
	}
	type outcome struct {
		sample *motionTick
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		sample, err := node.sampleAndMove(ctx, tickCombined)
		done <- outcome{sample, err}
	}()
	waitForTwo := func(events <-chan struct{}) {
		t.Helper()
		for range node.config.DurableMotionParallelism {
			select {
			case <-events:
			case <-deadline.Done():
				t.Fatal("motion wave did not advance")
			}
		}
	}
	waitForTwo(started)
	cancel()
	waitForTwo(canceled)
	if node.motionMu.TryRLock() {
		node.motionMu.RUnlock()
		t.Fatal("motion barrier released while canceled writes were still draining")
	}
	close(release)
	select {
	case got := <-done:
		if got.sample != nil || !errors.Is(got.err, context.Canceled) || !errors.Is(got.err, authoritykv.ErrResultUnknown) {
			t.Fatalf("canceled tick returned %+v", got)
		}
	case <-deadline.Done():
		t.Fatal(deadline.Err())
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("canceled sample submitted a queued group: %d write attempts", got)
	}
}

func TestDurableMotionGroupsPreserveScalarFallbackAndTimerOrder(t *testing.T) {
	ctx := context.Background()
	node := newTickFixtureWithWorkIndex(t, authoritykv.NewMemory(), true)
	node.config.DurableMotionParallelism = 2
	body := bytes.Repeat([]byte{'x'}, entity.MaxComponentBytes)
	bigMover := func() foundation.EntityID {
		t.Helper()
		components := make(map[string]entity.Component)
		for i := range 10 {
			components[strconv.Itoa(i)] = entity.Component{Data: body}
		}
		row, err := node.store.Create(ctx, node.identity(), entity.Spec{
			Kind: "mover", Velocity: foundation.Vec2{X: 1}, Components: components,
		})
		if err != nil {
			t.Fatal(err)
		}
		return row.Authority.Entity
	}
	dueMover := func() foundation.EntityID {
		t.Helper()
		row := tickMover(t, node)
		timer := authority.Timer{ID: "due", At: time.Now().Add(-time.Minute), Command: entity.Command{
			Target: row.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 5},
		}}
		if _, err := node.store.Commit(ctx, node.identity(), row, authority.Update{State: row.State, Timers: []authority.Timer{timer}}); err != nil {
			t.Fatal(err)
		}
		return row.Authority.Entity
	}
	firstBig, firstDue := bigMover(), dueMover()
	for range node.config.MotionBatchSize() - 1 {
		tickMover(t, node)
	}
	midDue := dueMover()
	secondBig, secondDue := bigMover(), dueMover()
	for range node.config.MotionBatchSize() - 1 {
		tickMover(t, node)
	}
	lastDue := dueMover()
	sample, err := node.sampleAndMove(ctx, tickCombined)
	if err != nil || sample == nil {
		t.Fatalf("failed motion wave: %v", err)
	}
	want := []foundation.EntityID{firstDue, firstBig, midDue, secondDue, secondBig, lastDue}
	got := make([]foundation.EntityID, 0, len(sample.jobs))
	for _, index := range sample.jobs {
		got = append(got, sample.records[index].Authority.Entity)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("scalar fallback order is %v, want %v", got, want)
	}
	for _, id := range []foundation.EntityID{firstDue, midDue, secondDue, lastDue} {
		row := readTickMover(t, node, id)
		if row.State.Position.X != 0 || len(row.Timers) != 1 {
			t.Fatalf("due timer's mover entered a fast group before its timer: %+v", row)
		}
	}
	if _, err := node.runTickJobs(ctx, sample.records, sample.jobs, sample.now, tickCombined); err != nil {
		t.Fatal(err)
	}
	for _, id := range []foundation.EntityID{firstDue, midDue, secondDue, lastDue} {
		row := readTickMover(t, node, id)
		if row.State.Position.X != 5.001 || len(row.Timers) != 0 {
			t.Fatalf("timer did not finish before slow motion: %+v", row)
		}
	}
	for _, id := range []foundation.EntityID{firstBig, secondBig} {
		row := readTickMover(t, node, id)
		if row.State.Position.X != .001 || row.State.Version != 2 {
			t.Fatalf("large mover did not use exactly one scalar step: position=%+v version=%d", row.State.Position, row.State.Version)
		}
	}
}
