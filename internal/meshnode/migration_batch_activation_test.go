package meshnode

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

type gatedBatchActivation struct {
	base    http.RoundTripper
	started chan struct{}
	release <-chan struct{}
	drop    bool
}

func (g gatedBatchActivation) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Path != activateBatchPath {
		return g.base.RoundTrip(request)
	}
	if g.started != nil {
		g.started <- struct{}{}
	}
	if g.release != nil {
		select {
		case <-g.release:
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
	}
	if g.drop {
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("activation dropped"))}, nil
	}
	return g.base.RoundTrip(request)
}

func holdBatchActivation(n *Node, started chan struct{}, release <-chan struct{}, drop bool) {
	client := *n.http
	client.Transport = gatedBatchActivation{base: client.Transport, started: started, release: release, drop: drop}
	n.http = &client
}

func TestParallelActivationOverlapsSecondCohortAndPreservesPublicationBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const cohort = authority.MaxHandoffBatch + 1
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, cohort)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.ParallelActivation = true
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	holdBatchActivation(source, started, release, false)

	// A read-only target activation may publish despite blocked target Tick.
	target.motionMu.Lock()
	defer target.motionMu.Unlock()
	done := make(chan error, 1)
	go func() { done <- fixture.tick(ctx, 0) }()
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("the single slow-job worker did not reach a second committed cohort while the first Activate was blocked")
		}
	}

	for _, id := range fixture.ids {
		row, err := source.store.Get(ctx, id)
		if err != nil || !target.owns(row) || row.Migration == nil || row.Migration.Stage != authority.Committed {
			t.Fatalf("activation attempted before confirmed commit of entity %d: %v", id, err)
		}
	}
	if count := len(source.localReplicas(fixture.bounds[0])); count != cohort {
		t.Fatalf("source withdrew pending projections: %d remaining of %d", count, cohort)
	}
	if count := len(target.localReplicas(fixture.bounds[1])); count != 0 {
		t.Fatalf("target published %d delayed entities early", count)
	}
	select {
	case err := <-done:
		t.Fatalf("source crossed its publication barrier early: %v", err)
	default:
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if visible, stale := len(target.localReplicas(fixture.bounds[1])), len(source.localReplicas(fixture.bounds[0])); visible != cohort || stale != 0 {
		t.Fatalf("after the source Tick: target=%d source=%d", visible, stale)
	}
}

func TestParallelActivationLostHintUsesTargetRegularTick(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.ParallelActivation = true
	started := make(chan struct{}, 1)
	holdBatchActivation(source, started, nil, true)
	if err := fixture.tick(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if len(started) != 1 {
		t.Fatal("test did not drop one Activate")
	}
	activation := &source.load.handoffBatchStages[handoffBatchActivate]
	if failed := activation.failures[len(tickFailureCauses)-1].Load(); failed != 1 || source.load.handoffFailures.Load() != 0 {
		t.Fatalf("notification failure=%d, authority failures=%d", failed, source.load.handoffFailures.Load())
	}
	before := fixture.before[0]
	committed, err := source.store.Get(ctx, before.Authority.Entity)
	if err != nil || !target.owns(committed) || committed.Fencing == before.Fencing ||
		committed.State.ViewVersion != before.State.ViewVersion+1 || committed.State.Position.X != 1 {
		t.Fatalf("committed handoff after notice loss is invalid: %v", err)
	}
	if _, err := source.store.Commit(ctx, source.identity(), before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("old source did not lose write authority: %v", err)
	}
	if visible := len(target.localReplicas(fixture.bounds[1])); visible != 0 {
		t.Fatalf("target already showed %d views before its recovery Tick", visible)
	}
	if err := fixture.tick(ctx, 1); err != nil {
		t.Fatal(err)
	}
	visible := target.localReplicas(fixture.bounds[1])
	if len(visible) != 1 || visible[0].View.ID != before.Authority.Entity || visible[0].View.Version != committed.State.ViewVersion ||
		visible[0].View.Position != committed.State.Position {
		t.Fatalf("regular target Tick did not publish the original handoff once: %+v", visible)
	}
}

func TestParallelActivationCancellationJoinsBeforeTickExits(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	source := fixture.nodes[0]
	source.config.ParallelActivation = true
	started := make(chan struct{}, 1)
	holdBatchActivation(source, started, make(chan struct{}), false)
	tick, cancelTick := context.WithCancel(ctx)
	defer cancelTick()
	done := make(chan error, 1)
	go func() { done <- fixture.tick(tick, 0) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("Activate did not start")
	}
	cancelTick()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Tick returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal("canceled Activate prevented Tick shutdown")
	}
	activation := &source.load.handoffBatchStages[handoffBatchActivate]
	var recorded uint64
	for i := range activation.buckets {
		recorded += activation.buckets[i].Load()
	}
	if recorded != 1 {
		t.Fatalf("Tick exited before its activation attempt completed: %d attempts recorded", recorded)
	}
}

func TestParallelActivationSaturationPublishesInline(t *testing.T) {
	hints := &tickHandoffActivations{slots: make(chan struct{}, parallelHandoffActivations)}
	stop := make(chan struct{})
	defer func() {
		close(stop)
		hints.pending.Wait()
	}()
	for range parallelHandoffActivations {
		hints.publish(func() { <-stop })
	}
	inline := make(chan struct{})
	hints.publish(func() { close(inline) })
	select {
	case <-inline:
	default:
		t.Fatal("saturated nonblocking pool retained another pending task")
	}
}

func TestParallelActivationRechecksTopologyAfterNotificationJoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := authoritykv.NewMemory()
	fixture := newControlledHandoffCohort(t, ctx, kv, 1, true, 1)
	source := fixture.nodes[0]
	source.config.ParallelActivation = true
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	holdBatchActivation(source, started, release, false)
	done := make(chan error, 1)
	go func() { done <- fixture.tick(ctx, 0) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("Activate did not start")
	}
	key := fixture.prefix + "topology"
	before, found, err := kv.Get(ctx, key)
	if err != nil || !found {
		t.Fatalf("read topology fixture: %t, %v", found, err)
	}
	if ok, err := kv.Transact(ctx, []authoritykv.Check{{Key: key, Revision: before.Revision}},
		[]authoritykv.Write{{Key: key, Data: before.Data}}); !ok || err != nil {
		t.Fatalf("advance committed topology revision without changing its version: %t, %v", ok, err)
	}
	unblock()
	select {
	case err := <-done:
		if !errors.Is(err, ErrTopologyChanging) {
			t.Fatalf("source published under an outdated topology revision: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
