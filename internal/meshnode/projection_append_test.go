package meshnode

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func projectionSeed(template authority.Record, id foundation.EntityID, revision int64) authority.Record {
	template.Authority.Entity, template.State.ID = id, id
	template.State.Position.X = float64(id)
	template.Revision = revision
	return template
}

func projectionRange(max float64) mesh.ReplicaRequest {
	return mesh.ReplicaRequest{Bounds: foundation.Bounds{Min: foundation.Vec2{Y: -1}, Max: foundation.Vec2{X: max, Y: 1}}}
}

func TestInstallFreshProjectionAppendsWithConcurrentReaders(t *testing.T) {
	const rows = 64
	n, template := projectionFixture(t)
	n.projection.Store(&publishedProjection{replicas: make([]ghost.Replica, 0, rows)})
	first := projectionSeed(template, 1, 1)
	if err := n.install(first); err != nil {
		t.Fatal(err)
	}
	previous := n.projection.Load()
	request := projectionRange(rows + 1)
	start := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(2)
	for range 2 {
		go func() {
			defer readers.Done()
			<-start
			for range rows {
				published := n.projection.Load()
				for i, view := range published.replicas {
					appearance := view.View.Components["appearance"]
					if view.View.ID != foundation.EntityID(i+1) || len(appearance) == 0 || appearance[0] != 1 {
						t.Errorf("reader saw a partial or mutated append at %d: %+v", i, view)
						return
					}
				}
				frame, err := n.feed.Frame(request)
				if err != nil || !frame.Reset || frame.Sequence != uint64(len(frame.Changes)) {
					t.Errorf("reader saw an incomplete Feed publication: %+v, %v", frame, err)
					return
				}
			}
		}()
	}
	close(start)
	for id := 2; id <= rows; id++ {
		if err := n.install(projectionSeed(template, foundation.EntityID(id), int64(id))); err != nil {
			t.Error(err)
			break
		}
	}
	readers.Wait()
	latest := n.projection.Load()
	if len(previous.replicas) != 1 || len(latest.replicas) != rows || &previous.replicas[0] != &latest.replicas[0] ||
		previous.replicas[0].View.Version != first.State.ViewVersion || !n.hasLocalReplica(rows) {
		t.Fatal("fresh rows did not reuse only the unpublished tail of the backing slice")
	}
	first.Revision = rows + 1
	first.State.Version++
	first.State.ViewVersion++
	first.State.Position.X = .5
	if err := n.install(first); err != nil {
		t.Fatal(err)
	}
	updated := n.projection.Load()
	if updated.replicas[0].View.Position.X != .5 || latest.replicas[0].View.Position.X != 1 ||
		previous.replicas[0].View.Position.X != 1 || &updated.replicas[0] == &latest.replicas[0] {
		t.Fatal("ordinary replacement mutated an earlier publication")
	}
}

func TestInstallFreshProjectionRejectsBeforeMutation(t *testing.T) {
	n, template := projectionFixture(t)
	if err := n.install(template); err != nil {
		t.Fatal(err)
	}
	old := n.projection.Load()
	request := projectionRange(10)
	frame, err := n.feed.Frame(request)
	if err != nil {
		t.Fatal(err)
	}
	fresh := projectionSeed(template, 2, 2)
	wrongID, invalidEpoch := fresh, fresh
	wrongID.State.ID = 3
	invalidEpoch.Authority.Epoch = 0
	if err := n.install(wrongID); !errors.Is(err, entity.ErrInvalid) {
		t.Fatalf("mismatched projection ID returned %v", err)
	}
	if err := n.install(invalidEpoch); !errors.Is(err, meshreplica.ErrInvalidFeed) {
		t.Fatalf("Feed rejection returned %v", err)
	}
	current, err := n.feed.Frame(request)
	if err != nil || !reflect.DeepEqual(frame, current) || n.projection.Load() != old || len(n.known) != 1 || n.scopeRevision != 0 {
		t.Fatalf("rejected append changed publication or watermarks: %+v, %v", current, err)
	}
	if err := n.install(fresh); err != nil || !n.hasLocalReplica(2) {
		t.Fatalf("retry at the same storage revision was not published: %v", err)
	}
}

func TestInstallFreshProjectionPreservesOrderAndScopedOmission(t *testing.T) {
	n, template := projectionFixture(t)
	tail := projectionSeed(template, 2, 2)
	if err := n.install(tail); err != nil {
		t.Fatal(err)
	}
	work := authority.WorkSnapshot{Records: []authority.Record{tail}, Indexed: []foundation.EntityID{2}, Revision: 8}
	if err := n.installWork(work); err != nil {
		t.Fatal(err)
	}
	before := n.projection.Load()
	if err := n.install(projectionSeed(template, 3, 7)); err != nil || n.projection.Load() != before || n.hasLocalReplica(3) {
		t.Fatalf("stale row crossed the work horizon: %v", err)
	}
	if err := n.install(projectionSeed(template, 1, 9)); err != nil {
		t.Fatal(err)
	}
	if err := n.install(projectionSeed(template, 3, 10)); err != nil {
		t.Fatal(err)
	}
	if err := n.installWork(authority.WorkSnapshot{Revision: 9}); err != nil {
		t.Fatal(err)
	}
	views := n.localSelectedReplicas(projectionRange(10))
	if len(views) != 1 || views[0].View.ID != 3 || n.scopeRevision != 9 {
		t.Fatalf("out-of-order insertion or scope omission changed: %+v", views)
	}
}

// Run with a fixed -benchtime (for example 128x). Each untimed seed loads a
// full realistic Cell and each timed run appends up to 64 fresh scalar rows.
func BenchmarkInstallFreshProjection(b *testing.B) {
	tileIndex := os.Getenv("WF_STUDIO_BENCH_WORKER_TILES") == "1"
	for _, size := range []int{1375, 13750} {
		for _, path := range []string{"full", "append"} {
			b.Run(fmt.Sprintf("%d/%s", size, path), func(b *testing.B) {
				b.ReportAllocs()
				b.StopTimer()
				_, template := projectionFixture(b)
				template.State.Components = map[string]entity.Component{
					"name": {Public: true, Data: []byte("resource node")}, "amount": {Public: true, Data: make([]byte, 8)},
				}
				initial := make([]authority.Record, size)
				for i := range initial {
					initial[i] = projectionSeed(template, foundation.EntityID(i+1), int64(i+1))
				}
				for remaining := b.N; remaining > 0; {
					count := min(64, remaining)
					n, _ := projectionFixture(b)
					if tileIndex {
						bounds := projectionRange(float64(size + 65)).Bounds
						if err := n.feed.EnableTileIndex(bounds, 4); err != nil {
							b.Fatal(err)
						}
					}
					if err := n.install(initial...); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
					for i := 1; i <= count; i++ {
						fresh := projectionSeed(template, foundation.EntityID(size+i), int64(size+i))
						var err error
						if path == "full" {
							// The already installed first row is ignored and
							// routes the same append to the original full path.
							err = n.install(fresh, initial[0])
						} else {
							err = n.install(fresh)
						}
						if err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()
					if len(n.projection.Load().replicas) != size+count || !n.hasLocalReplica(foundation.EntityID(size+count)) {
						b.Fatal("seed did not publish all rows")
					}
					request := projectionRange(float64(size + count + 1))
					request.Generation, request.After = "boot", uint64(count)+1
					frame, err := n.feed.Frame(request)
					if err != nil || frame.Reset || len(frame.Changes) != 0 || frame.Sequence != request.After {
						b.Fatalf("seed did not retain its publication sequence: %+v, %v", frame, err)
					}
					if tileIndex {
						page, err := n.feed.SpatialTiles(context.Background(), spatial.TileRange{Width: 1, Height: 1})
						if err != nil || page.EntityCount != uint64(size+count) || page.Sequence != frame.Sequence {
							b.Fatalf("tile counters disagree with the published feed: %+v %v", page, err)
						}
					}
					remaining -= count
				}
			})
		}
	}
}
