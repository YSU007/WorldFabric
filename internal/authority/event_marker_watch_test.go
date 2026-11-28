package authority

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
)

type workWatchBackend struct {
	*authoritykv.Memory
	page func(prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error)
	read func(keys []string) (authoritykv.ProvenRead, error)
	open func(prefix string, after authoritykv.PrefixWatchPosition) (authoritykv.PrefixWatch, error)
}

func (b *workWatchBackend) ReadSnapshotPage(_ context.Context, prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
	return b.page(prefix, after, revision, limit)
}

func (b *workWatchBackend) ReadProven(_ context.Context, keys []string, previous authoritykv.ReadProof) (authoritykv.ProvenRead, error) {
	if previous.ClusterID != 0 {
		return authoritykv.ProvenRead{}, errors.New("expected full control values")
	}
	return b.read(keys)
}

func (b *workWatchBackend) OpenPrefixWatch(_ context.Context, prefix string, after authoritykv.PrefixWatchPosition) (authoritykv.PrefixWatch, error) {
	return b.open(prefix, after)
}

type workMarkerTestStream struct {
	through func(authoritykv.PrefixWatchPosition) ([]authoritykv.PrefixWatchEvent, error)
	closed  bool
}

func (s *workMarkerTestStream) Through(_ context.Context, target authoritykv.PrefixWatchPosition) ([]authoritykv.PrefixWatchEvent, error) {
	return s.through(target)
}

func (s *workMarkerTestStream) Close() error {
	s.closed = true
	return nil
}

func markerWatchPut(key string, revision int64) authoritykv.PrefixWatchEvent {
	return authoritykv.PrefixWatchEvent{Value: authoritykv.Value{Key: key, Data: workIndexV1, Revision: revision}}
}

func markerWatchDelete(key string, revision int64) authoritykv.PrefixWatchEvent {
	return authoritykv.PrefixWatchEvent{Value: authoritykv.Value{Key: key, Revision: revision}, Deleted: true}
}

func TestMarkerWatchAppliesExactMixedPutAndDeleteInventory(t *testing.T) {
	original := []eventWorkMarker{{id: 2, revision: 6}, {id: 16, revision: 7}}
	events := []authoritykv.PrefixWatchEvent{
		markerWatchDelete("p/2", 8), markerWatchPut("p/4", 8),
		markerWatchPut("p/2", 9),
		markerWatchDelete("p/10", 10), markerWatchPut("p/4", 10),
	}
	visible, deleted, err := applyWatchedMarkers("p/", original, 7, 10, events)
	want := []eventWorkMarker{{id: 2, revision: 9}, {id: 4, revision: 10}}
	if err != nil || deleted != 2 || !slices.Equal(visible, want) {
		t.Fatalf("watched inventory %v, deletions %d, error %v", visible, deleted, err)
	}
	if original[0].revision != 6 || original[1].id != 16 {
		t.Fatalf("prior sample was mutated: %v", original)
	}
	for _, invalid := range []authoritykv.PrefixWatchEvent{
		markerWatchDelete("p/3", 8), markerWatchPut("p/4", 7),
		markerWatchPut("p/4", 11), markerWatchPut("outside/4", 8),
	} {
		if rows, _, err := applyWatchedMarkers("p/", original, 7, 10, []authoritykv.PrefixWatchEvent{invalid}); rows != nil ||
			!errors.Is(err, ErrWorkIndexSchema) {
			t.Fatalf("accepted invalid marker %+v: %v, %v", invalid, rows, err)
		}
	}
}

func TestMarkerWatchPinsCompleteSeedAndIndependentCursor(t *testing.T) {
	const prefix = "p/"
	const cluster = 37
	known := []string{"member", "topology"}
	ctx := context.Background()
	var pages, reads, throughs int
	stream := &workMarkerTestStream{through: func(target authoritykv.PrefixWatchPosition) ([]authoritykv.PrefixWatchEvent, error) {
		throughs++
		if target != (authoritykv.PrefixWatchPosition{ClusterID: cluster, Revision: int64(7 + throughs)}) {
			t.Fatalf("watch used non-coherent controls: %+v", target)
		}
		if throughs == 1 {
			return []authoritykv.PrefixWatchEvent{markerWatchDelete("p/2", 8), markerWatchPut("p/3", 8)}, nil
		}
		return []authoritykv.PrefixWatchEvent{markerWatchPut("p/3", 9)}, nil
	}}
	backend := &workWatchBackend{
		page: func(got, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
			pages++
			if got != prefix || limit != workTickMarkerPage {
				t.Fatalf("seed requested %q, limit %d", got, limit)
			}
			if pages == 1 && revision == 0 && after == "" {
				return authoritykv.SnapshotPage{Values: []authoritykv.Value{markerWatchPut("p/10", 6).Value},
					ClusterID: cluster, Revision: 7, More: true}, nil
			}
			if pages == 2 && revision == 7 && after == "p/10" {
				return authoritykv.SnapshotPage{Values: []authoritykv.Value{markerWatchPut("p/2", 5).Value},
					ClusterID: cluster, Revision: 7}, nil
			}
			t.Fatalf("seed did not preserve pinned snapshot: pages %d, after %q, revision %d", pages, after, revision)
			return authoritykv.SnapshotPage{}, nil
		},
		read: func(keys []string) (authoritykv.ProvenRead, error) {
			reads++
			if !slices.Equal(known, keys) {
				t.Fatalf("unexpected controls %v", keys)
			}
			return authoritykv.ProvenRead{
				Proof:    authoritykv.ReadProof{ClusterID: cluster},
				Revision: [...]int64{7, 8, 8, 9}[reads-1],
				Values:   []authoritykv.Value{{Key: known[0], Revision: 4}, {Key: known[1], Revision: 5}},
			}, nil
		},
		open: func(got string, after authoritykv.PrefixWatchPosition) (authoritykv.PrefixWatch, error) {
			if got != prefix || after != (authoritykv.PrefixWatchPosition{ClusterID: cluster, Revision: 7}) {
				t.Fatalf("watch start %q at %+v", got, after)
			}
			return stream, nil
		},
	}
	watch := eventMarkerWatch{lifetime: ctx, backend: backend, budget: time.Second}
	for i, tick := range []struct {
		revision        int64
		deletes, events int
		want            []eventWorkMarker
	}{
		{7, 0, 0, []eventWorkMarker{{id: 2, revision: 5}, {id: 16, revision: 6}}},
		{8, 1, 2, []eventWorkMarker{{id: 3, revision: 8}, {id: 16, revision: 6}}},
		{8, 0, 0, []eventWorkMarker{{id: 3, revision: 8}, {id: 16, revision: 6}}},
		{9, 0, 1, []eventWorkMarker{{id: 3, revision: 9}, {id: 16, revision: 6}}},
	} {
		result, deletes, events, err := watch.sample(ctx, prefix, known)
		if err != nil || !result.proved || result.snapshot.Revision != tick.revision ||
			len(result.snapshot.Exact) != 2 || deletes != tick.deletes || events != tick.events ||
			!slices.Equal(result.rows, tick.want) {
			t.Fatalf("sample %d = %+v, deletes %d events %d, %v", i, result, deletes, events, err)
		}
		// The caller intentionally does not publish these inventories.
	}
	if pages != 2 || reads != 4 || throughs != 2 || stream.closed {
		t.Fatalf("retained cursor did extra work: pages %d reads %d proofs %d closed %t", pages, reads, throughs, stream.closed)
	}
	watch.close()
	if !stream.closed {
		t.Fatal("watch did not close")
	}
}

func TestMarkerWatchFallsBackOnTimeoutAndFencesChangedCluster(t *testing.T) {
	for _, test := range []struct {
		name      string
		clusterID uint64
		fenced    bool
	}{
		{name: "progress unavailable", clusterID: 7},
		{name: "different control cluster", clusterID: 8, fenced: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			stream := &workMarkerTestStream{through: func(authoritykv.PrefixWatchPosition) ([]authoritykv.PrefixWatchEvent, error) {
				if test.fenced {
					t.Fatal("different cluster reached the stream")
				}
				return nil, context.DeadlineExceeded
			}}
			backend := &workWatchBackend{
				Memory: authoritykv.NewMemory(),
				read: func(_ []string) (authoritykv.ProvenRead, error) {
					return authoritykv.ProvenRead{Proof: authoritykv.ReadProof{ClusterID: test.clusterID}, Revision: 9}, nil
				},
			}
			store, err := New(backend, "watch-test")
			if err != nil {
				t.Fatal(err)
			}
			index := &WorkIndex{store: store, revisioned: true}
			state := &eventMarkerWatch{lifetime: ctx, backend: backend, node: "node", budget: time.Second,
				stream: stream, clusterID: 7, revision: 8, rows: []eventWorkMarker{{id: 2, revision: 8}}}
			index.markerWatch.Store(state)
			var stats WorkTickSampleStats
			got, err := index.readEventMarkerWatch(ctx, "p/", "node", &stats)
			if got.proved || !stream.closed || stats.MarkerWatchFallbacks != 1 || stats.MarkerWatchAttempts != 1 ||
				(test.fenced && !errors.Is(err, ErrWorkIndexSchema)) || (!test.fenced && err != nil) {
				t.Fatalf("failed watch %+v, %v, closed=%t, stats %+v", got, err, stream.closed, stats)
			}
			got, err = index.readEventMarkerWatch(ctx, "p/", "node", &stats)
			if got.proved || stats.MarkerWatchAttempts != 1 ||
				(test.fenced && !errors.Is(err, ErrWorkIndexSchema)) || (!test.fenced && err != nil) {
				t.Fatalf("next attempt leaked failed proof: %+v, %v, stats %+v", got, err, stats)
			}
		})
	}
}
