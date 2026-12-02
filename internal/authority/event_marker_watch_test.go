package authority

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sort"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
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
	visible, deleted, err := applyWatchedMarkers("p/", original, 7, 10, events, baseWorkMarkerRows)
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
		if rows, _, err := applyWatchedMarkers("p/", original, 7, 10, []authoritykv.PrefixWatchEvent{invalid}, baseWorkMarkerRows); rows != nil ||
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
	watch := eventMarkerWatch{lifetime: ctx, backend: backend, budget: time.Second, retainedRows: baseWorkMarkerRows}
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
			state := &eventMarkerWatch{lifetime: ctx, backend: backend, node: "node", budget: time.Second, retainedRows: baseWorkMarkerRows,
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

func TestMarkerWatchExpandedRetentionPinsCompletePages(t *testing.T) {
	const prefix, cluster, revision = "p/", 53, 7
	const count = mesh.MaxWorkCacheRows
	values := make([]authoritykv.Value, count, count+1)
	for i := range values {
		values[i] = markerWatchPut(prefix+idPart(foundation.EntityID(i+1)), revision).Value
	}
	slices.SortFunc(values, func(a, b authoritykv.Value) int { return cmp.Compare(a.Key, b.Key) })
	lastKey := prefix + idPart(^foundation.EntityID(0))
	overflow := append(values, markerWatchPut(lastKey, revision).Value)
	for _, test := range []struct {
		name      string
		cacheRows int
		foreign   bool
		extra     bool
		want      error
	}{
		{"legacy bound", 16_384, false, false, authoritykv.ErrReadLimit},
		{"previous ceiling", 65_536, false, false, authoritykv.ErrReadLimit},
		{"expanded complete", count, false, false, nil},
		{"foreign last page", count, true, false, errEventMarkerWatchCluster},
		{"over ceiling", count, false, true, authoritykv.ErrReadLimit},
	} {
		t.Run(test.name, func(t *testing.T) {
			pinnedValues := values
			if test.extra {
				pinnedValues = overflow
			}
			index := WorkIndex{cacheRows: test.cacheRows}
			pages, openings := 0, 0
			stream := &workMarkerTestStream{
				through: func(target authoritykv.PrefixWatchPosition) ([]authoritykv.PrefixWatchEvent, error) {
					if target.ClusterID != cluster || target.Revision != revision+1 {
						t.Fatalf("unexpected target: %+v", target)
					}
					return []authoritykv.PrefixWatchEvent{
						markerWatchDelete(prefix+idPart(1), revision+1),
						markerWatchPut(prefix+idPart(count+1), revision+1),
					}, nil
				},
			}
			backend := &workWatchBackend{
				page: func(got, after string, pinned int64, limit int) (authoritykv.SnapshotPage, error) {
					offset := sort.Search(len(pinnedValues), func(i int) bool { return pinnedValues[i].Key > after })
					if got != prefix || limit != workTickMarkerPage || offset != pages*workTickMarkerPage ||
						(pages == 0 && (pinned != 0 || after != "")) || (pages != 0 && pinned != revision) {
						t.Fatalf("non-pinned pagination: offset=%d pages=%d revision=%d", offset, pages, pinned)
					}
					pages++
					end := min(offset+limit, len(pinnedValues))
					id := uint64(cluster)
					if end == len(pinnedValues) && test.foreign {
						id++
					}
					return authoritykv.SnapshotPage{Values: pinnedValues[offset:end], More: end < len(pinnedValues), Revision: revision, ClusterID: id}, nil
				},
				open: func(got string, after authoritykv.PrefixWatchPosition) (authoritykv.PrefixWatch, error) {
					openings++
					if got != prefix || after.ClusterID != cluster || after.Revision != revision {
						t.Fatalf("watch did not start on the pinned snapshot: %+v", after)
					}
					return stream, nil
				},
			}
			ctx := context.Background()
			watch := eventMarkerWatch{lifetime: ctx, backend: backend, retainedRows: index.markerRetentionRows()}
			defer watch.close()
			if err := watch.open(ctx, prefix); !errors.Is(err, test.want) {
				t.Fatalf("open error = %v, want %v", err, test.want)
			}
			if test.want != nil {
				if openings != 0 || watch.rows != nil {
					t.Fatal("published a stream on a partial or foreign seed")
				}
				return
			}
			original := watch.rows
			proof, deletes, changes, err := watch.sampleThrough(ctx, prefix, authoritykv.PrefixChangesSnapshot{
				ClusterID: cluster, Revision: revision + 1,
			})
			if err != nil || openings != 1 || pages != count/workTickMarkerPage ||
				!proof.proved || len(proof.rows) != count || proof.rows[0].id != 2 || proof.rows[count-1].id != count+1 ||
				deletes != 1 || changes != 2 || original[0].id != 1 {
				t.Fatalf("incomplete expanded watch proof: %d pages, %d rows, %v", pages, len(proof.rows), err)
			}
		})
	}
}

func TestMarkerDeltaExpandedLimitPreservesCompleteProof(t *testing.T) {
	const count = baseWorkMarkerRows + 1
	prior := &eventWorkMarkers{revision: 7, rows: make([]eventWorkMarker, count)}
	for i := range prior.rows {
		prior.rows[i] = eventWorkMarker{id: foundation.EntityID(i + 1), revision: 7}
	}
	snapshot := authoritykv.PrefixChangesSnapshot{Revision: 8, Total: count}
	for _, cacheRows := range []int{0, mesh.MaxWorkCacheRows} {
		index := WorkIndex{cacheRows: cacheRows}
		var stats WorkTickSampleStats
		sample, err := index.validateWorkMarkerDelta("p/", prior, snapshot, nil, nil, &stats, nil)
		if err != nil || sample.proved != (cacheRows != 0) || sample.minimum != snapshot.Revision {
			t.Fatalf("rows=%d returned inconsistent proof: %v %v", cacheRows, sample.proved, err)
		}
		if sample.proved && len(sample.rows) != count || !sample.proved && (sample.rows != nil || stats.MarkerDeltaFallbacks != 1) {
			t.Fatal("delta truncated a complete or rejected marker inventory")
		}
	}
}
