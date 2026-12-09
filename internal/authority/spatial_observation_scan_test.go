package authority

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/authoritykv"
)

type committedSnapshotPagerFunc func(context.Context, string, string, int64, int) (authoritykv.SnapshotPage, error)

func (f committedSnapshotPagerFunc) ReadSnapshotPage(ctx context.Context, prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
	return f(ctx, prefix, after, revision, limit)
}

func TestCommittedSpatialScanStopsPrefetchWhenRecordIsRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	position := authoritykv.PrefixWatchPosition{ClusterID: 42, Revision: 11}
	started := make(chan struct{})
	ended := make(chan struct{})
	observer := CommittedTileObserver{pager: committedSnapshotPagerFunc(
		func(ctx context.Context, prefix, after string, revision int64, limit int) (authoritykv.SnapshotPage, error) {
			if prefix != "records/" || revision != position.Revision || limit != spatialSnapshotPage {
				return authoritykv.SnapshotPage{}, errors.New("request escaped its snapshot or page budget")
			}
			if after == "" {
				return authoritykv.SnapshotPage{ClusterID: position.ClusterID, Revision: revision, More: true,
					Values: []authoritykv.Value{{Key: "records/1"}}}, nil
			}
			if after != "records/1" {
				return authoritykv.SnapshotPage{}, errors.New("incorrect prefetch cursor")
			}
			close(started)
			<-ctx.Done()
			close(ended)
			return authoritykv.SnapshotPage{}, ctx.Err()
		},
	)}
	rejected := errors.New("invalid authoritative record")
	err := observer.scanCommittedRecords(ctx, "records/", position, func(row authoritykv.Value) error {
		if row.Key != "records/1" {
			t.Fatalf("unexpected initial record: %+v", row)
		}
		select {
		case <-started:
			return rejected
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if !errors.Is(err, rejected) {
		t.Fatalf("consumer error was lost: %v", err)
	}
	select {
	case <-ended:
	default:
		t.Fatal("prefetch remained active after scan returned")
	}
}

type committedWindowPagerFunc func(context.Context, authoritykv.ReadWindow, int64) (authoritykv.SnapshotPage, error)

func (f committedWindowPagerFunc) ReadSnapshotWindow(ctx context.Context, window authoritykv.ReadWindow, revision int64) (authoritykv.SnapshotPage, error) {
	return f(ctx, window, revision)
}

func TestCommittedSpatialWindowsCancelAndJoinAllReaders(t *testing.T) {
	const prefix = "scoped/records/"
	const revision = 12
	for _, test := range []struct {
		name string
		page authoritykv.SnapshotPage
		err  error
		want error
	}{
		{"compaction", authoritykv.SnapshotPage{}, authoritykv.ErrSnapshotCompacted, authoritykv.ErrSnapshotCompacted},
		{"wrong lineage", authoritykv.SnapshotPage{Revision: revision, ClusterID: 3}, nil, authoritykv.ErrClusterChanged},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			var started, exited atomic.Int64
			allReading := make(chan struct{})
			pager := committedWindowPagerFunc(func(ctx context.Context, window authoritykv.ReadWindow, gotRevision int64) (authoritykv.SnapshotPage, error) {
				defer exited.Add(1)
				if gotRevision != revision {
					return authoritykv.SnapshotPage{}, fmt.Errorf("unexpected revision %d", gotRevision)
				}
				if started.Add(1) == 4 {
					close(allReading)
				}
				if window.Start == prefix {
					select {
					case <-ctx.Done():
						return authoritykv.SnapshotPage{}, ctx.Err()
					case <-allReading:
						return test.page, test.err
					}
				}
				<-ctx.Done()
				return authoritykv.SnapshotPage{}, ctx.Err()
			})
			observer := &CommittedTileObserver{}
			err := observer.scanCommittedRecordWindows(ctx, pager, prefix,
				authoritykv.PrefixWatchPosition{Revision: revision, ClusterID: 2}, func(Record) error {
					t.Error("published a record from a rejected scan")
					return nil
				})
			if !errors.Is(err, test.want) || exited.Load() != 4 {
				t.Fatalf("scan error=%v, returned readers=%d", err, exited.Load())
			}
		})
	}
}

func TestCommittedTileDiagnosticsTrackKnownRevisionLag(t *testing.T) {
	ctx := context.Background()
	index, err := spatial.NewTileIndex(foundation.Bounds{Max: foundation.Vec2{X: 100, Y: 100}}, 4)
	if err != nil {
		t.Fatal(err)
	}
	observer := &CommittedTileObserver{}
	observer.observeSourceRevision(42)
	if stats, err := observer.Diagnostics(ctx); err != nil || !stats.SampledAt.IsZero() {
		t.Fatalf("unpublished sample appeared in diagnostics: %+v %v", stats, err)
	}
	at := time.Now()
	observer.sample = &committedSpatialSample{index: index, sampledAt: at, publishedAt: at,
		position: authoritykv.PrefixWatchPosition{Revision: 42}}
	observer.observeSourceRevision(49)
	observer.observeSourceRevision(48)
	if stats, err := observer.Diagnostics(ctx); err != nil || stats.RevisionLag != 7 {
		t.Fatalf("known in-flight lag: %+v %v", stats, err)
	}
	observer.sample.position.Revision = 49
	if stats, err := observer.Diagnostics(ctx); err != nil || stats.RevisionLag != 0 || stats.SampledAt.IsZero() {
		t.Fatalf("publication catches up to source: %+v %v", stats, err)
	}
	observer.sample.sampledAt = at.Add(-2 * committedSpatialMaxAge)
	if stats, err := observer.Diagnostics(ctx); err != nil || !stats.SampledAt.IsZero() {
		t.Fatalf("stale publication appeared as current: %+v %v", stats, err)
	}
}
