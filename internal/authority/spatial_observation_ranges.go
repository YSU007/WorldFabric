package authority

import (
	"context"
	"sync"

	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/authoritykv"
)

// A canonical record key ends in an unpadded hexadecimal ID. The four
// adjacent windows cover all keys under records/, including noncanonical
// keys so that malformed storage cannot be silently dropped. Each reader
// retains at most one page and all readers use the same topology revision.
func (o *CommittedTileObserver) scanCommittedRecordWindows(ctx context.Context, pager authoritykv.SnapshotWindowPager,
	prefix string, position authoritykv.PrefixWatchPosition, add func(Record) error,
) error {
	edges := [...]string{prefix, prefix + "4", prefix + "8", prefix + "c", prefix[:len(prefix)-1] + "0"}
	read, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	pages := make(chan []Record)
	var workers sync.WaitGroup
	for i := 0; i+1 < len(edges); i++ {
		window := authoritykv.ReadWindow{Start: edges[i], End: edges[i+1], Limit: spatialSnapshotPage}
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := o.readCommittedRecordWindow(read, pager, window, position, pages); err != nil {
				cancel(err)
			}
		}()
	}
	go func() {
		workers.Wait()
		close(pages)
	}()
	var scanned int
	for rows := range pages {
		scanned += len(rows)
		if scanned > maxCommittedSpatialRecords {
			cancel(spatial.ErrTileBudget)
		}
		for _, row := range rows {
			if read.Err() != nil {
				break
			}
			if err := add(row); err != nil {
				cancel(err)
				break
			}
		}
	}
	return context.Cause(read)
}

func (o *CommittedTileObserver) readCommittedRecordWindow(ctx context.Context, pager authoritykv.SnapshotWindowPager,
	window authoritykv.ReadWindow, position authoritykv.PrefixWatchPosition, pages chan<- []Record,
) error {
	for {
		part, err := pager.ReadSnapshotWindow(ctx, window, position.Revision)
		if err != nil {
			return err
		}
		if part.ClusterID != position.ClusterID || part.Revision != position.Revision {
			return authoritykv.ErrClusterChanged
		}
		if part.More && len(part.Values) == 0 {
			return ErrPlacementSnapshot
		}
		rows := make([]Record, 0, len(part.Values))
		for _, raw := range part.Values {
			if err := ctx.Err(); err != nil {
				return err
			}
			record, err := o.store.decodeObservedRecord(raw)
			if err != nil {
				return err
			}
			rows = append(rows, record)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case pages <- rows:
		}
		if !part.More {
			return ctx.Err()
		}
		window.Start = part.Values[len(part.Values)-1].Key + "\x00"
	}
}
