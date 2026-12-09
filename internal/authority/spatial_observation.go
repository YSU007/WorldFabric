package authority

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/ctxlock"
	"distributed_world_engine/protocol/mesh"
)

const (
	maxCommittedSpatialRecords = 1 << 20 // includes durable tombstones
	spatialInventoryPage       = 256
	spatialSnapshotPage        = 4096
	maxSpatialAuthorityNodes   = 512
	committedSpatialMaxAge     = 20 * time.Second
)

// CommittedTileSelection selects one exact index or requests a grouped summary.
type CommittedTileSelection struct {
	Authority         foundation.NodeID
	Kind              string
	GroupAuthority    bool
	RegionalAuthority bool
	GroupKind         bool
	GroupCells        bool
	GroupTimers       bool
	Movers            bool
	PlanMovers        bool
}

type CommittedSpatialPage struct {
	spatial.TilePage
	StorageCluster      uint64
	StorageRevision     int64
	TopologyVersion     uint64
	SampledAt           time.Time
	AuthorityCounts     map[foundation.NodeID]uint64
	SpatialWorkerCounts map[foundation.NodeID]uint64
	RegionalTimers      *uint64
	KindCounts          map[string]uint64
	OtherKinds          uint64
	CellPopulations     []CommittedCellPopulation
	PlannedMovers       *uint64
	CommittedMovers     *uint64
}

type observedTileRecord struct {
	node                             foundation.NodeID
	persistentTimers                 uint32
	moving, plannedMove              bool
	tile                             spatial.TileAddress
	kind                             uint8
	spatialOrdinal, authorityOrdinal uint8
}

type spatialOwnershipDifference struct {
	authority, spatialWorker foundation.NodeID
}

type committedSpatialSample struct {
	index              *spatial.TileIndex
	byNode             map[foundation.NodeID]*spatial.TileIndex
	spatialDifferences map[spatialOwnershipDifference]*spatial.TileIndex
	timerLocations     *spatial.TileIndex
	moving             *spatial.TileIndex
	plannedMoves       *spatial.TileIndex
	trackPlannedMoves  bool
	byKind             []*spatial.TileIndex
	empty              *spatial.TileIndex
	cellCensus         *committedCellCensus
	rows               map[foundation.EntityID]observedTileRecord // one entry per canonical key
	position           authoritykv.PrefixWatchPosition
	topology           topologySnapshot
	sampledAt          time.Time
	publishedAt        time.Time
	lastTileChangeAt   time.Time
	lastChangedLeaves  int
}

type committedSpatialPatch struct {
	id  foundation.EntityID
	row observedTileRecord
}

// CommittedTileObserver materializes one authority namespace. Exactly one
// owner runs Run. Reads share its most recent complete sample and signal demand
// without doing any storage work on the requesting goroutine.
type CommittedTileObserver struct {
	store   *Store
	depth   uint8
	pager   authoritykv.SnapshotPager
	cluster uint64
	kinds   []string
	kindID  map[string]uint8

	trackPlannedMoves bool
	demand            chan struct{}
	mu                sync.RWMutex
	changed           chan struct{}
	sample            *committedSpatialSample
	sourceRevision    int64
	err               error

	cacheHits   atomic.Uint64
	cacheMisses atomic.Uint64
}

func (s *Store) NewCommittedTileObserver(depth uint8, cluster uint64, kinds []string, trackPlannedMoves bool) (*CommittedTileObserver, error) {
	if depth == 0 || depth > spatial.MaxTileDepth {
		return nil, spatial.ErrTilesDisabled
	}
	raw := s.kv
	if s.motionPages != nil {
		raw = s.motionPages.raw
	}
	pager, ok := raw.(authoritykv.SnapshotPager)
	if !ok || cluster == 0 {
		return nil, ErrPlacementSnapshot
	}
	if len(kinds) > spatial.MaxTileKinds {
		return nil, spatial.ErrTileKind
	}
	kinds = slices.Clone(kinds)
	slices.Sort(kinds)
	kindID := make(map[string]uint8, len(kinds))
	for i, kind := range kinds {
		if kindID[kind] != 0 || !spatial.ValidTileKind(kind) {
			return nil, spatial.ErrTileKind
		}
		kindID[kind] = uint8(i + 1)
	}
	return &CommittedTileObserver{store: s, depth: depth, pager: pager, cluster: cluster, kinds: kinds, kindID: kindID, trackPlannedMoves: trackPlannedMoves,
		demand: make(chan struct{}, 1), changed: make(chan struct{})}, nil
}

func (o *CommittedTileObserver) Depth() uint8 { return o.depth }

func (o *CommittedTileObserver) TracksPlannedMoves() bool { return o.trackPlannedMoves }

func (o *CommittedTileObserver) Kinds() []string { return slices.Clone(o.kinds) }

// TracksDirtyLeaves reports whether this authority layout can reconcile a
// verified change set and identify its affected leaves.
func (o *CommittedTileObserver) TracksDirtyLeaves() bool {
	_, supported := o.store.kv.(authoritykv.PrefixChangesStore)
	return supported && o.store.motionPages == nil
}

func (o *CommittedTileObserver) Run(ctx context.Context) {
	spacing := time.Second
	if o.store.motionPages != nil {
		spacing = 3 * time.Second
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-o.demand:
		}
		at := time.Now()
		read, stop := context.WithTimeout(ctx, 15*time.Second)
		err := o.refresh(read, at)
		stop()
		o.mu.Lock()
		o.err = err
		close(o.changed)
		o.changed = make(chan struct{})
		o.mu.Unlock()

		timer := time.NewTimer(spacing)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (o *CommittedTileObserver) Read(ctx context.Context, window spatial.TileRange, selection CommittedTileSelection) (CommittedSpatialPage, error) {
	if selection.GroupTimers && (selection.Authority != "" || selection.Kind != "" || selection.GroupAuthority ||
		selection.GroupCells || selection.GroupKind) {
		return CommittedSpatialPage{}, spatial.ErrTileRange
	}
	if selection.RegionalAuthority && !selection.GroupAuthority {
		return CommittedSpatialPage{}, spatial.ErrTileRange
	}
	if selection.PlanMovers && (!o.trackPlannedMoves || selection.Movers) {
		return CommittedSpatialPage{}, spatial.ErrTileRange
	}
	if (selection.Movers || selection.PlanMovers) && (selection.Authority != "" || selection.Kind != "" || selection.GroupAuthority ||
		selection.GroupCells || selection.GroupKind || selection.GroupTimers) {
		return CommittedSpatialPage{}, spatial.ErrTileRange
	}
	kindID := o.kindID[selection.Kind]
	if selection.Kind != "" && (kindID == 0 || selection.Authority != "" || selection.GroupKind || selection.GroupAuthority) ||
		selection.GroupKind && (len(o.kinds) == 0 || selection.Authority != "" || selection.GroupAuthority) {
		return CommittedSpatialPage{}, spatial.ErrTileKind
	}
	if selection.GroupCells && (selection.Authority != "" || selection.Kind != "" || selection.GroupAuthority ||
		selection.GroupKind || window.Level != 0 || window.Width != 1 || window.Height != 1) {
		return CommittedSpatialPage{}, spatial.ErrTileRange
	}
	if err := window.Validate(o.depth); err != nil {
		return CommittedSpatialPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return CommittedSpatialPage{}, err
	}
	if err := ctxlock.RLock(ctx, &o.mu); err != nil {
		return CommittedSpatialPage{}, err
	}
	changed := o.changed
	page, usable, err := o.readLocked(window, selection, kindID)
	o.mu.RUnlock()
	if err != nil {
		return CommittedSpatialPage{}, err
	}
	if usable {
		o.cacheHits.Add(1)
	} else {
		o.cacheMisses.Add(1)
	}
	select {
	case o.demand <- struct{}{}:
	default:
	}
	if usable {
		return page, ctx.Err()
	}
	select {
	case <-ctx.Done():
		return CommittedSpatialPage{}, ctx.Err()
	case <-changed:
		if err := ctxlock.RLock(ctx, &o.mu); err != nil {
			return CommittedSpatialPage{}, err
		}
		defer o.mu.RUnlock()
		if page, usable, err := o.readLocked(window, selection, kindID); err != nil {
			return CommittedSpatialPage{}, err
		} else if usable {
			return page, ctx.Err()
		}
		if o.err != nil {
			return CommittedSpatialPage{}, o.err
		}
		return CommittedSpatialPage{}, authoritykv.ErrUnavailable
	}
}

// CommittedTileDiagnostics reports read decisions for this materialization
// and the timing of the latest usable source snapshot, when present.
type CommittedTileDiagnostics struct {
	CacheHits, CacheMisses uint64
	ActiveTiles            int
	SampledAt              time.Time
	PublishedAt            time.Time
	MaterializationDelay   time.Duration
	// RevisionLag is the latest verified Store revision minus the published
	// revision. It can include unrelated writes in the same Store.
	RevisionLag int64
	// LastChangedLeaves counts distinct leaf tiles from the latest
	// incremental publication that changed spatial, kind, authority or planned movement counts.
	LastChangedLeaves int
	LastTileChangeAt  time.Time
}

func (o *CommittedTileObserver) Diagnostics(ctx context.Context) (CommittedTileDiagnostics, error) {
	if err := ctxlock.RLock(ctx, &o.mu); err != nil {
		return CommittedTileDiagnostics{}, err
	}
	defer o.mu.RUnlock()
	stats := CommittedTileDiagnostics{CacheHits: o.cacheHits.Load(), CacheMisses: o.cacheMisses.Load()}
	if sample := o.retainedSampleLocked(); sample != nil {
		stats.ActiveTiles = sample.index.ActiveTiles()
		stats.SampledAt = sample.sampledAt.UTC()
		stats.PublishedAt = sample.publishedAt.UTC()
		stats.MaterializationDelay = sample.publishedAt.Sub(sample.sampledAt)
		stats.RevisionLag = max(0, o.sourceRevision-sample.position.Revision)
		stats.LastChangedLeaves = sample.lastChangedLeaves
		stats.LastTileChangeAt = sample.lastTileChangeAt.UTC()
	}
	return stats, nil
}

func (o *CommittedTileObserver) retainedSampleLocked() *committedSpatialSample {
	if o.sample == nil || o.err != nil || time.Since(o.sample.sampledAt) > committedSpatialMaxAge {
		return nil
	}
	return o.sample
}

func (o *CommittedTileObserver) readLocked(window spatial.TileRange, selection CommittedTileSelection, kindID uint8) (CommittedSpatialPage, bool, error) {
	sample := o.retainedSampleLocked()
	if sample == nil {
		return CommittedSpatialPage{}, false, nil
	}
	index := sample.index
	if selection.PlanMovers {
		index = sample.plannedMoves
		if index == nil {
			index = sample.empty
		}
	} else if selection.Movers {
		index = sample.moving
		if index == nil {
			index = sample.empty
		}
	} else if kindID != 0 {
		index = sample.byKind[kindID]
	} else if selection.Authority != "" {
		index = sample.byNode[selection.Authority]
		if index == nil {
			index = sample.empty
		}
	}
	var counts map[foundation.NodeID]uint64
	if selection.GroupAuthority {
		const maxRegionalAuthorityTileReads = 8192
		if len(sample.byNode) > maxSpatialAuthorityNodes || selection.RegionalAuthority &&
			(len(sample.byNode)+len(sample.spatialDifferences))*int(window.Width)*int(window.Height) > maxRegionalAuthorityTileReads {
			return CommittedSpatialPage{}, false, spatial.ErrTileBudget
		}
		counts = make(map[foundation.NodeID]uint64, len(sample.byNode))
		for owner, counter := range sample.byNode {
			count := counter.Count()
			if selection.RegionalAuthority {
				count = counter.CountRange(window)
			}
			if count > 0 {
				counts[owner] = count
			}
		}
	}
	page := CommittedSpatialPage{TilePage: index.Observe(window), AuthorityCounts: counts,
		StorageCluster: sample.position.ClusterID, StorageRevision: sample.position.Revision,
		TopologyVersion: sample.topology.Version, SampledAt: sample.sampledAt.UTC()}
	if selection.RegionalAuthority && sample.cellCensus != nil {
		page.SpatialWorkerCounts = maps.Clone(counts)
		for placement, index := range sample.spatialDifferences {
			total := index.CountRange(window)
			if total > page.SpatialWorkerCounts[placement.authority] {
				return CommittedSpatialPage{}, false, ErrPlacementSnapshot
			}
			page.SpatialWorkerCounts[placement.authority] -= total
			page.SpatialWorkerCounts[placement.spatialWorker] += total
		}
		maps.DeleteFunc(page.SpatialWorkerCounts, func(_ foundation.NodeID, count uint64) bool { return count == 0 })
	}
	if selection.GroupTimers {
		var count uint64
		if sample.timerLocations != nil {
			count = sample.timerLocations.CountRange(window)
		}
		page.RegionalTimers = &count
	}
	if selection.GroupCells && sample.cellCensus != nil {
		page.CellPopulations = slices.Clone(sample.cellCensus.counts[1:])
		var movers uint64
		if sample.trackPlannedMoves {
			if sample.plannedMoves != nil {
				movers = sample.plannedMoves.Count()
			}
			page.PlannedMovers = &movers
		} else {
			if sample.moving != nil {
				movers = sample.moving.Count()
			}
			page.CommittedMovers = &movers
		}
	}
	if selection.GroupKind {
		page.KindCounts = make(map[string]uint64, len(o.kinds))
		for _, tile := range page.Tiles {
			page.OtherKinds += tile.Entities
		}
		for i, kind := range o.kinds {
			count := sample.byKind[i+1].CountRange(window)
			page.KindCounts[kind] = count
			page.OtherKinds -= count
		}
	}
	return page, true, nil
}

// observeSourceRevision records the validated refresh target before work
// begins. It never adds a Store request or runs on the simulation thread.
func (o *CommittedTileObserver) observeSourceRevision(revision int64) {
	o.mu.Lock()
	o.sourceRevision = max(o.sourceRevision, revision)
	o.mu.Unlock()
}

func (o *CommittedTileObserver) refresh(ctx context.Context, at time.Time) error {
	// Run serializes refreshes. Read never mutates the index.
	previous := o.sample
	if previous != nil && o.store.motionPages == nil {
		if source, ok := o.store.kv.(authoritykv.PrefixChangesStore); ok {
			if changed, err := o.refreshChanges(ctx, at, source, previous); changed || err != nil {
				return err
			}
		}
	}
	next, err := o.buildSample(ctx, at, previous)
	if err != nil {
		return err
	}
	o.mu.Lock()
	next.publishedAt = time.Now()
	o.sample = next
	o.mu.Unlock()
	return nil
}

func (o *CommittedTileObserver) refreshChanges(ctx context.Context, at time.Time, source authoritykv.PrefixChangesStore,
	prev *committedSpatialSample,
) (bool, error) {
	rows, err := source.ListPrefixChanges(ctx, o.store.prefix+"records/", prev.position.Revision, spatialInventoryPage,
		[]string{o.store.topologyKey()})
	if errors.Is(err, authoritykv.ErrReadLimit) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if rows.ClusterID != prev.position.ClusterID || rows.Revision < prev.position.Revision {
		return false, authoritykv.ErrClusterChanged
	}
	if len(rows.Exact) != 1 || rows.Exact[0].Revision != prev.topology.revision {
		return false, nil // rebuild at the new topology fence
	}
	if rows.Total > maxCommittedSpatialRecords {
		return false, spatial.ErrTileBudget
	}
	o.observeSourceRevision(rows.Revision)
	size := len(prev.rows)
	patches := make([]committedSpatialPatch, 0, len(rows.Changes))
	// A patch touches at most its old and new leaf. The existing row
	// budget bounds this set, which is prepared outside the publication lock.
	dirty := make(map[spatial.TileAddress]struct{})
	assigned := activeSpatialAssignments(prev.topology)
	for _, raw := range rows.Changes {
		record, err := o.store.decodeObservedRecord(raw)
		if err != nil {
			return false, err
		}
		id := record.Authority.Entity
		old, exists := prev.rows[id]
		if !exists {
			size++
		}
		entry, err := observedPlacement(prev, assigned, record, o.kindID[record.State.Kind])
		if err != nil {
			return false, err
		}
		if old.node != entry.node || old.tile != entry.tile || old.kind != entry.kind || old.plannedMove != entry.plannedMove {
			if old.node != "" {
				dirty[old.tile] = struct{}{}
			}
			if entry.node != "" {
				dirty[entry.tile] = struct{}{}
			}
		}
		patches = append(patches, committedSpatialPatch{id: id, row: entry})
	}
	if int64(size) != rows.Total {
		// Live changes omit physical deletions. A count mismatch means
		// there is no complete incremental proof for this snapshot.
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, patch := range patches {
		old := prev.rows[patch.id]
		next := patch.row
		switch {
		case old.node != "" && next.node != "":
			prev.index.Move(old.tile, next.tile)
		case old.node != "":
			prev.index.Remove(old.tile)
		case next.node != "":
			prev.index.Add(next.tile)
		}
		if old.node == next.node {
			if old.node != "" {
				prev.byNode[old.node].Move(old.tile, next.tile)
			}
		} else {
			if old.node != "" {
				prev.byNode[old.node].Remove(old.tile)
			}
			if next.node != "" {
				prev.addNode(next)
			}
		}
		if old.kind == next.kind {
			if old.kind != 0 {
				prev.byKind[old.kind].Move(old.tile, next.tile)
			}
		} else {
			if old.kind != 0 {
				prev.byKind[old.kind].Remove(old.tile)
			}
			if next.kind != 0 {
				prev.byKind[next.kind].Add(next.tile)
			}
		}
		prev.cellCensus.change(old, next)
		prev.updateSpatialDifference(old, next)
		if old.moving || next.moving {
			prev.updateMoverIndex(&prev.moving, old.tile, next.tile, old.moving, next.moving)
		}
		if old.plannedMove || next.plannedMove {
			prev.updateMoverIndex(&prev.plannedMoves, old.tile, next.tile, old.plannedMove, next.plannedMove)
		}
		if old.persistentTimers != 0 || next.persistentTimers != 0 {
			prev.updateTimerLocations(old, next)
		}
		prev.rows[patch.id] = next
	}
	prev.position.Revision, prev.sampledAt, prev.publishedAt = rows.Revision, at, time.Now()
	if len(dirty) != 0 {
		prev.lastChangedLeaves = len(dirty)
		prev.lastTileChangeAt = prev.publishedAt
	}
	return true, nil
}

func (o *CommittedTileObserver) buildSample(ctx context.Context, at time.Time, previous *committedSpatialSample) (*committedSpatialSample, error) {
	topologyKey := o.store.topologyKey()
	page, err := o.pager.ReadSnapshotPage(ctx, topologyKey, "", 0, 1)
	if err != nil {
		return nil, err
	}
	if len(page.Values) != 1 || page.Values[0].Key != topologyKey || page.Revision <= 0 {
		return nil, ErrPlacementSnapshot
	}
	if page.ClusterID != o.cluster || previous != nil && previous.position.Revision > page.Revision {
		return nil, authoritykv.ErrClusterChanged
	}
	top, err := o.store.readTopology(ctx, func(context.Context, string) (authoritykv.Value, bool, error) {
		return page.Values[0], true, nil
	})
	if err != nil {
		return nil, err
	}
	if top.admission != nil {
		return nil, ErrFrozen
	}
	o.observeSourceRevision(page.Revision)
	if previous != nil && previous.position.Revision == page.Revision {
		same := *previous
		same.sampledAt = at
		return &same, nil
	}
	index, err := spatial.NewTileIndex(top.Bounds, o.depth)
	if err != nil {
		return nil, err
	}
	// Compact motion positions are stored with their logical authority
	// record at one revision, even when the base record has not changed.
	result := &committedSpatialSample{index: index, empty: index.EmptyCounter(), byNode: make(map[foundation.NodeID]*spatial.TileIndex),
		position: authoritykv.PrefixWatchPosition{ClusterID: page.ClusterID, Revision: page.Revision},
		topology: top, sampledAt: at, cellCensus: newCommittedCellCensus(top), trackPlannedMoves: o.trackPlannedMoves}
	if len(o.kinds) != 0 {
		result.byKind = make([]*spatial.TileIndex, len(o.kinds)+1)
		for i := range o.kinds {
			result.byKind[i+1] = index.EmptyCounter()
		}
	}
	prefix := o.store.prefix + "records/"
	compact := o.store.motionPages
	if compact == nil {
		result.rows = make(map[foundation.EntityID]observedTileRecord)
	} else {
		prefix = compact.basePrefix
	}
	assigned := activeSpatialAssignments(top)
	add := func(record Record) error {
		entry, err := observedPlacement(result, assigned, record, o.kindID[record.State.Kind])
		if err != nil {
			return err
		}
		if entry.node != "" {
			result.index.Add(entry.tile)
			result.addNode(entry)
			result.cellCensus.change(observedTileRecord{}, entry)
			result.updateSpatialDifference(observedTileRecord{}, entry)
			if entry.moving {
				result.updateMoverIndex(&result.moving, spatial.TileAddress{}, entry.tile, false, true)
			}
			if entry.plannedMove {
				result.updateMoverIndex(&result.plannedMoves, spatial.TileAddress{}, entry.tile, false, true)
			}
			if entry.persistentTimers != 0 {
				result.updateTimerLocations(observedTileRecord{}, entry)
			}
			if entry.kind != 0 {
				result.byKind[entry.kind].Add(entry.tile)
			}
		}
		if result.rows != nil {
			result.rows[record.Authority.Entity] = entry
		}
		return nil
	}
	if compact == nil {
		if pager, ok := o.pager.(authoritykv.SnapshotWindowPager); ok {
			return result, o.scanCommittedRecordWindows(ctx, pager, prefix, result.position, add)
		}
		err := o.scanCommittedRecords(ctx, prefix, result.position, func(raw authoritykv.Value) error {
			record, err := o.store.decodeObservedRecord(raw)
			if err != nil {
				return err
			}
			return add(record)
		})
		return result, err
	}

	var scanned int
	for after := ""; ; {
		part, err := o.pager.ReadSnapshotPage(ctx, prefix, after, page.Revision, spatialInventoryPage)
		if err != nil {
			return nil, err
		}
		if part.ClusterID != page.ClusterID || part.Revision != page.Revision {
			return nil, authoritykv.ErrClusterChanged
		}
		scanned += len(part.Values)
		if scanned > maxCommittedSpatialRecords {
			return nil, spatial.ErrTileBudget
		}
		err = compact.visitMotionBases(part.Values, func(key string) (authoritykv.Value, error) {
			return readMotionPageAt(ctx, o.pager, key, page.Revision, page.ClusterID)
		}, func(_ int, _ string, _ authoritykv.Value, record Record) error {
			return add(record)
		})
		if err != nil {
			return nil, err
		}
		if !part.More {
			return result, ctx.Err()
		}
		if len(part.Values) == 0 {
			return nil, ErrPlacementSnapshot
		}
		after = part.Values[len(part.Values)-1].Key
	}
}

// scanCommittedRecords overlaps storage latency with decoding. Only the
// current page and one following read may be retained. Every page is pinned
// to the same storage revision and the caller publishes only a complete scan.
func (o *CommittedTileObserver) scanCommittedRecords(ctx context.Context, prefix string, position authoritykv.PrefixWatchPosition,
	visit func(authoritykv.Value) error,
) error {
	read, stop := context.WithCancel(ctx)
	pages := make(chan []authoritykv.Value)
	var readErr error
	go func() {
		defer close(pages)
		readErr = o.readCommittedRecords(read, prefix, position, pages)
	}()
	defer func() {
		stop()
		for range pages {
		}
	}()
	for values := range pages {
		for _, raw := range values {
			if err := read.Err(); err != nil {
				return err
			}
			if err := visit(raw); err != nil {
				return err
			}
		}
	}
	if readErr != nil {
		return readErr
	}
	return read.Err()
}

func (o *CommittedTileObserver) readCommittedRecords(ctx context.Context, prefix string, position authoritykv.PrefixWatchPosition,
	pages chan<- []authoritykv.Value,
) error {
	var scanned int
	for after := ""; ; {
		part, err := o.pager.ReadSnapshotPage(ctx, prefix, after, position.Revision, spatialSnapshotPage)
		if err != nil {
			return err
		}
		if part.ClusterID != position.ClusterID || part.Revision != position.Revision {
			return authoritykv.ErrClusterChanged
		}
		scanned += len(part.Values)
		if scanned > maxCommittedSpatialRecords {
			return spatial.ErrTileBudget
		}
		if part.More && len(part.Values) == 0 {
			return ErrPlacementSnapshot
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case pages <- part.Values:
		}
		if !part.More {
			return ctx.Err()
		}
		after = part.Values[len(part.Values)-1].Key
	}
}

func (s *Store) decodeObservedRecord(raw authoritykv.Value) (Record, error) {
	record, err := decodeRecord(raw)
	if err != nil {
		return Record{}, err
	}
	if raw.Key != s.recordKey(record.Authority.Entity) {
		return Record{}, ErrPlacementSnapshot
	}
	return record, nil
}

func (sample *committedSpatialSample) addNode(entry observedTileRecord) {
	counter := sample.byNode[entry.node]
	if counter == nil {
		counter = sample.index.EmptyCounter()
		sample.byNode[entry.node] = counter
	}
	counter.Add(entry.tile)
}

// Counters are needed only where sticky authority differs from the Worker
// configured to own the entity's physical Cell. Fixed ownership reuses byNode.
func (sample *committedSpatialSample) updateSpatialDifference(before, after observedTileRecord) {
	if sample.cellCensus == nil || before.spatialOrdinal == before.authorityOrdinal && after.spatialOrdinal == after.authorityOrdinal {
		return
	}
	old, next := sample.spatialDifference(before), sample.spatialDifference(after)
	if old == next {
		if counter := sample.spatialDifferences[old]; counter != nil {
			counter.Move(before.tile, after.tile)
		}
		return
	}
	if counter := sample.spatialDifferences[old]; counter != nil {
		counter.Remove(before.tile)
		if counter.Count() == 0 {
			delete(sample.spatialDifferences, old)
		}
	}
	if next.authority == "" {
		return
	}
	counter := sample.spatialDifferences[next]
	if counter == nil {
		counter = sample.index.EmptyCounter()
		if sample.spatialDifferences == nil {
			sample.spatialDifferences = make(map[spatialOwnershipDifference]*spatial.TileIndex)
		}
		sample.spatialDifferences[next] = counter
	}
	counter.Add(after.tile)
}

func (sample *committedSpatialSample) spatialDifference(entry observedTileRecord) spatialOwnershipDifference {
	if entry.spatialOrdinal == entry.authorityOrdinal || entry.node == "" {
		return spatialOwnershipDifference{}
	}
	spatialWorker := sample.cellCensus.counts[entry.spatialOrdinal].Worker
	if spatialWorker == entry.node || spatialWorker == "" {
		return spatialOwnershipDifference{}
	}
	return spatialOwnershipDifference{authority: entry.node, spatialWorker: spatialWorker}
}

func (sample *committedSpatialSample) updateTimerLocations(before, after observedTileRecord) {
	if before.persistentTimers == after.persistentTimers && before.tile == after.tile {
		return
	}
	if sample.timerLocations == nil {
		sample.timerLocations = sample.index.EmptyCounter()
	}
	sample.timerLocations.RemoveCount(before.tile, uint64(before.persistentTimers))
	sample.timerLocations.AddCount(after.tile, uint64(after.persistentTimers))
}

func (sample *committedSpatialSample) updateMoverIndex(index **spatial.TileIndex, before, after spatial.TileAddress, wasMoving, moving bool) {
	switch {
	case wasMoving && moving:
		(*index).Move(before, after)
	case wasMoving:
		(*index).Remove(before)
	case moving:
		if *index == nil {
			*index = sample.index.EmptyCounter()
		}
		(*index).Add(after)
	}
}

func activeSpatialAssignments(top topologySnapshot) map[foundation.CellID]mesh.Assignment {
	assigned := make(map[foundation.CellID]mesh.Assignment, len(top.Assignments))
	for _, assignment := range top.Assignments {
		assigned[assignment.Cell] = assignment
	}
	return assigned
}

func observedPlacement(sample *committedSpatialSample, assigned map[foundation.CellID]mesh.Assignment,
	record Record, kind uint8,
) (observedTileRecord, error) {
	if record.Deleted {
		return observedTileRecord{}, nil
	}
	a, ok := assigned[record.Authority.Cell]
	if !ok || a.Node != record.Authority.Node || !sample.index.Contains(record.State.Position) ||
		!sample.topology.StickyOwnership && !a.Bounds.Owns(record.State.Position) {
		return observedTileRecord{}, ErrPlacementSnapshot
	}
	entry := observedTileRecord{tile: sample.index.Leaf(record.State.Position), node: record.Authority.Node, kind: kind,
		persistentTimers: uint32(len(record.Timers)), moving: record.State.Velocity != (foundation.Vec2{})}
	if sample.trackPlannedMoves {
		entry.plannedMove = slices.ContainsFunc(record.Timers, func(timer Timer) bool { return timer.Command.Moves() })
	}
	if census := sample.cellCensus; census != nil {
		spatialCell := a.Cell
		if !a.Bounds.Owns(record.State.Position) {
			var found bool
			spatialCell, found = census.layout.Locate(record.State.Position)
			if !found {
				return observedTileRecord{}, ErrPlacementSnapshot
			}
		}
		entry.spatialOrdinal, entry.authorityOrdinal = census.ordinals[spatialCell], census.ordinals[a.Cell]
		if uint64(len(record.Timers)) > math.MaxUint32 {
			return observedTileRecord{}, spatial.ErrTileBudget
		}
	}
	return entry, nil
}
