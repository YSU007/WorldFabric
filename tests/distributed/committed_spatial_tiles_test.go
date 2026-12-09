package distributed_test

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestCommittedSpatialTilesKeepOneEntityAcrossHandoffAndOutage(t *testing.T) {
	cluster := startAuthorityCluster(t, func(cfg *mesh.Config) {
		cfg.SpatialTileDepth = 4
		cfg.CommittedSpatialTileKinds = []string{"unpopulated", "committed-tiles-subject", "provider-failover"}
	})
	ports := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("committed-tiles-west", "west", cluster.store,
		"-management-listen", ports[0], "-management-committed-tiles")
	cluster.eastProcess = cluster.startWorkerAtStore("committed-tiles-east", "east", cluster.store,
		"-management-listen", ports[1], "-management-committed-tiles")
	west, east := committedTileClient(t, cluster, ports[0]), committedTileClient(t, cluster, ports[1])
	backend, err := studio.NewCluster([]v1.Backend{west, east})
	if err != nil {
		t.Fatal(err)
	}
	studioServer := httptest.NewServer(studio.New(cluster.ctx, backend, nil, time.Second).Handler(http.NotFoundHandler()))
	defer studioServer.Close()
	caps, err := backend.Capabilities(cluster.ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.CommittedSpatialTilesQuery) ||
		!slices.Contains(caps.Queries, v1.AuthoritySpatialTilesQuery) || !slices.Contains(caps.Queries, v1.SpatialAuthorityCountsQuery) ||
		!slices.Contains(caps.Queries, v1.SpatialRegionAuthorityCountsQuery) ||
		!slices.Contains(caps.Queries, v1.SpatialCellCountsQuery) ||
		!slices.Contains(caps.Queries, v1.PositionedTimerPopulationQuery) ||
		!slices.Contains(caps.Queries, v1.ChunkPopulationQuery) || !caps.Spaces[0].ChunkPopulation ||
		!slices.Contains(caps.Queries, v1.CommittedSpatialTileKindCountsQuery) ||
		!slices.Contains(caps.Queries, v1.CommittedSpatialTileKindsQuery) {

		t.Fatalf("durable Space did not advertise committed tile observation: %+v %v", caps, err)
	}
	groupRoot := v1.TileQuery{World: cluster.config.World, Space: cluster.config.Space,
		Width: 1, Height: 1, Committed: true, GroupAuthority: true}
	sequence := readCommittedTileMetrics(t, cluster, east)
	want := [2]uint64{0, 0}
	if sequence.cache != want || !sequence.materializedAt.IsZero() {
		t.Fatalf("cold materialization incorrectly reported a cache decision or delay: %+v", sequence)
	}
	empty, err := east.SpatialTiles(cluster.ctx, groupRoot)
	if err != nil || empty.AuthorityCounts == nil || len(empty.AuthorityCounts) != 0 || empty.LogicalCount != 0 {
		t.Fatalf("empty durable space authority distribution: %+v %v", empty, err)
	}
	sequence = readCommittedTileMetrics(t, cluster, east)
	if sequence.cache != [2]uint64{0, 1} || sequence.delay == 0 || sequence.materializedAt.Before(empty.SampledAt) {
		t.Fatalf("first real etcd sample did not record one cache miss and valid publication timing: %+v", sequence)
	}
	cached, err := east.SpatialTiles(cluster.ctx, groupRoot)
	if err != nil || cached.Revision != empty.Revision || !cached.SampledAt.Equal(empty.SampledAt) {
		t.Fatalf("did not use the retained committed sample: %+v %v", cached, err)
	}
	sequence = readCommittedTileMetrics(t, cluster, east)
	if sequence.cache != [2]uint64{1, 1} {
		t.Fatalf("same-revision query did not record an actual cache hit: %+v", sequence)
	}
	t.Logf("committed cache first miss, retained hit; last materialization %d ns", sequence.delay)
	kindsQuery := groupRoot
	kindsQuery.GroupAuthority, kindsQuery.GroupKind = false, true
	readKinds := func(reader v1.SpatialTileReader, revision int64, total, known, other uint64) v1.SpatialTilePage {
		t.Helper()
		var result v1.SpatialTilePage
		waitFor(t, cluster.ctx, "committed classification publication", func(ctx context.Context) error {
			page, err := reader.SpatialTiles(ctx, kindsQuery)
			if err != nil {
				return err
			}
			want := []v1.SpatialTileKindCount{{Kind: "committed-tiles-subject", Count: known}, {Kind: "provider-failover"}, {Kind: "unpopulated"}}
			if page.Revision < uint64(revision) || page.LogicalCount != total || page.KindCounts == nil ||
				page.KindCounts.Other != other || !slices.Equal(page.KindCounts.Kinds, want) {
				return fmt.Errorf("unexpected committed kind groups at revision %d: %+v", revision, page)
			}
			result = page
			return nil
		})
		return result
	}
	readKinds(east, int64(empty.Revision), 0, 0, 0)
	waitForTileMetric(t, cluster, east, v1.ActiveCommittedTilesMetric, "0", "east", "authority.committed_tiles")
	source := cluster.spawn(cluster.west, "committed-tiles-subject", -8)
	timer := mesh.TimerRequest{ID: "committed-observation-persistent", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(source.Entity, "", "arrival", "verified").Command}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	store := geometryAuthorityStore(cluster)
	row, err := store.GetActive(cluster.ctx, source.Entity)
	if err != nil {
		t.Fatal(err)
	}
	q := v1.TileQuery{World: cluster.config.World, Space: cluster.config.Space, Level: 2, Width: 4, Height: 4, Committed: true}
	// Verify Worker selection is a separate publication scoped to the named
	// Runtime Worker, with no committed logical total.
	projected := q
	projected.Worker, projected.Committed = "west", false
	waitFor(t, cluster.ctx, "the West Worker publishes the spawned entity", func(ctx context.Context) error {
		page, err := backend.SpatialTiles(ctx, projected)
		if err != nil {
			return err
		}
		if page.ProjectedCount != 1 || page.LogicalCount != 0 || !page.Matches(projected, caps.InstanceID) ||
			page.Consistency != v1.TileConsistencyPublication {
			return fmt.Errorf("invalid West projection: %+v", page)
		}
		return nil
	})
	waitForTileMetric(t, cluster, west, v1.ActiveSpatialTilesMetric, "5", "west", "meshnode.worker")
	projected.Worker = "east"
	waitFor(t, cluster.ctx, "East publishes its empty local projection", func(ctx context.Context) error {
		page, err := backend.SpatialTiles(ctx, projected)
		if err != nil {
			return err
		}
		if page.ProjectedCount != 0 || !page.Matches(projected, caps.InstanceID) {
			return fmt.Errorf("invalid East projection: %+v", page)
		}
		return nil
	})
	waitForTileMetric(t, cluster, east, v1.ActiveSpatialTilesMetric, "0", "east", "meshnode.worker")
	projected.Worker = "unknown"
	if _, err := backend.SpatialTiles(cluster.ctx, projected); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("unknown publication Worker: %v", err)
	}
	westAuthority, eastAuthority := q, q
	westAuthority.AuthorityNode, eastAuthority.AuthorityNode = "west", "east"

	tileCtx, stopTiles := context.WithTimeout(cluster.ctx, 30*time.Second)
	defer stopTiles()
	tileUpdates := make(chan committedPlacementFrame, 2)
	tileErr := make(chan error, 1)
	tileMatched := errors.New("observed the moved entity in the same stream")
	go func() {
		var sourceSeen bool
		tileErr <- east.WatchSpatialTiles(tileCtx, q, func(frame v1.SpatialTileFrame, page v1.SpatialTilePage) error {
			tracked := committedPlacementFrame{frame: frame, received: time.Now()}
			switch {
			case !sourceSeen && tileContainsOnly(page, -8):
				sourceSeen = true
				tileUpdates <- tracked
			case sourceSeen && tileContainsOnly(page, 8):
				tileUpdates <- tracked
				return tileMatched
			}
			return nil
		})
	}()
	select {
	case <-tileUpdates:
	case err := <-tileErr:
		t.Fatalf("pre-move Management stream did not establish a baseline: %v", err)
	case <-tileCtx.Done():
		t.Fatal(tileCtx.Err())
	}

	// Read the empty baseline from East so the first West materialization
	// starts inside Ready without a previous sample's refresh interval.
	// The source can recover and commit when its Ready RPC times out.
	gate := &readyGate{reached: make(chan struct{}), release: make(chan struct{})}
	cluster.eastProxy.holdNextReady.Store(gate)
	t.Cleanup(func() {
		select {
		case <-gate.release:
		default:
			close(gate.release)
		}
	})
	move := moveRequest("committed-tiles-transfer", source.Entity, 8)
	call := make(chan error, 1)
	go func() {
		_, err := cluster.command(cluster.ctx, cluster.west, move)
		call <- err
	}()
	select {
	case <-gate.reached:
	case <-time.After(5 * time.Second):
		t.Fatal("runtime did not stage Ready")
	}
	ready, err := store.GetActive(cluster.ctx, source.Entity)
	if err != nil || ready.Migration == nil || ready.Authority.Node != "west" || ready.Migration.Stage != authority.TargetReady {
		t.Fatalf("expected actual staging revision with source still authoritative: %+v %v", ready, err)
	}
	staged := awaitCommittedTiles(t, cluster, backend, q, ready.Revision, -8)
	grouped := q
	grouped.GroupAuthority = true
	first := awaitCommittedTiles(t, cluster, backend, grouped, ready.Revision, -8)
	if !first.Matches(grouped, caps.InstanceID) || !slices.Equal(first.AuthorityCounts, []v1.SpatialAuthorityCount{{NodeID: "west", Count: 1}}) {
		t.Fatalf("Ready authority distribution: %+v", first.AuthorityCounts)
	}
	awaitCommittedTiles(t, cluster, west, westAuthority, ready.Revision, -8)
	awaitEmptyAuthorityTiles(t, cluster, west, eastAuthority, ready.Revision)
	readyKinds := readKinds(backend, ready.Revision, 1, 1, 0)
	subject := q
	subject.Kind = "committed-tiles-subject"
	stagedKind := awaitCommittedTiles(t, cluster, backend, subject, ready.Revision, -8)
	if stagedKind.StorageCluster != staged.StorageCluster {
		t.Fatalf("staged kind filter changed durable lineage: %+v", stagedKind)
	}
	if readyKinds.Revision < staged.Revision {
		t.Fatalf("staged kinds did not preserve durable revision: %+v", readyKinds)
	}
	if staged.Revision <= uint64(row.Revision) {
		t.Fatalf("Ready sample did not advance %+v", staged)
	}
	physicalRoot := v1.TileQuery{World: q.World, Space: q.Space, Committed: true, Width: 1, Height: 1, GroupCells: true}
	stagedCells, err := west.SpatialTiles(cluster.ctx, physicalRoot)
	if err != nil || stagedCells.Revision < uint64(ready.Revision) ||
		!slices.Equal(stagedCells.CellPopulations, []v1.WorldCellPopulation{{Cell: "east", Worker: "east"}, {Cell: "west", Worker: "west", SpatialCount: 1, AuthorityCount: 1}}) {
		t.Fatalf("TargetReady changed the committed Cell census: %+v %v", stagedCells, err)
	}
	requirePersistentCellTimers(t, stagedCells.PersistentTimers, 0, 1)
	chunkWindow := v1.ChunkPopulationWindow{X: -1, Y: 0, Width: 3, Height: 1}
	type chunkQuery func(context.Context) (v1.ChunkPopulationPage, error)
	readChunks := func(reader v1.ChunkPopulationWindowReader) chunkQuery {
		return func(ctx context.Context) (v1.ChunkPopulationPage, error) {
			return reader.ChunkPopulations(ctx, q.World, q.Space, chunkWindow)
		}
	}
	requireChunks := func(read chunkQuery, minimum uint64, counts [3]uint64, newerThan time.Time) {
		t.Helper()
		waitFor(t, cluster.ctx, "committed physical Chunk window", func(ctx context.Context) error {
			page, err := read(ctx)
			if err != nil {
				return err
			}
			if page.StorageRevision < minimum || page.StorageCluster != staged.StorageCluster ||
				!page.SampledAt.After(newerThan) || len(page.Chunks) != len(counts) {
				return fmt.Errorf("incorrect committed Chunk sample: %+v", page)
			}
			for i, expected := range counts {
				chunk := page.Chunks[i]
				x := int64(i - 1)
				if chunk.X != x || chunk.Y != 0 || chunk.LogicalCount != expected ||
					chunk.Bounds != (foundation.Bounds{Min: foundation.Vec2{X: float64(x * 8)}, Max: foundation.Vec2{X: float64((x + 1) * 8), Y: 8}}) {
					return fmt.Errorf("incorrect physical Chunk (%d, 0) at %d: %+v", x, page.StorageRevision, chunk)
				}
			}
			return nil
		})
	}
	requireChunks(readChunks(west), uint64(ready.Revision), [3]uint64{1, 0, 0}, time.Time{})
	chunk, err := west.ChunkPopulation(cluster.ctx, q.World, q.Space, foundation.GridCoord{X: -1})
	if err != nil || chunk.LogicalCount != 1 || chunk.StorageRevision < uint64(ready.Revision) || chunk.StorageCluster != staged.StorageCluster {
		t.Fatalf("single Chunk during TargetReady: %+v %v", chunk, err)
	}
	t.Log("TargetReady preserved the sole durable entity in physical Chunk (-1, 0)")
	releasedAt := time.Now()
	close(gate.release)
	select {
	case <-call:
	case <-cluster.ctx.Done():
		t.Fatal(cluster.ctx.Err())
	}
	target := cluster.awaitCommand(cluster.west, move)
	requireAuthority(t, target, source.Entity, "east", source.Epoch+1)
	committed, err := store.GetActive(cluster.ctx, source.Entity)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-tileErr; !errors.Is(err, tileMatched) {
		t.Fatalf("real Management stream did not publish the committed placement: %v", err)
	}
	update := <-tileUpdates
	f := update.frame
	if f.Type != "delta" || f.Base+1 != f.Sequence || f.Page.Revision <= uint64(ready.Revision) ||
		f.Page.StorageCluster != staged.StorageCluster || len(f.Page.Tiles) != 2 {
		t.Fatalf("committed move did not appear as two replacements in the same stream: %+v", f)
	}
	native := readHandoffCommit(t, cluster, west, east, q, source.Entity, ready.Migration.ID, target.Epoch)
	t.Logf("committed move measurement: event=%s migration=%s revision=%d gate_release_to_client=%s native_event_to_client=%s",
		native.ID, native.MigrationID, f.Page.Revision, update.received.Sub(releasedAt), update.received.Sub(native.Timestamp))
	moved := awaitCommittedTiles(t, cluster, backend, q, committed.Revision, 8)
	requireChunks(readChunks(backend), uint64(committed.Revision), [3]uint64{0, 0, 1}, time.Time{})
	t.Log("Committed authority handoff moved the sole logical count to physical Chunk (1, 0)")
	awaitCommittedTiles(t, cluster, west, q, committed.Revision, 8)
	waitForCommittedRevisionLag(t, cluster, west)
	waitForTileMetric(t, cluster, west, v1.CommittedTileLastChangedLeavesMetric, "2", "west", "authority.committed_tiles")
	distribution := awaitCommittedTiles(t, cluster, backend, grouped, committed.Revision, 8)
	if !distribution.Matches(grouped, caps.InstanceID) || !slices.Equal(distribution.AuthorityCounts, []v1.SpatialAuthorityCount{{NodeID: "east", Count: 1}}) {
		t.Fatalf("committed authority distribution: %+v", distribution.AuthorityCounts)
	}
	var forwarding authority.Record
	waitFor(t, cluster.ctx, "activation confirms durable Forwarding", func(ctx context.Context) error {
		var err error
		forwarding, err = store.GetActive(ctx, source.Entity)
		if err != nil {
			return err
		}
		migration := forwarding.Migration
		if migration == nil || migration.Stage != authority.Forwarding || migration.ID != ready.Migration.ID ||
			forwarding.Authority != target || forwarding.State.Position.X != 8 {
			return fmt.Errorf("movement is not in the expected Forwarding state at revision %d: %+v", forwarding.Revision, migration)
		}
		return nil
	})
	forwarded := awaitCommittedTiles(t, cluster, backend, grouped, forwarding.Revision, 8)
	if forwarded.StorageCluster != staged.StorageCluster || forwarded.LogicalCount != 1 ||
		!slices.Equal(forwarded.AuthorityCounts, []v1.SpatialAuthorityCount{{NodeID: "east", Count: 1}}) {
		t.Fatalf("Forwarding did not preserve one committed logical entity: %+v", forwarded)
	}
	t.Logf("actual Forwarding preserved one logical entity in the destination at revision %d (sample %d)",
		forwarding.Revision, forwarded.Revision)
	committedKinds := readKinds(backend, committed.Revision, 1, 1, 0)
	awaitCommittedTiles(t, cluster, backend, subject, committed.Revision, 8)
	emptyKind := subject
	emptyKind.Kind = "unpopulated"
	awaitEmptyAuthorityTiles(t, cluster, backend, emptyKind, committed.Revision)
	emptyKind.Kind = "never-indexed"
	if _, err := backend.SpatialTiles(cluster.ctx, emptyKind); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("unknown classified kind presented as exact: %v", err)
	}
	if committedKinds.Revision < readyKinds.Revision || committedKinds.StorageCluster != readyKinds.StorageCluster {
		t.Fatalf("commit classification lost the ready sample lineage: %+v", committedKinds)
	}
	authoritative := awaitCommittedTiles(t, cluster, backend, eastAuthority, committed.Revision, 8)
	awaitEmptyAuthorityTiles(t, cluster, backend, westAuthority, committed.Revision)
	if authoritative.Sources[0].WorkerID != "west" || authoritative.AuthorityNode != "east" {
		t.Fatalf("sample source and authority must be distinct: %+v", authoritative)
	}
	region, err := west.SpatialTileRegion(cluster.ctx, v1.TileRegionQuery{
		World: q.World, Space: q.Space, Committed: true, AuthorityNode: "east", Level: q.Level,
		Bounds: authoritative.WorldBounds, Limit: 8,
	})
	if err != nil || region.AuthorityNode != "east" || region.LogicalCount != 1 || region.Next == nil {
		t.Fatalf("authority-filtered region: %+v %v", region, err)
	}
	typedRegion, err := west.SpatialTileRegion(cluster.ctx, v1.TileRegionQuery{
		World: q.World, Space: q.Space, Committed: true, Kind: subject.Kind, Level: q.Level, Bounds: authoritative.WorldBounds, Limit: 8,
	})
	if err != nil || typedRegion.EntityKind != subject.Kind || typedRegion.LogicalCount != 1 || typedRegion.Next == nil {
		t.Fatalf("committed kind region pagination: %+v %v", typedRegion, err)
	}
	var frames int
	done := errors.New("authority tile frames received")
	err = west.WatchSpatialTiles(cluster.ctx, eastAuthority, func(frame v1.SpatialTileFrame, page v1.SpatialTilePage) error {
		frames++
		if page.AuthorityNode != "east" || page.LogicalCount != 1 || page.ProjectedCount != 0 {
			return fmt.Errorf("invalid authority stream frame: %+v", frame)
		}
		if frames == 2 {
			if frame.Type != "delta" || frame.Base != 1 {
				return fmt.Errorf("authority stream did not reconcile a delta: %+v", frame)
			}
			return done
		}
		return nil
	})
	if !errors.Is(err, done) {
		t.Fatal(err)
	}
	waitForTileMetric(t, cluster, west, v1.ActiveCommittedTilesMetric, "5", "west", "authority.committed_tiles")
	waitForTileMetric(t, cluster, east, v1.ActiveSpatialTilesMetric, "5", "east", "meshnode.worker")
	waitForTileMetric(t, cluster, west, v1.ActiveSpatialTilesMetric, "0", "west", "meshnode.worker")
	if moved.StorageCluster != staged.StorageCluster || moved.Revision <= staged.Revision {
		t.Fatalf("durable sample lost its lineage or revision %+v", moved)
	}

	requireCommittedTilesCLI(t, cluster, ports[0], moved)
	if os.Getenv("WF_STUDIO_COMMITTED_TILES_E2E") == "1" {
		receipt, err := east.Receipt(cluster.ctx, q.World, q.Space, source.Entity, move.ID)
		if err != nil || !receipt.Found || receipt.Event == nil || receipt.Event.EntityID != source.Entity {
			t.Fatalf("expected the committed handoff command receipt: %+v %v", receipt, err)
		}
		runCommittedTilesBrowser(t, cluster, ports, false, receipt.Event)
	}
	cluster.eastProcess.stop()
	outage := time.Now()
	waitFor(t, cluster.ctx, "cached topology expires with East offline", func(ctx context.Context) error {
		if _, err := backend.Capabilities(ctx); err == nil {
			return errors.New("healthy Worker roster is still cached")
		}
		return nil
	})
	// With a verified roster, Studio can keep observing the last committed
	// state while the affected Worker is down. No empty projection is substituted.
	waitFor(t, cluster.ctx, "durable authority sample during East outage", func(ctx context.Context) error {
		begin := studioServer.URL + "/studio/v1/spatial/tiles?instance=" + caps.InstanceID + "&world=" +
			string(q.World) + "&space=" + string(q.Space) + "&view=committed&authority=east"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, begin, nil)
		if err != nil {
			return err
		}
		response, err := studioServer.Client().Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		var page v1.SpatialTilePage
		err = json.NewDecoder(response.Body).Decode(&page)
		if err != nil || response.StatusCode != http.StatusOK || page.LogicalCount != 1 || page.Revision < moved.Revision || !page.SampledAt.After(outage) ||
			page.Consistency != v1.TileConsistencyCommitted || page.InstanceID != caps.InstanceID || page.AuthorityNode != "east" {
			return fmt.Errorf("committed Space page during outage: status=%d count=%d revision=%d error=%v",
				response.StatusCode, page.LogicalCount, page.Revision, err)
		}
		return nil
	})
	overview, status, err := readStudioWorldOverview(cluster.ctx, studioServer, q.World, caps.InstanceID)
	if err != nil || status != http.StatusOK || len(overview.Spaces) != 1 || overview.Coverage != v1.TileCoverageComplete ||
		overview.KnownCount != 1 || overview.Spaces[0].Revision < moved.Revision || overview.Spaces[0].Bounds != moved.WorldBounds ||
		!slices.Equal(overview.Spaces[0].CellPopulations, []v1.WorldCellPopulation{{Cell: "east", Worker: "east", SpatialCount: 1, AuthorityCount: 1}, {Cell: "west", Worker: "west"}}) {
		t.Fatalf("committed World overview during real Worker outage: %+v status=%d %v", overview, status, err)
	}
	requirePersistentCellTimers(t, overview.Spaces[0].PersistentTimers, 1, 0)
	t.Logf("committed World overview retained %d logical entities at revision %d during East outage", overview.KnownCount, overview.Spaces[0].Revision)
	readStudioChunks := func(ctx context.Context, instance string) (v1.ChunkPopulationPage, error) {
		params := url.Values{"instance": {instance}, "world": {string(q.World)}, "space": {string(q.Space)},
			"x": {"-1"}, "y": {"0"}, "width": {"3"}, "height": {"1"}}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, studioServer.URL+"/studio/v1/spatial/chunks?"+params.Encode(), nil)
		if err != nil {
			return v1.ChunkPopulationPage{}, err
		}
		response, err := studioServer.Client().Do(req)
		if err != nil {
			return v1.ChunkPopulationPage{}, err
		}
		defer response.Body.Close()
		var page v1.ChunkPopulationPage
		switch response.StatusCode {
		case http.StatusNotFound:
			return page, v1.ErrNotFound
		case http.StatusServiceUnavailable:
			return page, v1.ErrUnavailable
		}
		if response.StatusCode != http.StatusOK {
			return page, fmt.Errorf("Studio Chunk query returned HTTP %d", response.StatusCode)
		}
		err = json.NewDecoder(response.Body).Decode(&page)
		if err == nil && page.InstanceID != instance {
			return page, fmt.Errorf("wrong Studio instance: %s", page.InstanceID)
		}
		return page, err
	}
	requireChunks(func(ctx context.Context) (v1.ChunkPopulationPage, error) {
		return readStudioChunks(ctx, caps.InstanceID)
	}, moved.Revision, [3]uint64{0, 0, 1}, outage)
	if _, err := readStudioChunks(cluster.ctx, "wrong-incarnation"); !errors.Is(err, v1.ErrNotFound) && !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("incorrect Studio instance should not expose the stored Chunk counts: %v", err)
	}
	t.Log("Scoped Studio window retained the committed Chunk at a fresh sample during a real East outage")
	other := cluster.spawn(cluster.west, "committed-group-second-node", -8)
	otherRow, err := store.GetActive(cluster.ctx, other.Entity)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, cluster.ctx, "two independently committed authorities", func(ctx context.Context) error {
		view, err := west.SpatialTiles(ctx, groupRoot)
		if err != nil {
			return err
		}
		want := []v1.SpatialAuthorityCount{{NodeID: "east", Count: 1}, {NodeID: "west", Count: 1}}
		if view.Revision < uint64(otherRow.Revision) || !slices.Equal(view.AuthorityCounts, want) || view.LogicalCount != 2 {
			return fmt.Errorf("authority distribution at two nodes: %+v", view)
		}
		return nil
	})
	regional := q
	regional.GroupAuthority, regional.RegionalAuthority = true, true
	regional.X, regional.Width = 2, 2
	eastRegion, err := west.SpatialTiles(cluster.ctx, regional)
	if err != nil || !eastRegion.Matches(regional, eastRegion.InstanceID) || eastRegion.Revision < uint64(otherRow.Revision) ||
		eastRegion.LogicalCount != 2 || eastRegion.AuthorityCountsScope != v1.AuthorityCountTileWindow ||
		!slices.Equal(eastRegion.AuthorityCounts, []v1.SpatialAuthorityCount{{NodeID: "east", Count: 1}}) {
		t.Fatalf("exact regional distribution must exclude the West entity: %+v %v", eastRegion, err)
	}
	studioRegionURL := studioServer.URL + "/studio/v1/spatial/tiles?instance=" + caps.InstanceID +
		"&world=" + string(q.World) + "&space=" + string(q.Space) +
		"&view=committed&group=region-authority&level=2&x=2&y=0&width=2&height=4"
	studioResponse, err := studioServer.Client().Get(studioRegionURL)
	if err != nil {
		t.Fatal(err)
	}
	defer studioResponse.Body.Close()
	var studioRegion v1.SpatialTilePage
	if err := json.NewDecoder(studioResponse.Body).Decode(&studioRegion); err != nil ||
		studioResponse.StatusCode != http.StatusOK || !studioRegion.Matches(regional, caps.InstanceID) ||
		!slices.Equal(studioRegion.AuthorityCounts, eastRegion.AuthorityCounts) {
		t.Fatalf("same scoped regional distribution during provider failover: status=%d page=%+v error=%v",
			studioResponse.StatusCode, studioRegion, err)
	}
	regionBounds := eastRegion.WorldBounds
	regionBounds.Min.X = 0
	bounded, err := west.SpatialTileRegion(cluster.ctx, v1.TileRegionQuery{
		World: q.World, Space: q.Space, Committed: true, GroupAuthority: true, RegionalAuthority: true,
		Level: q.Level, Bounds: regionBounds, Limit: 8,
	})
	if err != nil || bounded.AuthorityCountsScope != v1.AuthorityCountTileWindow ||
		!slices.Equal(bounded.AuthorityCounts, eastRegion.AuthorityCounts) {
		t.Fatalf("exact bounded authority distribution: %+v %v", bounded, err)
	}
	regional.X, regional.Width = 0, 1
	emptyRegion, err := west.SpatialTiles(cluster.ctx, regional)
	if err != nil || emptyRegion.AuthorityCounts == nil || len(emptyRegion.AuthorityCounts) != 0 || emptyRegion.LogicalCount != 2 {
		t.Fatalf("empty window must carry an explicit regional zero distribution: %+v %v", emptyRegion, err)
	}
	if err := west.WatchSpatialTiles(cluster.ctx, regional, func(v1.SpatialTileFrame, v1.SpatialTilePage) error { return nil }); !errors.Is(err, v1.ErrUnsupported) {
		t.Fatalf("expensive regional census should be finite: %v", err)
	}
	t.Logf("exact regional authority at committed revision %d: East tile window east=1, empty tile window=0, whole Space=2", eastRegion.Revision)
	afterOutage := readKinds(west, otherRow.Revision, 2, 1, 1)
	stillOne := awaitCommittedTiles(t, cluster, west, subject, otherRow.Revision, 8)
	if !stillOne.SampledAt.After(outage) || stillOne.StorageCluster != stagedKind.StorageCluster {
		t.Fatalf("kind query lost durable identity during outage: %+v", stillOne)
	}
	if !afterOutage.SampledAt.After(outage) || afterOutage.StorageCluster != committedKinds.StorageCluster {
		t.Fatalf("outage classification had wrong age or lineage: %+v", afterOutage)
	}
	t.Log("Same-revision kind counts kept the single subject through Ready, commit and East outage, then added one unconfigured type")
	t.Log("Authority distribution was empty before spawn and counted East=1 West=1 in a later same-revision sample")
	t.Log("Verified Worker projections; committed authority West=1 East=0 at Ready and West=0 East=1 after commit; East=1 during its outage; the West source served East filtered range and delta")
}

func TestCommittedSpatialTilesFailOverToSameStorageProvider(t *testing.T) {
	cluster := startAuthorityCluster(t, func(cfg *mesh.Config) {
		cfg.SpatialTileDepth = 4
		cfg.CommittedSpatialTileKinds = []string{"unpopulated", "committed-tiles-subject", "provider-failover"}
	})
	address := authorityAddresses(t, 2)
	cluster.westProcess.stop()
	cluster.eastProcess.stop()
	start := func(node foundation.NodeID, port string) *serviceProcess {
		t.Helper()
		return cluster.startWorkerAtStore("tiles-failover-"+string(node), node, cluster.store,
			"-management-listen", port, "-management-committed-tiles")
	}
	cluster.westProcess = start("west", address[0])
	cluster.eastProcess = start("east", address[1])
	west, east := committedTileClient(t, cluster, address[0]), committedTileClient(t, cluster, address[1])
	backend, err := studio.NewCluster([]v1.Backend{west, east})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(studio.New(cluster.ctx, backend, nil, time.Second).Handler(http.NotFoundHandler()))
	defer server.Close()
	caps, err := backend.Capabilities(cluster.ctx)
	if err != nil {
		t.Fatal(err)
	}
	q := v1.TileQuery{World: caps.WorldID, Space: caps.Spaces[0].ID, Level: 2, Width: 4, Height: 4, Committed: true}
	subject := cluster.spawn(cluster.east, "provider-failover", 8)
	before := awaitCommittedTiles(t, cluster, backend, q, 0, 8)
	if !slices.ContainsFunc(before.Sources, func(source v1.SpatialTileSource) bool { return source.WorkerID == "west" }) {
		t.Fatalf("primary was not the actual initial provider: %+v", before.Sources)
	}
	replica := awaitCommittedTiles(t, cluster, east, q, int64(before.Revision), 8)
	if replica.StorageCluster != before.StorageCluster {
		t.Fatalf("two providers do not observe the same store: primary=%d backup=%d", before.StorageCluster, replica.StorageCluster)
	}
	if os.Getenv("WF_STUDIO_COMMITTED_TILES_E2E") == "1" {
		runCommittedTilesBrowser(t, cluster, address, true, nil)
		return
	}
	streamCtx, cancel := context.WithTimeout(cluster.ctx, 12*time.Second)
	defer cancel()
	url := server.URL + "/studio/v1/spatial/tiles/watch?instance=" + caps.InstanceID +
		"&world=" + string(q.World) + "&space=" + string(q.Space) + "&view=committed&level=2&width=4&height=4"
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("actual committed stream returned HTTP %d", response.StatusCode)
	}
	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 4096), v1.MaxPayload)
	frame := func() v1.SpatialTileFrame {
		t.Helper()
		var row v1.SpatialTileFrame
		if !scanner.Scan() {
			t.Fatalf("committed stream closed during provider switch: %v", scanner.Err())
		}
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		return row
	}
	first := frame()
	if first.Type != "snapshot" || first.Page.Sources[0].WorkerID != "west" {
		t.Fatalf("initial stream frame did not come from West: %+v", first)
	}
	awaitCommittedTiles(t, cluster, east, q, int64(first.Page.Revision), 8)
	cluster.westProcess.stop()
	for range 6 {
		next := frame()
		if next.Page.Sources[0].WorkerID != "east" {
			continue
		}
		if next.Type != "snapshot" || next.Sequence <= first.Sequence || next.StreamID != first.StreamID ||
			next.Page.InstanceID != first.Page.InstanceID || next.Page.StorageCluster != first.Page.StorageCluster ||
			next.Page.Revision < first.Page.Revision || !next.Page.Matches(q, caps.InstanceID) || next.Page.LogicalCount != 1 {
			t.Fatalf("provider switch lacked a valid same-stream aggregate baseline: %+v", next)
		}
		cancel()
		move := moveRequest("provider-failover-east-motion", subject.Entity, 18)
		cluster.awaitCommand(cluster.east, move)
		committed, err := geometryAuthorityStore(cluster).GetActive(cluster.ctx, subject.Entity)
		if err != nil {
			t.Fatal(err)
		}
		var updated v1.SpatialTilePage
		waitFor(t, cluster.ctx, "a fresh API sample from East after primary outage", func(ctx context.Context) error {
			read, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.Replace(url, "/watch?", "?", 1), nil)
			if err != nil {
				return err
			}
			reply, err := server.Client().Do(read)
			if err != nil {
				return err
			}
			defer reply.Body.Close()
			if err := json.NewDecoder(reply.Body).Decode(&updated); err != nil {
				return err
			}
			if reply.StatusCode != http.StatusOK || !updated.Matches(q, caps.InstanceID) ||
				updated.Sources[0].WorkerID != "east" || updated.StorageCluster != before.StorageCluster ||
				updated.Revision < uint64(committed.Revision) || updated.Revision < next.Page.Revision || updated.LogicalCount != 1 {
				return fmt.Errorf("backup did not continue reading committed state: %+v", updated)
			}
			for _, tile := range updated.Tiles {
				if tile.LogicalCount == 1 && tile.Bounds.Owns(foundation.Vec2{X: 18}) {
					return nil
				}
			}
			return fmt.Errorf("movement was absent from the backup aggregate")
		})
		t.Logf("Same Storage cluster %d advanced committed revisions %d → %d → %d during one logical entity and provider failover",
			updated.StorageCluster, first.Page.Revision, next.Page.Revision, updated.Revision)
		return
	}
	t.Fatal("the configured backup did not take over within six live frames")
}

func committedTileClient(t *testing.T, cluster *authorityCluster, port string) *v1.Client {
	t.Helper()
	client, err := v1.NewClient("http://"+port, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

type committedPlacementFrame struct {
	frame    v1.SpatialTileFrame
	received time.Time
}

func tileContainsOnly(page v1.SpatialTilePage, x float64) bool {
	if page.LogicalCount != 1 || page.StorageCluster == 0 || page.Consistency != v1.TileConsistencyCommitted ||
		page.Coverage != v1.TileCoverageComplete {
		return false
	}
	referenced := false
	for _, tile := range page.Tiles {
		if tile.Bounds.Owns(foundation.Vec2{X: x}) {
			referenced = tile.LogicalCount == 1
		} else if tile.LogicalCount != 0 {
			return false
		}
	}
	return referenced
}

func readHandoffCommit(t *testing.T, cluster *authorityCluster, west, east *v1.Client, q v1.TileQuery,
	id foundation.EntityID, migration string, epoch foundation.Epoch,
) v1.Event {
	t.Helper()
	query := v1.EventQuery{World: q.World, Space: q.Space, Entity: id, Type: "authority.handoff.stage", MigrationID: migration}
	var found v1.Event
	waitFor(t, cluster.ctx, "native COMMITTED event for the streamed placement", func(ctx context.Context) error {
		for _, client := range []*v1.Client{west, east} {
			page, err := client.Events(ctx, query)
			if err != nil {
				return err
			}
			for _, event := range page.Events {
				payload, _ := event.Payload.(map[string]any)
				if event.EventOrigin == v1.NativeRuntimeEvent && event.Epoch == epoch &&
					event.MigrationID == migration && payload["stage"] == "COMMITTED" && !event.Timestamp.IsZero() {
					found = event
					return nil
				}
			}
		}
		return errors.New("native committed handoff was not published")
	})
	return found
}

func awaitCommittedTiles(t *testing.T, cluster *authorityCluster, reader v1.SpatialTileReader, q v1.TileQuery, revision int64, x float64) v1.SpatialTilePage {
	t.Helper()
	var page v1.SpatialTilePage
	waitFor(t, cluster.ctx, "committed Space agrees with authoritative entity placement", func(ctx context.Context) error {
		var err error
		page, err = reader.SpatialTiles(ctx, q)
		if err != nil {
			return err
		}
		if page.LogicalCount != 1 || page.Revision < uint64(revision) || page.StorageCluster == 0 ||
			page.Consistency != v1.TileConsistencyCommitted || page.Coverage != v1.TileCoverageComplete || !page.Matches(q, "") {
			return fmt.Errorf("unexpected durable revision or count: revision=%d count=%d", page.Revision, page.LogicalCount)
		}
		position := foundation.Vec2{X: x}
		for _, tile := range page.Tiles {
			var want uint64
			if tile.Bounds.Owns(position) {
				want = 1
			}
			if tile.LogicalCount != want {
				return fmt.Errorf("tile %d,%d count=%d, want %d", tile.X, tile.Y, tile.LogicalCount, want)
			}
		}
		return nil
	})
	return page
}

func awaitEmptyAuthorityTiles(t *testing.T, cluster *authorityCluster, reader v1.SpatialTileReader, q v1.TileQuery, revision int64) {
	t.Helper()
	waitFor(t, cluster.ctx, "no committed logical entities for "+string(q.AuthorityNode), func(ctx context.Context) error {
		page, err := reader.SpatialTiles(ctx, q)
		if err != nil {
			return err
		}
		if page.Revision < uint64(revision) || page.LogicalCount != 0 || page.ProjectedCount != 0 || !page.Matches(q, "") {
			return fmt.Errorf("nonempty or stale authority result: %+v", page)
		}
		return nil
	})
}

func TestCommittedSpatialTilesReadEffectiveCompactMotion(t *testing.T) {
	cluster := startAuthorityCluster(t, func(cfg *mesh.Config) {
		cfg.SpatialTileDepth = 4
		cfg.CommittedSpatialTileKinds = []string{"compact-tiles-mover"}
		cfg.DurableStickyOwnership, cfg.ScopedWorkIndex, cfg.StickyMotionPages = true, true, true
	})
	address := authorityAddresses(t, 1)[0]
	cluster.westProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("committed-tiles-compact", "west", cluster.store,
		"-management-listen", address, "-management-committed-tiles")
	client := committedTileClient(t, cluster, address)
	capabilities, err := client.Capabilities(cluster.ctx)
	if err != nil || slices.Contains(capabilities.Diagnostics, v1.CommittedTileLastChangedLeavesMetric) ||
		!slices.Contains(capabilities.Queries, v1.CommittedSpatialTileMoversQuery) {
		t.Fatalf("compact-only materializer advertised incremental tile metrics: %v", err)
	}

	if slices.Contains(capabilities.Queries, v1.CommittedSpatialTilePlanMoversQuery) {
		t.Fatal("the FixedTick durable Runtime advertised the planned-mover population")
	}
	actor := cluster.spawn(cluster.west, "compact-tiles-mover", -0.04)
	kv, _ := failoverStore(t, cluster.config, []string{cluster.store})
	namespace := authority.Namespace(cluster.config.World, cluster.config.Space)
	store, err := authority.OpenExistingMotionPageTopology(cluster.ctx, kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	q := v1.TileQuery{World: cluster.config.World, Space: cluster.config.Space, Level: 2, Width: 4, Height: 4, Committed: true}
	first := awaitCommittedTiles(t, cluster, client, q, 0, -0.04)
	moving := q
	moving.Population = v1.TileCommittedMovers
	stationary, err := client.SpatialTiles(cluster.ctx, moving)
	if err != nil || stationary.LogicalCount != 0 || stationary.Population != v1.TileCommittedMovers {
		t.Fatalf("stationary committed subject appeared as a mover: %+v %v", stationary, err)
	}
	velocity := mesh.CommandRequest{ID: "committed-compact-velocity", Command: entity.Command{
		Target: actor.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 1},
	}}
	cluster.awaitCommand(cluster.west, velocity)
	key := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + fmt.Sprintf("/motion-records/v1/%x", actor.Entity)
	var effective authority.Record
	waitFor(t, cluster.ctx, "compact base remains west while motion is east", func(ctx context.Context) error {
		record, placement, err := store.GetActivePlacement(ctx, actor.Entity)
		if err != nil {
			return err
		}
		if placement.Cell != "east" || record.State.Position.X <= 0 {
			return fmt.Errorf("effective position %g in %s has not crossed the boundary", record.State.Position.X, placement.Cell)
		}
		row, found := historicalMotionPageKey(t, cluster, ctx, key, record.Revision)
		if !found {
			return fmt.Errorf("physical compact base is missing")
		}
		var base authority.Record
		if err := json.Unmarshal(row.Data, &base); err != nil {
			return err
		}
		if base.State.Position.X >= 0 || row.Revision >= record.Revision {
			return fmt.Errorf("expected motion page to differ from physical base: base %g, effective %g", base.State.Position.X, record.State.Position.X)
		}
		effective = record
		return nil
	})
	current := awaitCommittedTiles(t, cluster, client, q, effective.Revision, effective.State.Position.X)
	if current.Revision <= first.Revision || effective.Authority.Node != "west" {
		t.Fatalf("motion-only tile change lost revision or sticky authority: %+v", effective)
	}
	filtered := q
	filtered.Kind = "compact-tiles-mover"
	awaitCommittedTiles(t, cluster, client, filtered, effective.Revision, effective.State.Position.X)
	eastMovers := awaitCommittedTiles(t, cluster, client, moving, effective.Revision, effective.State.Position.X)
	moving.X, moving.Width = 2, 2
	eastWindow, err := client.SpatialTiles(cluster.ctx, moving)
	if err != nil || eastWindow.LogicalCount != 1 || eastWindow.Population != v1.TileCommittedMovers ||
		!eastWindow.Matches(moving, capabilities.InstanceID) {
		t.Fatalf("active committed mover was not located in the East window: %+v %v", eastWindow, err)
	}
	q.X, q.Width, q.GroupKind = 2, 2, true
	groups, err := client.SpatialTiles(cluster.ctx, q)
	if err != nil || groups.KindCounts == nil || groups.KindCounts.Other != 0 || groups.Revision < current.Revision ||
		!slices.Equal(groups.KindCounts.Kinds, []v1.SpatialTileKindCount{{Kind: "compact-tiles-mover", Count: 1}}) {
		t.Fatalf("compact motion did not relocate the indexed kind: %+v %v", groups, err)
	}
	q.GroupKind, q.GroupAuthority, q.RegionalAuthority = false, true, true
	regional, err := client.SpatialTiles(cluster.ctx, q)
	if err != nil || regional.Revision < current.Revision ||
		!slices.Equal(regional.AuthorityCounts, []v1.SpatialAuthorityCount{{NodeID: "west", Count: 1}}) ||
		regional.SpatialWorkerCounts == nil ||
		!slices.Equal(regional.SpatialWorkerCounts.Workers, []v1.SpatialAuthorityCount{{NodeID: "east", Count: 1}}) {
		t.Fatalf("regional stats must independently resolve committed authority and the current Cell owner: %+v %v", regional, err)
	}
	t.Logf("exact regional committed revision %d: configured Tile Cell Worker east=1, sticky authority west=1", regional.Revision)
	overview, err := client.WorldOverview(cluster.ctx, q.World)
	want := []v1.WorldCellPopulation{{Cell: "east", Worker: "east", SpatialCount: 1}, {Cell: "west", Worker: "west", AuthorityCount: 1}}
	if err != nil || len(overview.Spaces) != 1 || overview.Spaces[0].Revision < current.Revision ||
		!slices.Equal(overview.Spaces[0].CellPopulations, want) || overview.Spaces[0].CommittedMovers == nil ||
		*overview.Spaces[0].CommittedMovers != 1 || overview.Spaces[0].PlannedMovers != nil {
		t.Fatalf("physical Cell, sticky authority and velocity movers differ in the committed sample: %+v %v", overview, err)
	}
	wantWorkers := []v1.WorldWorkerPopulation{{Worker: "east", SpatialCount: 1}, {Worker: "west", AuthorityCount: 1}}
	if !slices.Equal(overview.Spaces[0].WorkerPopulations, wantWorkers) {
		t.Fatalf("compact motion did not use the same committed topology in Worker totals: %+v", overview)
	}
	t.Log("Verified the committed tile, kind and Cell census follow effective compact motion while the base record and authority remain West")
	timer := mesh.TimerRequest{ID: "compact-count-timer", At: time.Now().UTC().Add(10 * time.Second),
		Command: haCommand(actor.Entity, "", "arrived", "yes").Command}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	timerQuery := q
	timerQuery.GroupAuthority, timerQuery.RegionalAuthority, timerQuery.GroupTimers = false, false, true
	waitFor(t, cluster.ctx, "committed compact timer counts in East", func(ctx context.Context) error {
		sample, err := client.WorldOverview(ctx, q.World)
		if err != nil {
			return err
		}
		if len(sample.Spaces) != 1 || !persistentCellTimersEqual(sample.Spaces[0].PersistentTimers, 1, 0) {
			return fmt.Errorf("timer not counted at its live target: %+v", sample)
		}
		east, err := client.SpatialTiles(ctx, timerQuery)
		if err != nil || east.RegionalPersistentTimers == nil || *east.RegionalPersistentTimers != 1 {
			return fmt.Errorf("timer not counted in the East window: %+v %v", east, err)
		}
		west := timerQuery
		west.X = 0
		outside, err := client.SpatialTiles(ctx, west)
		if err != nil || outside.RegionalPersistentTimers == nil || *outside.RegionalPersistentTimers != 0 {
			return fmt.Errorf("timer counted outside its actual window: %+v %v", outside, err)
		}
		t.Logf("regional timer indexed at real East position and not in West, committed revision %d", east.Revision)
		return nil
	})
	var settledRevision uint64
	waitFor(t, cluster.ctx, "real compact timer settles", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, actor.Entity)
		if err != nil {
			return err
		}
		if len(row.Timers) != 0 || string(row.State.Components["arrived"].Data) != "yes" || row.Revision <= 0 {
			return errors.New("persistent timer did not settle through the real runtime")
		}
		settledRevision = uint64(row.Revision)
		return nil
	})
	// Subsequent motion advances the authority record. The aggregate only
	// needs to reach the first proven settlement, not the newest motion tick.
	waitFor(t, cluster.ctx, "committed compact timer clears after firing", func(ctx context.Context) error {
		sample, err := client.WorldOverview(ctx, q.World)
		if err != nil {
			return err
		}
		if len(sample.Spaces) != 1 || sample.Spaces[0].Revision < settledRevision ||
			!persistentCellTimersEqual(sample.Spaces[0].PersistentTimers, 0, 0) {
			return fmt.Errorf("timer counts have not cleared at settled revision %d: %+v", settledRevision, sample)
		}
		page, err := client.SpatialTiles(ctx, timerQuery)
		if err != nil || page.Revision < settledRevision || page.RegionalPersistentTimers == nil || *page.RegionalPersistentTimers != 0 {
			return fmt.Errorf("settled timer remained in the East tile window: %+v %v", page, err)
		}
		t.Logf("real timer settlement observed as zero in East, committed revision %d", page.Revision)
		return nil
	})
	ctx, cancel := context.WithTimeout(cluster.ctx, 16*time.Second)
	defer cancel()
	ready := make(chan struct{})
	cleared := make(chan uint64, 1)
	finished := make(chan error, 1)
	streamClient, err := v1.NewClient("http://"+address, &http.Client{Transport: cluster.client.Transport})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		finished <- streamClient.WithInstance(capabilities.InstanceID).WatchSpatialTiles(ctx, moving, func(frame v1.SpatialTileFrame, page v1.SpatialTilePage) error {
			if frame.Sequence == 1 && frame.Type == "snapshot" && page.LogicalCount == 1 {
				close(ready)
			}
			if frame.Type == "delta" && page.LogicalCount == 0 && page.Revision > eastMovers.Revision {
				select {
				case cleared <- page.Revision:
				default:
				}
			}
			return nil
		})
	}()
	select {
	case <-ready:
	case err := <-finished:
		t.Fatalf("committed mover stream did not establish a live baseline: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	velocity.ID = "committed-compact-velocity-stop"
	velocity.Command.Vector = foundation.Vec2{}
	cluster.awaitCommand(cluster.west, velocity)
	select {
	case revision := <-cleared:
		t.Logf("actual stop moved the committed mover population 1 to 0, streamed revision %d", revision)
	case err := <-finished:
		t.Fatalf("committed mover stream did not observe the stop: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
}

func persistentCellTimersEqual(got *v1.WorldPersistentTimerPopulation, east, west uint64) bool {
	return got != nil && got.Total == east+west && slices.Equal(got.Cells, []v1.WorldCellPersistentTimers{
		{Cell: "east", Count: east}, {Cell: "west", Count: west},
	})
}

func requirePersistentCellTimers(t *testing.T, got *v1.WorldPersistentTimerPopulation, east, west uint64) {
	t.Helper()
	if !persistentCellTimersEqual(got, east, west) {
		t.Fatalf("wrong persistent timer population: got %+v, want East %d, West %d", got, east, west)
	}
}

func requireCommittedTilesCLI(t *testing.T, cluster *authorityCluster, port string, expected v1.SpatialTilePage) {
	t.Helper()
	executable := filepath.Join(cluster.work, "wfctl-committed-tiles")
	build := exec.CommandContext(cluster.ctx, "go", "build", "-o", executable, "./cmd/wfctl")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, output)
	}
	command := exec.CommandContext(cluster.ctx, executable, "worlds", "overview", "-runtime", "http://"+port, "-committed")
	data, err := command.CombinedOutput()
	var page v1.SpatialTilePage
	if err != nil || json.Unmarshal(data, &page) != nil || page.StorageCluster != expected.StorageCluster ||
		page.Revision < expected.Revision || page.Consistency != v1.TileConsistencyCommitted || page.LogicalCount != 1 || len(page.Tiles) != 1 {
		t.Fatalf("wfctl did not read the committed Space: %v %s", err, data)
	}
	overviewCommand := exec.CommandContext(cluster.ctx, executable, "worlds", "overview", "-runtime", "http://"+port, "-all-spaces")
	overviewOutput, err := overviewCommand.CombinedOutput()
	var overview v1.WorldOverview
	if err != nil || json.Unmarshal(overviewOutput, &overview) != nil || !overview.Matches(expected.WorldID, "") ||
		len(overview.Spaces) != 1 || overview.KnownCount != 1 || overview.Spaces[0].Revision < expected.Revision ||
		overview.Spaces[0].OpenObservers != nil {
		t.Fatalf("wfctl did not read the actual committed World population: %v %s", err, overviewOutput)
	}
	requirePersistentCellTimers(t, overview.Spaces[0].PersistentTimers, 1, 0)
	grouped := exec.CommandContext(cluster.ctx, executable, "worlds", "overview", "-runtime", "http://"+port, "-committed", "-group-kinds")
	groups, err := grouped.CombinedOutput()
	page = v1.SpatialTilePage{}
	if err != nil || json.Unmarshal(groups, &page) != nil || page.KindCounts == nil || page.KindCounts.Other != 0 ||
		page.StorageCluster != expected.StorageCluster || page.LogicalCount != 1 ||
		!slices.Contains(page.KindCounts.Kinds, v1.SpatialTileKindCount{Kind: "committed-tiles-subject", Count: 1}) {
		t.Fatalf("wfctl did not read committed entity classification: %v %s", err, groups)
	}
	typed := exec.CommandContext(cluster.ctx, executable, "worlds", "tiles", "-runtime", "http://"+port,
		"-committed", "-kind", "committed-tiles-subject")
	typedData, err := typed.CombinedOutput()
	page = v1.SpatialTilePage{}
	if err != nil || json.Unmarshal(typedData, &page) != nil || page.EntityKind != "committed-tiles-subject" ||
		page.StorageCluster != expected.StorageCluster || page.LogicalCount != 1 || len(page.Tiles) != 1 {
		t.Fatalf("wfctl did not read kind-filtered committed density: %v %s", err, typedData)
	}
	for _, window := range []struct {
		x     string
		count []v1.SpatialAuthorityCount
	}{{"0", []v1.SpatialAuthorityCount{}}, {"1", []v1.SpatialAuthorityCount{{NodeID: "east", Count: 1}}}} {
		command := exec.CommandContext(cluster.ctx, executable, "worlds", "tiles", "-runtime", "http://"+port,
			"-group-region-authority", "-level", "1", "-tile-x", window.x, "-tiles-high", "2")
		output, err := command.CombinedOutput()
		var distributed v1.SpatialTilePage
		if err != nil || json.Unmarshal(output, &distributed) != nil || distributed.LogicalCount != 1 ||
			distributed.AuthorityCountsScope != v1.AuthorityCountTileWindow || !slices.Equal(distributed.AuthorityCounts, window.count) {
			t.Fatalf("wfctl regional authority census for x=%s: %v %s", window.x, err, output)
		}
	}
	regionTimers := exec.CommandContext(cluster.ctx, executable, "worlds", "tiles", "-runtime", "http://"+port,
		"-group-region-timers", "-level", "1", "-tile-x", "1", "-tiles-high", "2")
	timerData, err := regionTimers.CombinedOutput()
	page = v1.SpatialTilePage{}
	if err != nil || json.Unmarshal(timerData, &page) != nil || page.RegionalPersistentTimers == nil || *page.RegionalPersistentTimers != 1 {
		t.Fatalf("wfctl did not read the committed regional timer: %v %s", err, timerData)
	}
	moverCommand := exec.CommandContext(cluster.ctx, executable, "worlds", "tiles", "-runtime", "http://"+port,
		"-population", v1.TileCommittedMovers)
	moverData, err := moverCommand.CombinedOutput()
	page = v1.SpatialTilePage{}
	if err != nil || json.Unmarshal(moverData, &page) != nil || page.Population != v1.TileCommittedMovers ||
		page.Consistency != v1.TileConsistencyCommitted {
		t.Fatalf("wfctl did not read the committed mover census: %v %s", err, moverData)
	}
	for _, node := range []struct {
		id    foundation.NodeID
		count uint64
	}{{"east", 1}, {"west", 0}} {
		command := exec.CommandContext(cluster.ctx, executable, "worlds", "overview", "-runtime", "http://"+port, "-authority", string(node.id))
		data, err := command.CombinedOutput()
		page = v1.SpatialTilePage{}
		if err != nil || json.Unmarshal(data, &page) != nil || page.AuthorityNode != node.id ||
			page.StorageCluster != expected.StorageCluster || page.LogicalCount != node.count || len(page.Tiles) != 1 || page.Tiles[0].LogicalCount != node.count {
			t.Fatalf("wfctl did not filter durable authority %s: %v %s", node.id, err, data)
		}
	}

}

type committedTileMetricSnapshot struct {
	cache          [2]uint64
	delay          uint64
	materializedAt time.Time
}

func readCommittedTileMetrics(t *testing.T, cluster *authorityCluster, client *v1.Client) committedTileMetricSnapshot {
	t.Helper()
	caps, err := client.Capabilities(cluster.ctx)
	if err != nil {
		t.Fatal(err)
	}
	metrics, err := client.Diagnostics(cluster.ctx, cluster.config.World, cluster.config.Space)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{v1.CommittedTileCacheHitsMetric, v1.CommittedTileCacheMissesMetric, v1.CommittedTileMaterializationDelayMetric}
	var result committedTileMetricSnapshot
	for i, name := range names {
		if !slices.Contains(caps.Diagnostics, name) {
			t.Fatalf("committed cache diagnostic not advertised: %s", name)
		}
		index := slices.IndexFunc(metrics, func(metric v1.Metric) bool { return metric.Name == name })
		if index == -1 && i == 2 {
			continue
		}
		if index == -1 {
			t.Fatalf("committed cache metric unavailable: %s", name)
		}
		metric := metrics[index]
		value, err := strconv.ParseUint(metric.Value, 10, 64)
		if err != nil || metric.Scope != string(caps.WorkerID) || metric.Source != "authority.committed_tiles" ||
			metric.InstanceID != caps.InstanceID || metric.SampledAt.IsZero() {
			t.Fatalf("invalid committed cache metric provenance: %+v %v", metric, err)
		}
		if i < 2 && metric.Type == "counter" && metric.Unit == "query" {
			result.cache[i] = value
		} else if i == 2 && metric.Type == "gauge" && metric.Unit == "nanosecond" {
			result.delay, result.materializedAt = value, metric.SampledAt
		} else {
			t.Fatalf("invalid committed cache metric dimension: %+v", metric)
		}
	}
	return result
}

func waitForCommittedRevisionLag(t *testing.T, cluster *authorityCluster, client *v1.Client) {
	t.Helper()
	caps, err := client.Capabilities(cluster.ctx)
	if err != nil || !slices.Contains(caps.Diagnostics, v1.CommittedTileRevisionLagMetric) {
		t.Fatalf("missing committed revision lag capability: %v", err)
	}
	waitFor(t, cluster.ctx, "commit materialization catches up to the selected revision", func(ctx context.Context) error {
		metrics, err := client.Diagnostics(ctx, cluster.config.World, cluster.config.Space)
		if err != nil {
			return err
		}
		for _, sample := range metrics {
			if sample.Name == v1.CommittedTileRevisionLagMetric && sample.Type == "gauge" && sample.Unit == "revision" &&
				sample.Source == "authority.committed_tiles" && sample.InstanceID == caps.InstanceID &&
				sample.Value == "0" && !sample.SampledAt.IsZero() {
				return nil
			}
		}
		return errors.New("committed revision lag has no current caught-up sample")
	})
}

func waitForTileMetric(t *testing.T, cluster *authorityCluster, client *v1.Client, name, want, worker, origin string) {
	t.Helper()
	caps, err := client.Capabilities(cluster.ctx)
	if err != nil || !slices.Contains(caps.Diagnostics, name) {
		t.Fatalf("missing active tile diagnostics capability %s: %+v %v", name, caps, err)
	}
	waitFor(t, cluster.ctx, "active tile diagnostic sample", func(ctx context.Context) error {
		metrics, err := client.Diagnostics(ctx, cluster.config.World, cluster.config.Space)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(metrics, func(sample v1.Metric) bool {
			return sample.Name == name && sample.Value == want && sample.Unit == "tile" && sample.Type == "gauge" &&
				sample.Scope == worker && sample.Source == origin && sample.InstanceID == caps.InstanceID && !sample.SampledAt.IsZero()
		}) {
			return fmt.Errorf("expected %s=%s from %s; got %+v", name, want, worker, metrics)
		}
		return nil
	})
}

func runCommittedTilesBrowser(t *testing.T, cluster *authorityCluster, management []string, failover bool, receipt *v1.ReceiptEvent) {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	origin := startCommittedTilesStudio(t, cluster, management, root)
	stop := cluster.eastProcess
	if failover {
		stop = cluster.westProcess
	}
	failure := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/stop-provider-test-worker" {
			http.NotFound(w, r)
			return
		}
		stop.stop()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer failure.Close()
	args := []string{"--prefix", "web/studio", "run", "e2e"}
	if artifacts := os.Getenv("WF_STUDIO_COMMITTED_TILES_ARTIFACTS"); artifacts != "" {
		args = append(args, "--", "--output", filepath.Join(artifacts, t.Name()))
	}
	browser := exec.CommandContext(cluster.ctx, "npm", args...)
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_COMMITTED_TILES_ORIGIN="+origin,
		"WF_STUDIO_COMMITTED_TILES_OUTAGE="+failure.URL+"/stop-provider-test-worker")
	if failover {
		browser.Env = append(browser.Env, "WF_STUDIO_COMMITTED_TILES_PROVIDER_FAILOVER=1")
	}
	if receipt != nil {
		browser.Env = append(browser.Env, "WF_STUDIO_COMMITTED_TILES_ENTITY="+strconv.FormatUint(uint64(receipt.EntityID), 10),
			"WF_STUDIO_COMMITTED_TILES_COMMAND="+receipt.CommandID, "WF_STUDIO_COMMITTED_TILES_RECEIPT="+receipt.ID)
	}
	if output, err := browser.CombinedOutput(); err != nil {
		t.Fatalf("real committed tile Chromium: %v %s", err, output)
	} else {
		t.Logf("real committed tile Chromium: %s", output)
	}
}

func startCommittedTilesStudio(t *testing.T, cluster *authorityCluster, management []string, root string) string {
	t.Helper()
	address := authorityAddresses(t, 1)[0]
	origin := "http://" + address
	startService(t, cluster.work, "studio-committed-tiles", filepath.Join(root, "web/studio/.build/studiod"),
		"-listen", address,
		"-runtime", "http://"+management[0], "-runtime", "http://"+management[1],
		"-assets", filepath.Join(root, "web/studio/dist"))
	waitForStudioCapabilities(t, cluster.ctx, cluster.client, origin)
	return origin
}
