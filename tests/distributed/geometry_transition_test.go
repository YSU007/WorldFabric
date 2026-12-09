package distributed_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestStagedGeometrySplitMergeSurvivesLostPublicationACK(t *testing.T) {
	c := startGeometryCluster(t)
	const splitID, mergeID = "staged-native-split", "staged-native-merge"
	lostMergeACK := startEtcdPutGate(t, c.store, geometryReceiptSuffix(mergeID), 0, true)
	mergeGate := startEtcdPutGate(t, lostMergeACK.endpoint, geometryReceiptSuffix(mergeID), 0, false)
	splitGate := startEtcdPutGate(t, mergeGate.endpoint, geometryReceiptSuffix(splitID), 0, false)
	c.westProcess.stop()
	c.eastProcess.stop()
	addresses := authorityAddresses(t, 4)
	middle := "http://" + addresses[0]
	var management []*v1.Client
	for i, node := range []string{"west", "east", "middle"} {
		endpoint := []string{c.west, c.east, middle}[i]
		startGeometryWorker(c, "staged-native-"+node, node, endpoint, splitGate.endpoint, "-management-listen", addresses[i+1])
		api, err := v1.NewClient("http://"+addresses[i+1], c.client)
		if err != nil {
			t.Fatal(err)
		}
		management = append(management, api)
	}
	store := geometryAuthorityStore(c)
	kv, err := authoritykv.NewEtcd([]string{c.store}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(authority.Namespace(c.config.World, c.config.Space)))
	receiptRevision := func(id string) int64 {
		t.Helper()
		row, found, err := kv.Get(c.ctx, prefix+geometryReceiptSuffix(id))
		if err != nil || !found || row.Revision <= 0 {
			t.Fatalf("no real geometry receipt for %s: %v %t %v", id, row.Revision, found, err)
		}
		return row.Revision
	}
	eventPages := func(ctx context.Context, id string, cursors []v1.EventCursor) ([]v1.EventPage, error) {
		var pages []v1.EventPage
		for index, api := range management {
			query := v1.EventQuery{World: c.config.World, Space: c.config.Space,
				Type: runtimeevents.GeometryPublished, CorrelationID: id}
			if cursors != nil {
				query.After = cursors[index]
			}
			page, err := api.Events(ctx, query)
			if err != nil {
				return nil, err
			}
			pages = append(pages, page)
		}
		return pages, nil
	}

	// Both cohorts start on west and share a physical Chunk. The split cuts
	// through that Chunk and changes only the authority of the moved cohort.
	const cohortSize = 64
	const westX, middleX, eastX, cutX = -14., -10., 8., -13.
	positions := make(map[foundation.EntityID]float64, 2*cohortSize+1)
	var retained, moved foundation.EntityID
	for i := range cohortSize {
		left := c.spawn(c.west, fmt.Sprintf("staged-retained-%d", i), westX)
		right := c.spawn(c.west, fmt.Sprintf("staged-moved-%d", i), middleX)
		positions[left.Entity], positions[right.Entity] = westX, middleX
		if i == 0 {
			retained, moved = left.Entity, right.Entity
		}
	}
	east := c.spawn(c.east, "staged-unaffected-east", eastX)
	positions[east.Entity] = eastX
	if len(positions) != 2*cohortSize+1 {
		t.Fatalf("duplicate entity IDs in geometry fixture: %d distinct IDs", len(positions))
	}
	for _, id := range []foundation.EntityID{retained, moved} {
		c.awaitCommand(c.west, haCommand(id, "geometry-state", "before-split", "preserve"))
		timer := mesh.TimerRequest{
			ID:      "geometry-timer",
			At:      time.Now().UTC().Add(time.Hour),
			Command: haCommand(id, "", "geometry-arrival", "reached").Command,
		}
		if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
			t.Fatal(err)
		}
	}
	before := readGeometryRecords(t, c.ctx, store, len(positions))
	for _, id := range []foundation.EntityID{retained, moved} {
		if len(before[id].Timers) != 1 || string(before[id].State.Components["before-split"].Data) != "preserve" {
			t.Fatalf("state or timer was not seeded for %d: %+v", id, before[id])
		}
	}
	chunkID := world.ChunkID{World: c.config.World, Space: c.config.Space, GridCoord: foundation.GridCoord{X: -2}}
	payload := []byte("persistent terrain crossing the split")
	var terrain mesh.ChunkWriteResponse
	err = c.adminCall(c.ctx, c.west, mesh.ChunkWritePath, mesh.ChunkWriteRequest{ID: chunkID, Data: payload}, &terrain)
	if err != nil || terrain.Version != 1 {
		t.Fatalf("seed terrain: version=%d, %v", terrain.Version, err)
	}
	checkChunk := func(endpoint string) {
		t.Helper()
		var actual mesh.ChunkReadResponse
		err := c.call(c.ctx, endpoint, mesh.ChunkReadPath, mesh.ChunkReadRequest{ID: chunkID}, &actual)
		if err != nil || actual.ID != chunkID || actual.Version != terrain.Version || !slices.Equal(actual.Data, payload) {
			t.Fatalf("terrain changed on %s: %+v, %v", endpoint, actual, err)
		}
	}
	c.awaitTopologyViews(c.east, positions)

	initial := c.topology(c.east)
	// The plans exceed the atomic transaction budget with Staged unset.
	split := geometrySplitPlan(initial, splitID, cutX)

	checkFreeze := func(old mesh.Topology, plan mesh.TopologyPlan, name string) {
		t.Helper()
		progress, err := store.TopologyProgress(c.ctx)
		if err != nil || progress.ID != plan.ID || progress.ExpectedVersion != old.Version ||
			progress.Phase != "staging" || progress.Processed != cohortSize {
			t.Fatalf("unexpected persisted transition before publication: %+v, %v", progress, err)
		}
		published := c.topology(c.east)
		if !reflect.DeepEqual(published, old) {
			t.Fatalf("routing changed before release: %+v, want %+v", published, old)
		}
		for _, id := range []foundation.EntityID{retained, moved} {
			if record, err := store.GetActive(c.ctx, id); !errors.Is(err, authority.ErrFrozen) && !errors.Is(err, authority.ErrFenced) {
				t.Fatalf("staged entity %d was available: %+v, %v", id, record, err)
			}
		}
		var views []entity.View
		if err := c.call(c.ctx, c.west, "/v1/query", authorityRegion(middleX), &views); !httpStatus(err, http.StatusConflict) {
			t.Fatalf("old topology returned an AOI view while its geometry was frozen: %+v, %v", views, err)
		}
		frozen, err := management[0].Snapshot(c.ctx, v1.Query{World: c.config.World, Space: c.config.Space,
			Worker: "west", Bounds: c.config.Bounds, Limit: 128})
		if !errors.Is(err, v1.ErrUnavailable) {
			t.Fatalf("the frozen assigned Worker must report unavailable, got %+v %v", frozen, err)
		}
		blocked := haCommand(moved, name+"-frozen", "forbidden", name)
		if _, err := c.command(c.ctx, c.east, blocked); !httpStatus(err, http.StatusConflict) {
			t.Fatalf("affected command was not fenced before publication: %v", err)
		}
		unaffected := haCommand(east.Entity, name+"-east", "continuous", name)
		requireAuthority(t, c.awaitCommand(c.east, unaffected), east.Entity, east.Node, east.Epoch)
		c.awaitView(c.east, authorityRegion(eastX), east.Entity, eastX, "continuous", name)
		checkChunk(c.east)
	}

	splitCtx, cancelSplit := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancelSplit()
	splitDone := dispatchGeometryUntilPublication(c, splitCtx, middle, split, splitGate)
	checkFreeze(initial, split, "split")
	cancelSplit()
	if result := <-splitDone; !errors.Is(result.err, context.Canceled) {
		t.Fatalf("interrupted split returned %+v, %v", result.value, result.err)
	}
	// Wait for cancellation to reach the storage proxy before releasing a
	// retained request. Otherwise an already canceled caller may commit first
	// and the winning transaction will correctly have no confirmed event.
	select {
	case <-splitGate.canceled:
	case <-time.After(8 * time.Second):
		t.Fatal("cancellation never reached the blocked publication")
	}
	splitGate.allow()
	awaitGeometryPublication(c, c.ctx, initial, splitID)
	splitResult := c.applyPlan(c.east, split)
	requireGeometryPublication(t, splitResult, initial, splitID, 3)
	splitRevision := receiptRevision(splitID)
	topology, found, err := kv.Get(c.ctx, prefix+"/topology")
	if err != nil || !found || topology.Revision != splitRevision {
		t.Fatalf("split receipt and active topology did not commit together: %+v %t %v", topology, found, err)
	}
	var splitCursors []v1.EventCursor
	waitFor(t, c.ctx, "native committed geometry event", func(ctx context.Context) error {
		pages, err := eventPages(ctx, splitID, nil)
		if err != nil {
			return err
		}
		var events []v1.Event
		for _, page := range pages {
			events = append(events, page.Events...)
		}
		if len(events) == 0 {
			return errors.New("waiting for a confirmed geometry publication")
		}
		if len(events) != 1 {
			t.Fatalf("geometry publication was announced more than once: %+v", events)
		}
		event := events[0]
		payload, _ := event.Payload.(map[string]any)
		if event.TopologyVersion != splitResult.Version || event.CorrelationID != splitID ||
			event.EventOrigin != v1.NativeRuntimeEvent || event.SourceID == "" ||
			payload["revision"] != strconv.FormatInt(splitRevision, 10) ||
			payload["previousTopologyVersion"] != strconv.FormatUint(initial.Version, 10) ||
			payload["rewrittenRecords"] != strconv.Itoa(cohortSize) {
			t.Fatalf("geometry event disagrees with persistent receipt: %+v", event)
		}
		for _, page := range pages {
			splitCursors = append(splitCursors, page.Next)
		}
		t.Logf("published split from %s at persisted revision %d with %d rewritten records", event.SourceID, splitRevision, cohortSize)
		return nil
	})
	afterSplit := readGeometryRecords(t, c.ctx, store, len(positions))
	requireGeometryRelocation(t, before, afterSplit, positions, middleX, "middle", "middle")
	requireGeometryStaleWriter(t, c, c.west, before[moved], "source-before-split")
	checkChunk(middle)
	for _, endpoint := range []string{c.west, c.east, middle} {
		c.awaitTopologyViews(endpoint, positions)
	}

	merge := mesh.TopologyPlan{ID: mergeID, ExpectedVersion: splitResult.Version, Assignments: slices.Clone(initial.Assignments)}
	lostMergeACK.armed.Store(true)
	mergeCtx, cancelMerge := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancelMerge()
	mergeDone := dispatchGeometryUntilPublication(c, mergeCtx, middle, merge, mergeGate)
	checkFreeze(splitResult, merge, "merge")
	mergeGate.allow()
	select {
	case <-lostMergeACK.dropped:
	case <-mergeCtx.Done():
		t.Fatalf("merge publication ACK was not dropped: %v", mergeCtx.Err())
	}
	if result := <-mergeDone; result.err == nil {
		requireGeometryPublication(t, result.value, splitResult, mergeID, 2)
	} else if !httpStatus(result.err, http.StatusServiceUnavailable) {
		t.Fatalf("merge with unknown confirmation: %v", result.err)
	}
	merged := c.applyPlan(c.east, merge)
	requireGeometryPublication(t, merged, splitResult, mergeID, 2)
	mergeRevision := receiptRevision(mergeID)
	waitFor(t, c.ctx, "native capture gap after lost publication response", func(ctx context.Context) error {
		pages, err := eventPages(ctx, mergeID, splitCursors)
		if err != nil {
			return err
		}
		var lost bool
		for i, page := range pages {
			if len(page.Events) != 0 {
				t.Fatalf("ambiguous geometry response was labelled confirmed: %+v", page.Events)
			}
			lost = lost || page.Next.Dropped > splitCursors[i].Dropped && slices.Contains(page.Gap, "capture_incomplete")
		}
		if !lost {
			return errors.New("waiting for a reported best-effort geometry capture gap")
		}
		t.Logf("merge receipt persisted at revision %d; Management reported the lost acknowledgement as a gap", mergeRevision)
		return nil
	})
	afterMerge := readGeometryRecords(t, c.ctx, store, len(positions))
	requireGeometryRelocation(t, afterSplit, afterMerge, positions, middleX, "west", "west")
	requireGeometryStaleWriter(t, c, middle, afterSplit[moved], "source-before-merge")
	if progress, err := store.TopologyProgress(c.ctx); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("published transition reservation remains: %+v, %v", progress, err)
	}
	checkChunk(c.west)
	for _, endpoint := range []string{c.west, c.east, middle} {
		c.awaitTopologyViews(endpoint, positions)
	}
	requireAuthority(t, c.awaitCommand(c.east, haCommand(moved, "geometry-new-owner", "new-owner", "west")),
		moved, "west", afterMerge[moved].Authority.Epoch)
	waitFor(t, c.ctx, "relocated entity command projected across cells", func(ctx context.Context) error {
		var views []entity.View
		if err := c.call(ctx, c.east, "/v1/query", authorityRegion(middleX), &views); err != nil {
			return err
		}
		for _, view := range views {
			if view.ID == moved && string(view.Components["new-owner"]) == "west" {
				return nil
			}
		}
		return fmt.Errorf("relocated entity %d has no updated public component in %d views", moved, len(views))
	})
	waitFor(t, c.ctx, "unassigned Worker returns an empty current projection", func(ctx context.Context) error {
		page, err := management[2].Snapshot(ctx, v1.Query{World: c.config.World, Space: c.config.Space, Worker: "middle", Bounds: c.config.Bounds, Limit: 128})
		if err != nil {
			return err
		}
		if page.TopologyVersion != merged.Version || len(page.Entities) != 0 || page.Next != 0 ||
			page.TotalEntities == nil || *page.TotalEntities != 0 || page.SampledAt.IsZero() ||
			page.CountScope != "worker-projection" {
			return fmt.Errorf("invalid empty projection at topology %d: %+v", merged.Version, page)
		}
		t.Logf("the running Middle Worker reported zero active assignments at topology %d", page.TopologyVersion)
		return nil
	})
	if os.Getenv("WF_STUDIO_HANDOFF_BROWSER") == "1" {
		runStudioMotionBrowser(c, addresses[1:], "shows acknowledged geometry publication",
			"WF_STUDIO_GEOMETRY_SPLIT="+splitID, "WF_STUDIO_GEOMETRY_MERGE="+mergeID,
			"WF_STUDIO_GEOMETRY_REVISION="+strconv.FormatInt(splitRevision, 10),
			"WF_STUDIO_GEOMETRY_REWRITES="+strconv.Itoa(cohortSize),
			"WF_STUDIO_GEOMETRY_ENTITY="+strconv.FormatUint(uint64(moved), 10))
	}
}

func readGeometryRecords(t *testing.T, ctx context.Context, store *authority.Store, count int) map[foundation.EntityID]authority.Record {
	t.Helper()
	rows, err := store.List(ctx)
	if err != nil || len(rows) != count {
		t.Fatalf("authority records: count=%d, want %d, %v", len(rows), count, err)
	}
	result := make(map[foundation.EntityID]authority.Record, len(rows))
	for _, row := range rows {
		if row.Deleted {
			t.Fatalf("deleted record in active geometry cohort: %+v", row)
		}
		result[row.Authority.Entity] = row
	}
	return result
}

func requireGeometryPublication(t *testing.T, published, previous mesh.Topology, change string, assignments int) {
	t.Helper()
	if published.ChangeID != change || published.Version != previous.Version+1 ||
		published.EffectiveGeometryVersion() != previous.EffectiveGeometryVersion()+1 ||
		len(published.Assignments) != assignments {
		t.Fatalf("geometry publication = %+v, previous = %+v", published, previous)
	}
}

func requireGeometryRelocation(t *testing.T, before, after map[foundation.EntityID]authority.Record,
	positions map[foundation.EntityID]float64, movingX float64, target foundation.NodeID, cell foundation.CellID,
) {
	t.Helper()
	for id, x := range positions {
		old, row := before[id], after[id]
		if x == movingX {
			if row.Authority.Entity != id || row.Authority.Node != target || row.Authority.Cell != cell ||
				row.Authority.Epoch != old.Authority.Epoch+1 || row.Fencing == "" || row.Fencing == old.Fencing {
				t.Fatalf("moved entity %d has invalid authority: before=%+v after=%+v", id, old, row)
			}
		} else if row.Authority != old.Authority || row.Fencing != old.Fencing {
			t.Fatalf("retained entity %d changed authority: before=%+v after=%+v", id, old, row)
		}
		if x < 0 && (!reflect.DeepEqual(row.State, old.State) || !reflect.DeepEqual(row.Timers, old.Timers)) {
			t.Fatalf("entity %d lost state or timer: before=%+v after=%+v", id, old, row)
		}
	}
}

func requireGeometryStaleWriter(t *testing.T, c *authorityCluster, endpoint string, stale authority.Record, requestID string) {
	t.Helper()
	request := mesh.RoutedCommandV2{
		Authority: stale.Authority,
		Fencing:   stale.Fencing,
		Request:   haCommand(stale.Authority.Entity, requestID, "forbidden", "stale-writer"),
	}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/internal/v2/command", c.config.Secret, request, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("previous fencing token was not rejected for entity %d: %v", stale.Authority.Entity, err)
	}
}

func TestStagedGeometrySplitRestagesForRestartedTarget(t *testing.T) {
	c := startGeometryCluster(t)
	const splitID = "staged-native-restart-target"
	gate := startEtcdPutGate(t, c.store, geometryReceiptSuffix(splitID), 0, false)
	startGatedGeometryPrimaries(c, gate.endpoint)
	middle := "http://" + authorityAddresses(t, 1)[0]
	first := startGeometryWorker(c, "geometry-target-first", "middle", middle, gate.endpoint)
	store := geometryAuthorityStore(c)

	const movedCount = 64
	const westX, middleX, eastX, cutX = -14., -10., 8., -13.
	positions := make(map[foundation.EntityID]float64, movedCount+2)
	var moved foundation.EntityID
	for i := range movedCount {
		created := c.spawn(c.west, fmt.Sprintf("restart-moved-%d", i), middleX)
		positions[created.Entity] = middleX
		if i == 0 {
			moved = created.Entity
		}
	}
	kept := c.spawn(c.west, "restart-kept", westX)
	east := c.spawn(c.east, "restart-east", eastX)
	positions[kept.Entity], positions[east.Entity] = westX, eastX
	c.awaitCommand(c.west, haCommand(moved, "before-restart", "geometry-component", "durable"))
	for _, id := range []foundation.EntityID{moved, kept.Entity} {
		timer := mesh.TimerRequest{
			ID:      "target-restart-timer",
			At:      time.Now().UTC().Add(time.Hour),
			Command: haCommand(id, "", "restart-arrival", "reached").Command,
		}
		if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
			t.Fatal(err)
		}
	}
	before := readGeometryRecords(t, c.ctx, store, movedCount+2)
	if len(before[moved].Timers) != 1 || len(before[kept.Entity].Timers) != 1 ||
		string(before[moved].State.Components["geometry-component"].Data) != "durable" {
		t.Fatal("restart fixture lacks durable state and timers")
	}
	initial := c.topology(c.east)
	split := geometrySplitPlan(initial, splitID, cutX)

	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	done := dispatchGeometryUntilPublication(c, ctx, c.east, split, gate)
	checkStaged := func(ctx context.Context, expected uint64) error {
		progress, err := store.TopologyProgress(ctx)
		if err != nil {
			return err
		}
		if progress.ID != splitID || progress.ExpectedVersion != initial.Version ||
			progress.Phase != "staging" || progress.Processed != expected {
			return fmt.Errorf("topology change %q: want %d processed records, got %+v", splitID, expected, progress)
		}
		topology, err := c.readTopology(ctx, c.east)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(topology, initial) {
			return fmt.Errorf("topology was released before publication gate: %+v", topology)
		}
		return nil
	}
	if err := checkStaged(ctx, movedCount); err != nil {
		t.Fatal(err)
	}
	prepared := readGeometryRecords(t, ctx, store, len(positions))
	requireGeometryRelocation(t, before, prepared, positions, middleX, "middle", "middle")
	former := prepared[moved].Authority.Incarnation
	if former == "" {
		t.Fatal("staged target has no process incarnation")
	}

	first.stop()
	startGeometryWorker(c, "geometry-target-restarted", "middle", middle, gate.endpoint)
	var restarted mesh.Member
	waitFor(t, ctx, "replacement target incarnation attached", func(ctx context.Context) error {
		members, err := store.Members(ctx)
		if err != nil {
			return err
		}
		for _, member := range members {
			if member.Node == "middle" && member.Cell == "middle" && member.Incarnation != "" && member.Incarnation != former {
				restarted = member
				return nil
			}
		}
		return fmt.Errorf("no replacement for middle incarnation %q", former)
	})
	waitFor(t, ctx, "same plan restaged for the restarted target", func(ctx context.Context) error {
		return checkStaged(ctx, 2*movedCount)
	})
	restaged := readGeometryRecords(t, ctx, store, len(positions))
	requireGeometryRelocation(t, prepared, restaged, positions, middleX, "middle", "middle")
	for id, x := range positions {
		row := restaged[id]
		if x == middleX {
			if prepared[id].Authority.Incarnation != former || row.Authority.Incarnation != restarted.Incarnation ||
				row.Authority.Endpoint != middle || row.Fencing == before[id].Fencing {
				t.Fatalf("wrong target incarnation after restaging entity %d: before=%+v after=%+v", id, prepared[id], row)
			}
		} else if row.Revision != before[id].Revision {
			t.Fatalf("entity %d was unnecessarily rewritten: before=%+v after=%+v", id, before[id], row)
		}
	}
	if row, err := store.GetActive(ctx, moved); !errors.Is(err, authority.ErrFrozen) {
		t.Fatalf("restaged authority leaked before publication: %+v, %v", row, err)
	}
	if err := c.call(ctx, middle, "/v1/query", authorityRegion(middleX), nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("replacement worker exposed its staged entities: %v", err)
	}

	gate.allow()
	var applied geometryApplyResult
	select {
	case applied = <-done:
		if applied.err != nil && !httpStatus(applied.err, http.StatusServiceUnavailable) {
			t.Fatal(applied.err)
		}
	case <-ctx.Done():
		t.Fatalf("restaged split did not publish: %v", ctx.Err())
	}
	published := awaitGeometryPublication(c, ctx, initial, splitID)
	requireGeometryPublication(t, published, initial, splitID, 3)
	if replay := c.applyPlan(c.west, split); !reflect.DeepEqual(replay, published) ||
		(applied.err == nil && !reflect.DeepEqual(applied.value, published)) {
		t.Fatalf("replay changed the published topology: published=%+v response=%+v replay=%+v", published, applied.value, replay)
	}
	after := readGeometryRecords(t, ctx, store, len(positions))
	if !reflect.DeepEqual(after, restaged) {
		t.Fatal("publishing or replaying the restaged split rewrote authority records")
	}
	requireGeometryStaleWriter(t, c, c.west, before[moved], "restart-original-writer")
	requireGeometryStaleWriter(t, c, middle, prepared[moved], "restart-previous-incarnation")
	c.awaitTopologyViews(c.west, positions)
	c.awaitTopologyViews(middle, positions)
	active := c.awaitCommand(c.west, haCommand(moved, "restart-current-authority", "new-owner", "middle"))
	if active != restaged[moved].Authority {
		t.Fatalf("command used the wrong restarted authority: %+v, want %+v", active, restaged[moved].Authority)
	}
}

func startGeometryCluster(t *testing.T, configure ...func(*mesh.Config)) *authorityCluster {
	t.Helper()
	return startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "tests-distinct-admin"
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.Standby = []mesh.Standby{{Node: "middle", Cell: "middle"}}
		for _, change := range configure {
			change(config)
		}
	})
}

func startGatedGeometryPrimaries(c *authorityCluster, storeEndpoint string) {
	c.t.Helper()
	// Every worker can resume a plan, so all must pass the same publication gate.
	c.westProcess.stop()
	c.eastProcess.stop()
	startGeometryWorker(c, "staged-geometry-west", "west", c.west, storeEndpoint)
	startGeometryWorker(c, "staged-geometry-east", "east", c.east, storeEndpoint)
}

func startGeometryWorker(c *authorityCluster, name, node, endpoint, storeEndpoint string, options ...string) *serviceProcess {
	c.t.Helper()
	args := []string{"-mesh", c.configPath, "-node", node, "-listen", strings.TrimPrefix(endpoint, "http://"),
		"-advertise", endpoint, "-directory", c.directory, "-store", storeEndpoint}
	process := startService(c.t, c.work, name, c.world, append(args, options...)...)
	waitHealthy(c.t, c.ctx, name, c.client, endpoint, process)
	return process
}

func geometryAuthorityStore(c *authorityCluster) *authority.Store {
	c.t.Helper()
	kv, err := authoritykv.NewEtcd([]string{c.store}, c.client)
	if err != nil {
		c.t.Fatal(err)
	}
	store, err := authority.New(kv, authority.Namespace(c.config.World, c.config.Space))
	if err != nil {
		c.t.Fatal(err)
	}
	return store
}

func geometryReceiptSuffix(id string) string {
	return "/topology-changes/" + base64.RawURLEncoding.EncodeToString([]byte(id))
}

func geometrySplitPlan(initial mesh.Topology, id string, cutX float64) mesh.TopologyPlan {
	plan := mesh.TopologyPlan{ID: id, ExpectedVersion: initial.Version, Assignments: slices.Clone(initial.Assignments)}
	for i, cell := range plan.Assignments {
		if cell.Cell == "west" {
			plan.Assignments[i].Bounds.Max.X = cutX
			cell.Cell, cell.Node, cell.Bounds.Min.X = "middle", "middle", cutX
			plan.Assignments = append(plan.Assignments, cell)
			break
		}
	}
	return plan
}

type geometryApplyResult struct {
	value mesh.Topology
	err   error
}

func dispatchGeometryUntilPublication(c *authorityCluster, ctx context.Context, endpoint string,
	plan mesh.TopologyPlan, gate *etcdPutGate,
) <-chan geometryApplyResult {
	c.t.Helper()
	admin := &http.Client{Transport: c.client.Transport, CheckRedirect: c.client.CheckRedirect}
	gate.armed.Store(true)
	done := make(chan geometryApplyResult, 1)
	go func() {
		retry := time.NewTicker(25 * time.Millisecond)
		defer retry.Stop()
		for {
			var value mesh.Topology
			err := mesh.Call(ctx, admin, endpoint, "/v3/topology", c.config.AdminToken, plan, &value)
			if !httpStatus(err, http.StatusServiceUnavailable) {
				done <- geometryApplyResult{value, err}
				return
			}
			// A transient proxy read can fail before the publication fault.
			// Re-submit the same durable operation only while the gate is untouched.
			select {
			case <-gate.reached:
				done <- geometryApplyResult{value, err}
				return
			default:
			}
			select {
			case <-ctx.Done():
				done <- geometryApplyResult{err: ctx.Err()}
				return
			case <-retry.C:
			}
		}
	}()
	select {
	case <-gate.reached:
	case result := <-done:
		c.t.Fatalf("plan %q finished before reaching publication: %+v, %v", plan.ID, result.value, result.err)
	case <-ctx.Done():
		c.t.Fatalf("plan %q did not reach publication: %v", plan.ID, ctx.Err())
	}
	return done
}

func awaitGeometryPublication(c *authorityCluster, ctx context.Context, initial mesh.Topology, changeID string) mesh.Topology {
	c.t.Helper()
	var published mesh.Topology
	waitFor(c.t, ctx, "geometry change "+changeID+" published", func(ctx context.Context) error {
		topology, err := c.readTopology(ctx, c.east)
		if err != nil {
			return err
		}
		if topology.ChangeID != changeID || topology.Version != initial.Version+1 {
			return fmt.Errorf("change remains unpublished: %+v", topology)
		}
		published = topology
		return nil
	})
	return published
}

func TestStagedGeometrySplitRetargetsAfterTargetLeaseExpires(t *testing.T) {
	const failedNode, replacementNode = "middle", "middle-spare"
	const splitID = "staged-native-retarget-lease"
	c := startGeometryCluster(t, func(config *mesh.Config) {
		config.MemberLeaseTTL = 3 * time.Second
		config.Standby = append(config.Standby, mesh.Standby{Node: replacementNode, Cell: "middle"})
	})
	gate := startEtcdPutGate(t, c.store, geometryReceiptSuffix(splitID), 0, false)
	management := startTopologyControlManagement(c, gate.endpoint)
	addresses := authorityAddresses(t, 2)
	firstEndpoint, nextEndpoint := "http://"+addresses[0], "http://"+addresses[1]
	first := startGeometryWorker(c, "retarget-geometry-first", failedNode, firstEndpoint, gate.endpoint)
	startGeometryWorker(c, "retarget-geometry-replacement", replacementNode, nextEndpoint, gate.endpoint)
	store := geometryAuthorityStore(c)

	const movedCount = 64
	const westX, middleX, eastX, cutX = -14., -10., 8., -13.
	positions := make(map[foundation.EntityID]float64, movedCount+2)
	var moved foundation.EntityID
	for i := range movedCount {
		created := c.spawn(c.west, fmt.Sprintf("retarget-moved-%d", i), middleX)
		positions[created.Entity] = middleX
		if i == 0 {
			moved = created.Entity
		}
	}
	kept := c.spawn(c.west, "retarget-kept", westX)
	east := c.spawn(c.east, "retarget-east", eastX)
	positions[kept.Entity], positions[east.Entity] = westX, eastX
	command := haCommand(moved, "geometry-retarget-initial", "phase", "before-failure")
	c.awaitCommand(c.west, command)
	timer := mesh.TimerRequest{
		ID:      "retarget-arrival",
		At:      time.Now().UTC().Add(time.Hour),
		Command: haCommand(moved, "", "retarget-arrival", "reached").Command,
	}
	if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	before := readGeometryRecords(t, c.ctx, store, movedCount+2)
	if len(before[moved].Timers) != 1 || string(before[moved].State.Components["phase"].Data) != "before-failure" {
		t.Fatal("retarget fixture lacks durable state and timer")
	}
	initial := c.topology(c.east)
	original := geometrySplitPlan(initial, splitID, cutX)
	ctx, cancel := context.WithTimeout(c.ctx, 40*time.Second)
	defer cancel()
	originalDone := dispatchGeometryUntilPublication(c, ctx, c.east, original, gate)
	checkStaged := func(ctx context.Context, expected uint64) error {
		progress, err := store.TopologyProgress(ctx)
		if err != nil {
			return err
		}
		if progress.ID != splitID || progress.ExpectedVersion != initial.Version ||
			progress.Phase != "staging" || progress.Processed != expected {
			return fmt.Errorf("want %d processed records for %s, got %+v", expected, splitID, progress)
		}
		published, err := c.readTopology(ctx, c.east)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(published, initial) {
			return fmt.Errorf("unexpected early publication: %+v", published)
		}
		return nil
	}
	if err := checkStaged(ctx, movedCount); err != nil {
		t.Fatal(err)
	}
	prepared := readGeometryRecords(t, ctx, store, len(positions))
	requireGeometryRelocation(t, before, prepared, positions, middleX, failedNode, "middle")

	request := mesh.TopologyRetargetRequest{ID: splitID, FailedNode: failedNode, ReplacementNode: replacementNode}
	target := v1.TopologyRetargetTarget{ChangeID: splitID, FailedWorker: failedNode, ReplacementWorker: replacementNode}
	control := v1.TopologyRetargetRequest{TopologyRetargetTarget: target, Confirm: target}
	management.rejectsRetarget(ctx, control)
	if _, err := management.api.TopologyRetarget(ctx, management.scope, control); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("formal control did not protect the live destination: %v", err)
	}
	if err := c.adminCall(ctx, c.east, mesh.TopologyRetargetPath, request, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("live target was not protected from retarget: %v", err)
	}
	if err := checkStaged(ctx, movedCount); err != nil {
		t.Fatal(err)
	}
	if got := readGeometryRecords(t, ctx, store, len(positions)); !reflect.DeepEqual(got, prepared) {
		t.Fatal("rejected retarget rewrote prepared authority records")
	}
	first.stop()
	waitFor(t, ctx, "original target lease expires while standby remains current", func(ctx context.Context) error {
		members, err := store.Members(ctx)
		if err != nil {
			return err
		}
		standbyPresent := false
		for _, member := range members {
			if member.Node == failedNode {
				return fmt.Errorf("%s still has a current membership", failedNode)
			}
			standbyPresent = standbyPresent || (member.Node == replacementNode && member.Cell == "middle")
		}
		if !standbyPresent {
			return fmt.Errorf("%s lost its own membership", replacementNode)
		}
		return nil
	})
	if err := checkStaged(ctx, movedCount); err != nil {
		t.Fatal(err)
	}
	wrongCell := control
	wrongCell.ReplacementWorker = "east"
	wrongCell.Confirm = wrongCell.TopologyRetargetTarget
	if _, err := management.api.TopologyRetarget(ctx, management.scope, wrongCell); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("formal management accepted a cross-Cell replacement: %v", err)
	}
	if err := checkStaged(ctx, movedCount); err != nil {
		t.Fatal(err)
	}
	// Keep all workers at the publication CAS until the standby owns every prepared record.
	if os.Getenv("WF_STUDIO_RETARGET_BROWSER") == "1" {
		management.browserRetarget(ctx, control)
	} else {
		management.cliRetarget(ctx, control)
	}
	waitFor(t, ctx, "same change ID restaged to the replacement node", func(ctx context.Context) error {
		return checkStaged(ctx, 2*movedCount)
	})
	restaged := readGeometryRecords(t, ctx, store, len(positions))
	requireGeometryRelocation(t, prepared, restaged, positions, middleX, replacementNode, "middle")
	if r, err := store.GetActive(ctx, moved); !errors.Is(err, authority.ErrFrozen) {
		t.Fatalf("retargeted entity leaked before publication: %+v, %v", r, err)
	}

	gate.allow()
	published := awaitGeometryPublication(c, ctx, initial, splitID)
	requireGeometryPublication(t, published, initial, splitID, 3)
	replaced := slices.IndexFunc(published.Assignments, func(assignment mesh.Assignment) bool {
		return assignment.Cell == "middle" && assignment.Node == replacementNode
	})
	if replaced < 0 {
		t.Fatalf("replacement node missing from published geometry: %+v", published)
	}
	result := <-originalDone
	if result.err == nil {
		if !reflect.DeepEqual(result.value, published) {
			t.Fatalf("initial request returned incorrect topology: %+v", result.value)
		}
	} else if !httpStatus(result.err, http.StatusServiceUnavailable) && !httpStatus(result.err, http.StatusConflict) {
		t.Fatalf("unexpected original request failure during lease loss: %v", result.err)
	}
	if _, err := management.api.TopologyRetarget(ctx, management.scope, control); err != nil {
		t.Fatalf("formal replacement receipt could not be replayed: %v", err)
	}
	if err := c.adminCall(ctx, c.west, mesh.TopologyRetargetPath, request, nil); err != nil {
		t.Fatalf("retarget receipt could not be replayed: %v", err)
	}
	if replay := c.applyPlan(c.west, original); !reflect.DeepEqual(replay, published) {
		t.Fatalf("original plan replay changed publication: original=%+v replay=%+v", published, replay)
	}
	if got := readGeometryRecords(t, ctx, store, len(positions)); !reflect.DeepEqual(got, restaged) {
		t.Fatal("publication or replay rewrote restaged authority records")
	}
	requireGeometryStaleWriter(t, c, c.west, before[moved], "retarget-original-writer")
	requireGeometryStaleWriter(t, c, nextEndpoint, prepared[moved], "retarget-failed-writer")
	c.awaitTopologyViews(c.east, positions)
	c.awaitTopologyViews(nextEndpoint, positions)
	if got := c.awaitCommand(c.west, command); got != restaged[moved].Authority {
		t.Fatalf("original command receipt routed to stale authority: got %+v, want %+v", got, restaged[moved].Authority)
	}
	row, err := store.GetActive(ctx, moved)
	if err != nil || row.Revision != restaged[moved].Revision {
		t.Fatalf("historical command replay wrote entity state: %+v, %v", row, err)
	}
	active := c.awaitCommand(c.west, haCommand(moved, "retarget-current-authority", "phase", "after-failure"))
	if active != restaged[moved].Authority {
		t.Fatalf("new command used the wrong authority: %+v", active)
	}
}
