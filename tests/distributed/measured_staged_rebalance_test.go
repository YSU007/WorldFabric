package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	measuredRebalancePath                         = "/v3/rebalance"
	measuredCohortSize                            = 72
	measuredWestX, measuredMiddleX, measuredEastX = -24., -8., 8.
)

func configureMeasuredRebalance(config *mesh.Config) {
	policy := balance.Policy{
		MinSize: 4, MaxCells: 3, High: 3, Low: 0, Hysteresis: 0.25,
		Weights: balance.Weights{Events: 1},
	}
	config.BalancePolicy = &policy
}

func TestMeasuredRebalanceStagesOverAtomicLimit(t *testing.T) {
	c := startGeometryCluster(t, configureMeasuredRebalance)
	gate := gateMeasuredRebalance(c, c.store)
	startGatedGeometryPrimaries(c, gate.endpoint)
	middle := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(c, "measured-rebalance-middle", "middle", middle, gate.endpoint)
	store := geometryAuthorityStore(c)
	fixture := seedMeasuredRebalance(c, store)

	ctx, cancel := context.WithTimeout(c.ctx, 12*time.Second)
	defer cancel()
	result := dispatchMeasuredRebalance(c, ctx, gate)
	progress := checkMeasuredRebalanceStaged(c, ctx, store, fixture.initial)
	gate.allow()
	response := <-result
	if response.err != nil {
		t.Fatalf("rebalance could not publish: %v", response.err)
	}
	requireGeometryPublication(t, response.value, fixture.initial, progress.ID, 3)
	after := readGeometryRecords(t, ctx, store, len(fixture.positions))
	requireGeometryRelocation(t, fixture.before, after, fixture.positions, measuredMiddleX, "middle", "middle")
	for _, endpoint := range []string{c.west, c.east, middle} {
		c.awaitTopologyViews(endpoint, fixture.positions)
	}
}

func TestMeasuredStagedRebalanceSurvivesEtcdLeaderLoss(t *testing.T) {
	ha := startHACluster(t, func(config *mesh.Config) {
		config.AdminToken = "tests-distinct-admin"
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.Standby = []mesh.Standby{{Node: "middle", Cell: "middle"}}
		configureMeasuredRebalance(config)
	})
	c := ha.authorityCluster
	leader := ha.leader()
	gateVoter := (leader + 1) % len(ha.members)
	gate := gateMeasuredRebalance(c, ha.members[gateVoter].clientURL)
	startGatedGeometryPrimaries(c, gate.endpoint)
	middle := "http://" + authorityAddresses(t, 1)[0]
	startGeometryWorker(c, "ha-rebalance-middle", "middle", middle, gate.endpoint)
	store := ha.authorityStore()
	fixture := seedMeasuredRebalance(c, store)
	terrainID := world.ChunkID{World: c.config.World, Space: c.config.Space, GridCoord: foundation.GridCoord{X: -1}}
	terrainData := []byte("stable chunk during measured HA split")
	var terrain mesh.ChunkWriteResponse
	if err := c.adminCall(c.ctx, c.west, mesh.ChunkWritePath, mesh.ChunkWriteRequest{ID: terrainID, Data: terrainData}, &terrain); err != nil || terrain.Version != 1 {
		t.Fatalf("write fixture Chunk: version=%d, %v", terrain.Version, err)
	}

	ctx, cancel := context.WithTimeout(c.ctx, 35*time.Second)
	defer cancel()
	requestCtx, endRequest := context.WithCancel(ctx)
	defer endRequest()
	result := dispatchMeasuredRebalance(c, requestCtx, gate)
	progress := checkMeasuredRebalanceStaged(c, ctx, store, fixture.initial)
	frozen, err := store.TopologyState(ctx)
	if err != nil || !slices.Contains(frozen.FrozenCells, "west") || slices.Contains(frozen.FrozenCells, "east") {
		t.Fatalf("unexpected topology admission before leader loss: %+v, %v", frozen, err)
	}
	staged := readGeometryRecords(t, ctx, store, len(fixture.positions))
	requireGeometryRelocation(t, fixture.before, staged, fixture.positions, measuredMiddleX, "middle", "middle")
	endRequest()
	select {
	case response := <-result:
		if !errors.Is(response.err, context.Canceled) {
			t.Fatalf("original rebalance caller returned %+v, %v", response.value, response.err)
		}
	case <-ctx.Done():
		t.Fatalf("original rebalance caller did not exit: %v", ctx.Err())
	}

	leader = ha.leader()
	if leader == gateVoter {
		t.Fatal("publication gate endpoint was elected before leader loss")
	}
	ha.members[leader].process.stop()
	for i, member := range ha.members {
		if i == leader {
			continue
		}
		kv, err := authoritykv.NewEtcd([]string{member.clientURL}, c.client)
		if err != nil {
			t.Fatal(err)
		}
		independent, err := authority.New(kv, authority.Namespace(c.config.World, c.config.Space))
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, ctx, member.name+" independently serves the frozen topology", func(ctx context.Context) error {
			state, err := independent.TopologyState(ctx)
			if err != nil || !reflect.DeepEqual(state, frozen) {
				return fmt.Errorf("linearizable topology read returned %+v, %v", state, err)
			}
			return nil
		})
	}
	if persisted := checkMeasuredRebalanceStaged(c, ctx, store, fixture.initial); persisted != progress {
		t.Fatalf("durable plan changed during election: before=%+v after=%+v", progress, persisted)
	}
	if afterElection := readGeometryRecords(t, ctx, store, len(fixture.positions)); !reflect.DeepEqual(afterElection, staged) {
		t.Fatal("election changed already staged authority rows")
	}
	t.Logf("staged change %s retained revision %d and %d processed rows after losing %s",
		progress.ID, frozen.Revision, progress.Processed, ha.members[leader].name)
	blocked := haCommand(fixture.moved, "ha-frozen-command", "frozen", "settled-after-publication")
	if _, err := c.command(ctx, c.east, blocked); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("frozen staged entity accepted the command: %v", err)
	}
	if err := c.call(ctx, c.east, "/v1/query", authorityRegion(measuredMiddleX), nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("affected AOI was exposed while the geometry was frozen: %v", err)
	}
	unaffected := haCommand(fixture.east, "ha-unaffected-command", "quorate", "committed")
	east := c.awaitCommand(c.east, unaffected)
	if east != fixture.before[fixture.east].Authority {
		t.Fatalf("unaffected Cell changed authority: %+v", east)
	}
	c.awaitView(c.east, authorityRegion(measuredEastX), fixture.east, measuredEastX, "quorate", "committed")
	staged[fixture.east] = failoverRecord(t, ctx, store, fixture.east)

	gate.allow()
	published := awaitGeometryPublication(c, ctx, fixture.initial, progress.ID)
	requireGeometryPublication(t, published, fixture.initial, progress.ID, 3)
	active, err := store.TopologyState(ctx)
	if err != nil || active.Revision <= frozen.Revision || len(active.FrozenCells) != 0 || !reflect.DeepEqual(active.Topology, published) {
		t.Fatalf("publication did not replace the frozen topology: %+v, %v", active, err)
	}
	plan := mesh.TopologyPlan{ID: progress.ID, ExpectedVersion: fixture.initial.Version, Assignments: slices.Clone(published.Assignments)}
	if replay := c.applyPlan(c.west, plan); !reflect.DeepEqual(replay, published) {
		t.Fatalf("replaying a recovered plan changed its receipt: published=%+v replay=%+v", published, replay)
	}
	if status, err := store.TopologyProgress(ctx); !errors.Is(err, authority.ErrNotFound) {
		t.Fatalf("published plan left a pending geometry transition: %+v, %v", status, err)
	}
	if after := readGeometryRecords(t, ctx, store, len(fixture.positions)); !reflect.DeepEqual(after, staged) {
		t.Fatal("publication or receipt replay rewrote already staged authority rows")
	}
	requireGeometryStaleWriter(t, c, c.west, fixture.before[fixture.moved], "ha-obsolete-source")
	var chunk mesh.ChunkReadResponse
	if err := c.call(ctx, middle, mesh.ChunkReadPath, mesh.ChunkReadRequest{ID: terrainID}, &chunk); err != nil ||
		chunk.ID != terrainID || chunk.Version != terrain.Version || !slices.Equal(chunk.Data, terrainData) {
		t.Fatalf("quorum recovery changed the moved area's Chunk: %+v, %v", chunk, err)
	}
	for _, endpoint := range []string{c.west, c.east, middle} {
		c.awaitTopologyViews(endpoint, fixture.positions)
	}
	if outcome := c.awaitCommand(c.west, blocked); outcome != staged[fixture.moved].Authority {
		t.Fatalf("frozen command retry did not use the published destination: %+v", outcome)
	}
	ha.checkReceipt(blocked)
	settled := failoverRecord(t, ctx, store, fixture.moved)
	if settled.State.Version != staged[fixture.moved].State.Version+1 ||
		string(settled.State.Components["frozen"].Data) != "settled-after-publication" {
		t.Fatalf("frozen command did not settle once after publication: %+v", settled.State)
	}
	t.Logf("the two remaining voters published the same change at revision %d", active.Revision)
}

func gateMeasuredRebalance(c *authorityCluster, endpoint string) *etcdPutGate {
	c.t.Helper()
	namespace := authority.Namespace(c.config.World, c.config.Space)
	receiptPrefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/topology-changes/"
	return startMatchingEtcdPutGate(c.t, endpoint, func(key string) bool {
		return strings.HasPrefix(key, receiptPrefix)
	}, 0, false)
}

type measuredRebalanceFixture struct {
	initial     mesh.Topology
	positions   map[foundation.EntityID]float64
	before      map[foundation.EntityID]authority.Record
	moved, east foundation.EntityID
}

func seedMeasuredRebalance(c *authorityCluster, store *authority.Store) measuredRebalanceFixture {
	t := c.t
	t.Helper()
	const eventsPerAnchor = 2
	initial := c.topology(c.east)

	positions := make(map[foundation.EntityID]float64, 2*measuredCohortSize+1)
	var anchors []foundation.EntityID
	// Keep each cohort contiguous in the durable index so the sampled
	// histogram contains both locations even when the worker subsamples.
	for _, x := range []float64{measuredWestX, measuredMiddleX} {
		for i := range measuredCohortSize {
			created := c.spawn(c.west, fmt.Sprintf("rebalance-%g-%d", x, i), x)
			positions[created.Entity] = x
			if i == 0 {
				anchors = append(anchors, created.Entity)
			}
		}
	}
	east := c.spawn(c.east, "rebalance-unaffected", measuredEastX)
	positions[east.Entity] = measuredEastX
	if len(positions) != 2*measuredCohortSize+1 {
		t.Fatalf("invalid test population: %d distinct entity IDs", len(positions))
	}

	awaitMeasuredPressure := func(pending int) {
		t.Helper()
		waitFor(t, c.ctx, fmt.Sprintf("worker tick samples %d pending events", pending), func(ctx context.Context) error {
			var report struct {
				Cell         foundation.CellID
				TickDuration time.Duration
				Entities     struct {
					Real      int
					Pending   int
					Histogram []balance.Sample
				}
			}
			var payload json.RawMessage
			if err := mesh.Call(ctx, c.client, c.west, "/internal/v3/load", c.config.Secret, mesh.Empty{}, &payload); err != nil {
				return err
			}
			if err := json.Unmarshal(payload, &report); err != nil {
				return err
			}
			if report.Cell != "west" || report.TickDuration <= 0 || report.Entities.Real != 2*measuredCohortSize ||
				report.Entities.Pending != pending {
				return fmt.Errorf("wrong worker sample: cell=%s tick=%s real=%d pending=%d", report.Cell,
					report.TickDuration, report.Entities.Real, report.Entities.Pending)
			}
			for _, x := range []float64{measuredWestX, measuredMiddleX} {
				found := slices.ContainsFunc(report.Entities.Histogram, func(sample balance.Sample) bool {
					return sample.Position.X == x && sample.Cost > 0
				})
				if !found {
					return fmt.Errorf("worker histogram does not sample x=%g", x)
				}
			}
			return nil
		})
	}

	awaitMeasuredPressure(0)
	var noChange mesh.Topology
	err := c.adminCall(c.ctx, c.east, measuredRebalancePath, mesh.Empty{}, &noChange)
	if err != nil || !reflect.DeepEqual(noChange, initial) {
		t.Fatalf("entity population alone triggered rebalance: %+v, %v", noChange, err)
	}
	for _, id := range anchors {
		for i := range eventsPerAnchor {
			timer := mesh.TimerRequest{
				ID:      fmt.Sprintf("measured-rebalance-event-%d", i),
				At:      time.Now().UTC().Add(time.Hour),
				Command: haCommand(id, "", "rebalance-arrival", "reached").Command,
			}
			if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	awaitMeasuredPressure(len(anchors) * eventsPerAnchor)
	before := readGeometryRecords(t, c.ctx, store, len(positions))
	for _, id := range anchors {
		if len(before[id].Timers) != eventsPerAnchor {
			t.Fatalf("pending events were not persisted for entity %d", id)
		}
	}
	return measuredRebalanceFixture{initial: initial, positions: positions, before: before, moved: anchors[1], east: east.Entity}
}

func dispatchMeasuredRebalance(c *authorityCluster, ctx context.Context, gate *etcdPutGate) <-chan geometryApplyResult {
	t := c.t
	t.Helper()
	gate.armed.Store(true)
	admin := &http.Client{Transport: c.client.Transport, CheckRedirect: c.client.CheckRedirect}
	result := make(chan geometryApplyResult, 1)
	go func() {
		var value mesh.Topology
		err := mesh.Call(ctx, admin, c.east, measuredRebalancePath, c.config.AdminToken, mesh.Empty{}, &value)
		result <- geometryApplyResult{value, err}
	}()
	select {
	case <-gate.reached:
	case response := <-result:
		t.Fatalf("rebalance finished before the publication CAS: %+v, %v", response.value, response.err)
	case <-ctx.Done():
		t.Fatalf("rebalance did not reach publication: %v", ctx.Err())
	}
	return result
}

func checkMeasuredRebalanceStaged(c *authorityCluster, ctx context.Context, store *authority.Store, initial mesh.Topology) mesh.TopologyProgress {
	t := c.t
	t.Helper()
	progress, err := store.TopologyProgress(ctx)
	if err != nil || progress.ID == "" || progress.ExpectedVersion != initial.Version ||
		progress.Phase != "staging" || progress.Processed != measuredCohortSize {
		t.Fatalf("rebalance did not stage the expected placements: %+v, %v", progress, err)
	}
	if old := c.topology(c.east); !reflect.DeepEqual(old, initial) {
		t.Fatalf("rebalance published before its final CAS: %+v", old)
	}
	return progress
}
