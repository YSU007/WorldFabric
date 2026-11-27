package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const largeCellEntityCount = 128

type largeStandbyFixture struct {
	*authorityCluster
	kv        *authoritykv.Etcd
	store     *authority.Store
	initial   mesh.Topology
	before    []authority.Record
	positions map[foundation.EntityID]float64
}

func newLargeStandbyFixture(t *testing.T) *largeStandbyFixture {
	t.Helper()
	return newLargeStandbyFixtureWithConfig(t, nil)
}

func newLargeStandbyFixtureWithConfig(t *testing.T, configure func(*mesh.Config)) *largeStandbyFixture {
	t.Helper()
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		if configure != nil {
			configure(config)
		}
	})
	kv, store := failoverStore(t, cluster.config, []string{cluster.store})
	initial, err := store.Topology(cluster.ctx)
	if err != nil || initial.Version != 1 {
		t.Fatalf("initial topology: %+v, %v", initial, err)
	}
	positions := make(map[foundation.EntityID]float64, largeCellEntityCount)
	timers := make(map[foundation.EntityID]mesh.TimerRequest, largeCellEntityCount)
	due := time.Now().UTC().Add(time.Hour)
	for i := range largeCellEntityCount {
		label := fmt.Sprintf("west-%03d", i)
		x := -31 + float64(i)/8
		spec := entity.Spec{
			Kind: "standby-cohort", Position: foundation.Vec2{X: x},
			Components: map[string]entity.Component{
				"label":   {Public: true, Data: []byte(label)},
				"private": {Data: []byte{byte(i)}},
			},
		}
		var created mesh.Authority
		if err := cluster.call(cluster.ctx, cluster.west, "/v1/spawn", spec, &created); err != nil {
			t.Fatalf("spawn cohort entity %d: %v", i, err)
		}
		if created.Entity == 0 || created.Node != "west" || created.Cell != "west" || created.Epoch != 1 {
			t.Fatalf("unexpected initial authority for entity %d: %+v", i, created)
		}
		if _, exists := positions[created.Entity]; exists {
			t.Fatalf("spawn reused entity ID %d", created.Entity)
		}
		positions[created.Entity] = x
		command := haCommand(created.Entity, "timer-"+label, "later", label)
		timer := mesh.TimerRequest{ID: command.ID, At: due.Add(time.Duration(i) * time.Second), Command: command.Command}
		if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
			t.Fatalf("persist future timer for entity %d: %v", created.Entity, err)
		}
		timers[created.Entity] = timer
	}

	before, err := store.List(cluster.ctx)
	if err != nil || len(before) != largeCellEntityCount {
		t.Fatalf("read pre-failover cohort: %d records, %v", len(before), err)
	}
	for _, record := range before {
		id := record.Authority.Entity
		position, exists := positions[id]
		timer := timers[id]
		if !exists || record.Deleted || record.State.ID != id ||
			record.State.Position != (foundation.Vec2{X: position}) || len(record.Timers) != 1 ||
			record.Timers[0].ID != timer.ID || !record.Timers[0].At.Equal(timer.At) ||
			!reflect.DeepEqual(record.Timers[0].Command, timer.Command) {
			t.Fatalf("missing pre-failover state or timer for entity %d: %+v", id, record)
		}
	}

	return &largeStandbyFixture{
		authorityCluster: cluster, kv: kv, store: store,
		initial: initial, before: before, positions: positions,
	}
}

func (f *largeStandbyFixture) standbyMember(endpoint string) mesh.Member {
	f.t.Helper()
	return f.standbyMemberAt("spare-west", endpoint)
}

func (f *largeStandbyFixture) standbyMemberAt(node foundation.NodeID, endpoint string) mesh.Member {
	f.t.Helper()
	standby, err := f.store.Member(f.ctx, node)
	if err != nil || standby.Cell != "west" || standby.Endpoint != endpoint {
		f.t.Fatalf("same-cell standby is unavailable: %+v, %v", standby, err)
	}
	return standby
}

func (f *largeStandbyFixture) awaitPromotion(standby mesh.Member, prior []authority.Record, changeID string) (mesh.Topology, []authority.Record) {
	f.t.Helper()
	t, store, initial, before := f.t, f.store, f.initial, f.before
	wantAssignments := slices.Clone(initial.Assignments)
	for i := range wantAssignments {
		if wantAssignments[i].Cell == standby.Cell {
			wantAssignments[i].Node = standby.Node
			for _, candidate := range f.config.Standby {
				if candidate.Node == standby.Node {
					wantAssignments[i].Zone = candidate.Zone
					break
				}
			}
		}
	}

	var committed mesh.Topology
	waitFor(t, f.ctx, "publish the same-cell standby topology for all 128 entities", func(ctx context.Context) error {
		topology, err := store.Topology(ctx)
		if err != nil {
			return err
		}
		if topology.Version == initial.Version {
			return fmt.Errorf("the failed worker still owns its cell at topology version %d", topology.Version)
		}
		if topology.Version != initial.Version+1 || topology.Bounds != initial.Bounds ||
			!slices.Equal(topology.Assignments, wantAssignments) || topology.ChangeID == "" ||
			(changeID != "" && topology.ChangeID != changeID) {
			t.Fatalf("failover must publish one topology with unchanged geometry: %+v", topology)
		}
		committed = topology
		return nil
	})
	after, err := store.List(f.ctx)
	if err != nil || len(after) != largeCellEntityCount {
		t.Fatalf("first post-publication snapshot: %d records, %v", len(after), err)
	}
	for i, original := range before {
		next := after[i]
		wanted := original.Authority
		wanted.Node = standby.Node
		wanted.Incarnation = standby.Incarnation
		wanted.Endpoint = standby.Endpoint
		wanted.Epoch = prior[i].Authority.Epoch + 1
		if next.Authority != wanted || next.Fencing == prior[i].Fencing || next.Fencing == "" ||
			next.Deleted || !reflect.DeepEqual(next.State, original.State) || !reflect.DeepEqual(next.Timers, original.Timers) {
			t.Fatalf("post-publication authority, snapshot or timer changed for entity %d: before=%+v after=%+v",
				original.Authority.Entity, original, next)
		}
	}
	return committed, after
}

func TestAutomaticStandbyPromotesLargeCell(t *testing.T) {
	fixture := newLargeStandbyFixture(t)
	cluster, store, before := fixture.authorityCluster, fixture.store, fixture.before
	spare := cluster.startStandby("spare-west")
	standby := fixture.standbyMember(spare)
	failedAt := time.Now()
	cluster.westProcess.stop()
	committed, after := fixture.awaitPromotion(standby, before, "")
	t.Logf("worker kill to published large-cell failover: %s", time.Since(failedAt))
	cluster.awaitTopologyViews(spare, fixture.positions)
	cluster.awaitTopologyViews(cluster.east, fixture.positions)

	old := before[0].Authority
	oldActor := mesh.Identity{Node: old.Node, Incarnation: old.Incarnation}
	if err := store.CheckMember(cluster.ctx, oldActor); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("old incarnation remained a live member at failover: %v", err)
	}
	cluster.westProcess = cluster.startWorker("former-large-primary-restarted", "west")
	restarted, err := store.Member(cluster.ctx, "west")
	if err != nil || restarted.Incarnation == old.Incarnation {
		t.Fatalf("the former worker did not start a new incarnation: %+v, %v", restarted, err)
	}
	for _, i := range []int{0, largeCellEntityCount / 2, largeCellEntityCount - 1} {
		prior := before[i]
		request := haCommand(prior.Authority.Entity, fmt.Sprintf("large-stale-%d", i), "stale", "forbidden")
		rejected := mesh.RoutedCommandV2{Authority: prior.Authority, Fencing: prior.Fencing, Request: request}
		err := mesh.Call(cluster.ctx, cluster.client, cluster.west, "/internal/v2/command", cluster.config.Secret, rejected, nil)
		if !httpStatus(err, http.StatusConflict) {
			t.Fatalf("restarted worker accepted the old routed write for entity %d: %v", prior.Authority.Entity, err)
		}
		if _, err := store.Commit(cluster.ctx, oldActor, prior, authority.Update{State: prior.State, Timers: prior.Timers}); !errors.Is(err, authority.ErrFenced) {
			t.Fatalf("store accepted expired authority for entity %d: %v", prior.Authority.Entity, err)
		}
	}
	spawn := entity.Spec{Kind: "stale-primary", Position: foundation.Vec2{X: -8}}
	if err := cluster.call(cluster.ctx, cluster.west, "/v1/spawn", spawn, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("restarted worker created an authority in its former cell: %v", err)
	}

	final, err := store.Topology(cluster.ctx)
	if err != nil || final.Version != committed.Version || final.ChangeID != committed.ChangeID ||
		final.Bounds != committed.Bounds || !slices.Equal(final.Assignments, committed.Assignments) {
		t.Fatalf("restart published another topology: %+v, %v", final, err)
	}
	preserved, err := store.List(cluster.ctx)
	if err != nil || len(preserved) != largeCellEntityCount {
		t.Fatalf("restart changed the large-cell cohort: %d records, %v", len(preserved), err)
	}
	for i, record := range preserved {
		expected := after[i]
		if record.Authority != expected.Authority || record.Fencing != expected.Fencing ||
			record.Deleted != expected.Deleted || !reflect.DeepEqual(record.State, expected.State) ||
			!reflect.DeepEqual(record.Timers, expected.Timers) {
			t.Fatalf("restart changed authoritative entity %d: %+v", expected.Authority.Entity, record)
		}
	}

	// A live standby can still act with the new fence.
	original := after[0]
	request := haCommand(original.Authority.Entity, "large-replacement-write", "recovered", "writable")
	requireAuthority(t, cluster.awaitCommand(spare, request), original.Authority.Entity, standby.Node, original.Authority.Epoch)
	written := failoverRecord(t, cluster.ctx, store, original.Authority.Entity)
	if written.Authority != original.Authority || written.Fencing != original.Fencing ||
		written.State.Version != original.State.Version+1 || string(written.State.Components["recovered"].Data) != "writable" ||
		!reflect.DeepEqual(written.Timers, original.Timers) {
		t.Fatalf("post-promotion write did not preserve the new owner and timer: %+v", written)
	}
}

func TestAutomaticStandbyResumesLargeCellAfterRestart(t *testing.T) {
	for _, scenario := range []struct {
		name, key string
		skip      uint64
		partial   bool
	}{
		{name: "before-publication", key: "/topology"},
		// Allow reservation, the target scan, and one source page.
		{name: "mid-scan", key: "/standby-recovery", skip: 3, partial: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			testStandbyRestart(t, scenario.key, scenario.skip, scenario.partial)
		})
	}
}

func testStandbyRestart(t *testing.T, key string, skip uint64, partial bool) {
	t.Helper()
	f := newLargeStandbyFixture(t)
	gate := startEtcdPutGate(t, f.authorityCluster.store, key, skip, false)
	spareAddress := authorityAddresses(t, 1)[0]
	spareEndpoint := "http://" + spareAddress
	first := f.startSpare("large-standby-before-publication", spareAddress, gate.endpoint)
	firstMember := f.standbyMember(spareEndpoint)
	gate.armed.Store(true)
	f.westProcess.stop()
	waitFor(t, f.ctx, "the first standby reaches the selected durable write", func(context.Context) error {
		select {
		case <-gate.reached:
			return nil
		default:
			return errors.New("the standby write has not reached the gate")
		}
	})

	topology, err := f.store.Topology(f.ctx)
	if err != nil || topology.Version != f.initial.Version || topology.ChangeID != f.initial.ChangeID {
		t.Fatalf("the held CAS exposed a new topology: %+v, %v", topology, err)
	}
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(authority.Namespace(f.config.World, f.config.Space))) + "/"
	plan, found, err := f.kv.Get(f.ctx, prefix+"standby-recovery")
	if err != nil || !found {
		t.Fatalf("no active durable standby plan before publication: %v, %v", found, err)
	}
	var pending struct {
		Plan mesh.TopologyPlan `json:"plan"`
	}
	if err := json.Unmarshal(plan.Data, &pending); err != nil || pending.Plan.ID == "" ||
		pending.Plan.ExpectedVersion != f.initial.Version {
		t.Fatalf("invalid active standby plan: %+v, %v", pending, err)
	}
	sourceFence := prefix + "standby-fences/" + base64.RawURLEncoding.EncodeToString([]byte(f.before[0].Authority.Node))
	if _, present, err := f.kv.Get(f.ctx, sourceFence); err != nil || !present {
		t.Fatalf("failed source has no durable admission fence: %v, %v", present, err)
	}
	competing := mesh.TopologyPlan{ID: "competing-topology", ExpectedVersion: f.initial.Version, Assignments: f.initial.Assignments}
	if _, err := f.store.ApplyTopology(f.ctx, competing); !errors.Is(err, authority.ErrFrozen) {
		t.Fatalf("competing topology was not blocked by recovery: %v", err)
	}
	staged := f.requireLargeCellStage(prefix, firstMember, partial)
	f.requireBlockedSourceRestart()

	// Kill the first standby while its write is held. The new process
	// resumes the plan and loses its successful publish response.
	restartedAt := time.Now()
	first.stop()
	ack := startEtcdPutGate(t, f.authorityCluster.store, "/topology", 0, true)
	ack.armed.Store(true)
	const successor = "large-standby-after-restart"
	f.startSpare(successor, spareAddress, ack.endpoint)
	restarted := f.standbyMember(spareEndpoint)
	if restarted.Incarnation == firstMember.Incarnation {
		t.Fatal("the standby did not start a new incarnation")
	}
	f.awaitPromotion(restarted, staged, pending.Plan.ID)
	t.Logf("standby restart to published large-cell failover: %s", time.Since(restartedAt))
	waitFor(t, f.ctx, "the replacement to reconcile its lost publishing acknowledgement", func(context.Context) error {
		select {
		case <-ack.dropped:
		default:
			return errors.New("the committed acknowledgement has not been discarded")
		}
		output, err := os.ReadFile(filepath.Join(f.work, successor+".log"))
		if err != nil {
			return err
		}
		if !strings.Contains(string(output), "standby took ownership of missing member cell") {
			return errors.New("the replacement has not yet confirmed publication")
		}
		return nil
	})
	f.awaitTopologyViews(spareEndpoint, f.positions)
	f.awaitTopologyViews(f.east, f.positions)
}

func (f *largeStandbyFixture) requireLargeCellStage(prefix string, member mesh.Member, partial bool) []authority.Record {
	f.t.Helper()
	values, err := f.kv.List(f.ctx, prefix+"records/")
	if err != nil || len(values) != largeCellEntityCount {
		f.t.Fatalf("read staged canonical rows: %d records, %v", len(values), err)
	}
	byID := make(map[foundation.EntityID]authority.Record, len(values))
	for _, value := range values {
		var r authority.Record
		if err := json.Unmarshal(value.Data, &r); err != nil {
			f.t.Fatal(err)
		}
		r.Revision = value.Revision
		byID[r.Authority.Entity] = r
	}
	staged := make([]authority.Record, len(f.before))
	var first authority.Record
	var preparedCount int
	for i, original := range f.before {
		current, found := byID[original.Authority.Entity]
		if !found || current.Deleted || !reflect.DeepEqual(current.State, original.State) ||
			!reflect.DeepEqual(current.Timers, original.Timers) {
			f.t.Fatalf("pre-publication stage lost or changed entity %d: %+v", original.Authority.Entity, current)
		}
		staged[i] = current
		if partial && current.Authority == original.Authority && current.Fencing == original.Fencing {
			continue
		}
		if current.Authority.Node != member.Node || current.Authority.Cell != member.Cell ||
			current.Authority.Incarnation != member.Incarnation || current.Authority.Endpoint != member.Endpoint ||
			current.Authority.Epoch != original.Authority.Epoch+1 || current.Fencing == original.Fencing {
			f.t.Fatalf("pre-publication stage has an unexpected owner for entity %d: %+v", original.Authority.Entity, current)
		}
		if preparedCount == 0 {
			first = current
		}
		preparedCount++
	}
	if preparedCount == 0 || (partial && preparedCount == len(f.before)) {
		f.t.Fatalf("fixture did not interrupt the intended stage: prepared %d of %d", preparedCount, len(f.before))
	}
	f.t.Logf("prepared before standby restart: %d/%d", preparedCount, len(f.before))

	// A staged row has a new incarnation, epoch, and fence. The current
	// placement still prevents that worker from writing.
	actor := mesh.Identity{Node: member.Node, Incarnation: member.Incarnation}
	restored, err := entity.Restore(first.State)
	if err != nil {
		f.t.Fatal(err)
	}
	command := haCommand(first.Authority.Entity, "held-standby-write", "unpublished", "forbidden")
	if err := restored.Apply(command.Command); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.store.Commit(f.ctx, actor, first, authority.Update{
		State: restored.Snapshot(), Timers: first.Timers,
	}); !errors.Is(err, authority.ErrFenced) {
		f.t.Fatalf("prepared standby wrote before topology publication: %v", err)
	}
	key := prefix + fmt.Sprintf("records/%x", first.Authority.Entity)
	if value, found, err := f.kv.Get(f.ctx, key); err != nil || !found || value.Revision != first.Revision {
		f.t.Fatalf("rejected pre-publication write changed the staged row: revision=%d, found=%v, %v", value.Revision, found, err)
	}
	return staged
}

func (f *largeStandbyFixture) requireBlockedSourceRestart() {
	f.t.Helper()
	const processName = "large-source-restart-while-staged"
	source := startService(f.t, f.work, processName, f.world,
		"-mesh", f.configPath, "-node", "west", "-listen", strings.TrimPrefix(f.west, "http://"), "-advertise", f.west,
		"-directory", f.directory, "-store", f.authorityCluster.store)
	deadline, cancel := context.WithTimeout(f.ctx, 12*time.Second)
	defer cancel()
	select {
	case <-source.done:
	case <-deadline.Done():
		f.t.Fatal("former source did not exit while the staged plan fenced its new incarnation")
	}
	output, err := os.ReadFile(filepath.Join(f.work, processName+".log"))
	if err != nil || source.waitErr == nil || !strings.Contains(string(output), authority.ErrFenced.Error()) {
		f.t.Fatalf("former source failed for a reason other than its admission fence: %v, %v, %s", source.waitErr, err, output)
	}
	if member, err := f.store.Member(f.ctx, "west"); !errors.Is(err, authority.ErrNoMember) {
		f.t.Fatalf("former source acquired membership during staging: %+v, %v", member, err)
	}
}
