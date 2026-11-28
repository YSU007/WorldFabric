package meshnode

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type dueTimerTransferKV struct {
	prepareTestBackend
	mu            sync.Mutex
	stages        []authority.Stage
	beginChecks   []authoritykv.Check
	beginWrites   []authoritykv.Write
	readyRevision int64
	commitChecks  []authoritykv.Check
	beforeBegin   func() error
	afterBegin    func() error
	beforeCommit  func() error
	afterCommit   func() error
}

func (kv *dueTimerTransferKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	var move *authority.Migration
	begin := false
	for _, check := range checks {
		if check.Revision == 0 && strings.Contains(check.Key, "/migrations/") {
			begin = true
		}
	}
	for _, write := range writes {
		if strings.Contains(write.Key, "/records/") && !write.Delete {
			var row authority.Record
			if err := json.Unmarshal(write.Data, &row); err != nil {
				return false, 0, err
			}
			move = row.Migration
		}
	}
	if begin && kv.beforeBegin != nil {
		change := kv.beforeBegin
		kv.beforeBegin = nil
		if err := change(); err != nil {
			return false, 0, err
		}
	}
	if move != nil && move.Stage == authority.Committed && kv.beforeCommit != nil {
		change := kv.beforeCommit
		kv.beforeCommit = nil
		if err := change(); err != nil {
			return false, 0, err
		}
	}
	ok, revision, err := kv.prepareTestBackend.TransactRevision(ctx, checks, writes)
	if err != nil || !ok || move == nil {
		return ok, revision, err
	}
	kv.mu.Lock()
	kv.stages = append(kv.stages, move.Stage)
	if begin {
		kv.beginChecks, kv.beginWrites = slices.Clone(checks), slices.Clone(writes)
	}
	if move.Stage == authority.TargetReady {
		kv.readyRevision = revision
	}
	if move.Stage == authority.Committed {
		kv.commitChecks = slices.Clone(checks)
	}
	kv.mu.Unlock()
	if begin && kv.afterBegin != nil {
		observe := kv.afterBegin
		kv.afterBegin = nil
		if err := observe(); err != nil {
			return false, 0, err
		}
	}
	if move.Stage == authority.Committed && kv.afterCommit != nil {
		observe := kv.afterCommit
		kv.afterCommit = nil
		if err := observe(); err != nil {
			return false, 0, err
		}
	}
	return ok, revision, nil
}

func crossCellTimerFixture(t *testing.T, ctx context.Context, kv *dueTimerTransferKV, direct bool) (*controlledHandoff, authority.Record, authority.CommandKey) {
	t.Helper()
	fixture := newControlledHandoffCohort(t, ctx, kv, 1, false, 1)
	source := fixture.nodes[0]
	for _, worker := range fixture.nodes {
		worker.config.SimulationMode = simulation.EventDriven
	}
	source.config.DurableEventTimerTransfer = direct
	before := fixture.before[0]
	command := entity.Command{
		Target: before.Authority.Entity, Kind: entity.MoveAndSetComponent,
		Vector: foundation.Vec2{X: 1, Y: 1}, Key: "march",
		Component: entity.Component{Public: true, Data: []byte("arrived")},
	}
	due := time.Now().Add(-time.Minute)
	next := authority.Timer{Group: "march", ID: "phase-z", At: due, Command: command}
	next.Command.Component.Data = []byte("remaining")
	timer := authority.Timer{Group: "march", ID: "phase-a", At: due, Command: command}
	row, err := source.store.Commit(ctx, source.identity(), before, authority.Update{
		State: before.State, Timers: []authority.Timer{next, timer},
	})
	if err != nil {
		t.Fatal(err)
	}
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := operationKey("fire-plan:"+timer.Group+":", timer.ID, timer.Command)
	if err != nil || key != *legacy {
		t.Fatalf("timer receipt changed: key=%+v legacy=%+v error=%v", key, legacy, err)
	}
	return fixture, row, key
}

type dueTimerTransferCase struct {
	direct, commitReady              bool
	loseBegin, loseReady, loseCommit bool
}

func verifyCrossCellTimerTransfer(t *testing.T, backend prepareTestBackend, tc dueTimerTransferCase) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: backend}
	fixture, before, key := crossCellTimerFixture(t, ctx, kv, tc.direct)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.DurableEventTimerCommit = tc.commitReady
	entityID := before.Authority.Entity
	var sealed authority.Record
	var receiptBeforeReady bool
	var errBeforeReady error
	kv.afterBegin = func() error {
		sealed, errBeforeReady = source.store.Get(ctx, entityID)
		if errBeforeReady == nil {
			receiptBeforeReady, errBeforeReady = source.store.LookupReceipt(ctx, entityID, key)
		}
		if tc.loseBegin {
			return authoritykv.ErrResultUnknown
		}
		return nil
	}
	if tc.loseReady {
		client := *source.http
		base := client.Transport
		client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
			reply, err := base.RoundTrip(request)
			if err == nil && request.URL.Path == "/internal/v2/ready" && reply.StatusCode == http.StatusOK {
				_ = reply.Body.Close()
				return nil, io.ErrUnexpectedEOF
			}
			return reply, err
		})
		source.http = &client
	}
	if tc.loseCommit {
		kv.afterCommit = func() error { return authoritykv.ErrResultUnknown }
	}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	wantStages := []authority.Stage{authority.Transferring, authority.TargetReady, authority.Committing, authority.Committed, authority.Forwarding}
	if tc.commitReady {
		wantStages = slices.Delete(wantStages, 2, 3)
	}
	if !tc.direct {
		wantStages = append([]authority.Stage{authority.Preparing, authority.Frozen}, wantStages...)
	}
	if !slices.Equal(kv.stages, wantStages) || kv.afterCommit != nil {
		t.Fatalf("durable stages=%v want=%v", kv.stages, wantStages)
	}
	if errBeforeReady != nil || receiptBeforeReady || sealed.Authority != before.Authority || sealed.Fencing != before.Fencing ||
		sealed.State.Version != before.State.Version || sealed.State.Position != before.State.Position || len(sealed.Timers) != 2 ||
		sealed.Migration == nil || sealed.Migration.Stage != wantStages[0] || sealed.Migration.Key == nil || *sealed.Migration.Key != key ||
		len(sealed.Migration.Timers) != 1 || sealed.Migration.Timers[0].ID != before.Timers[0].ID {
		t.Fatalf("invalid sealed source or premature receipt: source=%+v hit=%t error=%v", sealed, receiptBeforeReady, errBeforeReady)
	}
	assertDueTimerTransferEnvelope(t, fixture.prefix, kv, before)
	if tc.commitReady {
		assertTimerReadyCommitEnvelope(t, fixture.prefix, kv, source.topology.Load().revision)
	}
	final, err := source.store.Get(ctx, entityID)
	if err != nil || !target.owns(final) || final.Authority.Epoch != before.Authority.Epoch+1 || final.Fencing == before.Fencing ||
		final.State.Position != before.Timers[1].Command.Vector || final.State.Version != before.State.Version+1 ||
		string(final.State.Components["march"].Data) != "arrived" || len(final.Timers) != 1 || final.Timers[0].ID != before.Timers[0].ID ||
		final.Migration == nil || final.Migration.ID != sealed.Migration.ID {
		t.Fatalf("final owner, fence or timer state: %+v error=%v", final, err)
	}
	if views := target.localReplicas(fixture.bounds[1]); len(views) != 1 || views[0].View.Version != final.State.ViewVersion {
		t.Fatalf("activation did not publish final target projection: %+v", views)
	}
	if _, err := source.store.Commit(ctx, source.identity(), before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("old source wrote after commit: %v", err)
	}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	if current, err := source.store.Get(ctx, entityID); err != nil || current.Revision != final.Revision {
		t.Fatalf("source repeated the timer after ownership changed: %+v error=%v", current, err)
	}
	if hit, err := source.store.LookupReceipt(ctx, entityID, key); !hit || err != nil {
		t.Fatalf("no final idempotency receipt: hit=%t error=%v", hit, err)
	}
	journalHits := 0
	if _, err := source.store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.ID == key.ID {
			journalHits++
			if entry.Owner != target.member.Node || entry.Epoch != final.Authority.Epoch || entry.Outcome != authority.Applied ||
				entry.Effect == nil || entry.Effect.Vector != final.State.Position || string(entry.Effect.Component.Data) != "arrived" {
				t.Fatalf("unexpected timer journal entry: %+v", entry)
			}
		}
		return nil
	}); err != nil || journalHits != 1 {
		t.Fatalf("effects=%d error=%v", journalHits, err)
	}
}

func assertDueTimerTransferEnvelope(t *testing.T, prefix string, kv *dueTimerTransferKV, before authority.Record) {
	t.Helper()
	var records, topology, members, receipts, stamps, barriers int
	for _, check := range kv.beginChecks {
		switch key := strings.TrimPrefix(check.Key, prefix); {
		case strings.HasPrefix(key, "records/") && check.Revision == before.Revision:
			records++
		case key == "topology" && check.Revision > 0:
			topology++
		case strings.HasPrefix(key, "members/") && check.Revision > 0:
			members++
		case strings.HasPrefix(key, "receipts/") && check.Revision == 0:
			receipts++
		case strings.HasPrefix(key, "migrations/") && check.Revision == 0:
			stamps++
		}
	}
	for _, write := range kv.beginWrites {
		if write.Key == prefix+"migration-barrier" && !write.Delete {
			barriers++
		}
		if strings.HasPrefix(write.Key, prefix+"receipts/") {
			t.Fatalf("begin wrote a receipt before committing the effect: %+v", write)
		}
	}
	if records != 1 || topology != 1 || members != 2 || receipts != 1 || stamps != 1 || barriers != 1 {
		t.Fatalf("invalid Begin CAS envelope: records=%d topology=%d members=%d receipts=%d stamps=%d barriers=%d checks=%+v",
			records, topology, members, receipts, stamps, barriers, kv.beginChecks)
	}
}

func assertTimerReadyCommitEnvelope(t *testing.T, prefix string, kv *dueTimerTransferKV, topologyRevision int64) {
	t.Helper()
	var ready, topo, members, noReceipt int
	for _, check := range kv.commitChecks {
		switch key := strings.TrimPrefix(check.Key, prefix); {
		case strings.HasPrefix(key, "records/") && check.Revision == kv.readyRevision:
			ready++
		case key == "topology" && check.Revision == topologyRevision:
			topo++
		case strings.HasPrefix(key, "members/") && check.Revision > 0:
			members++
		case strings.HasPrefix(key, "receipts/") && check.Revision == 0:
			noReceipt++
		}
	}
	if kv.readyRevision <= 0 || topologyRevision <= 0 || ready != 1 || topo != 1 || members != 2 || noReceipt != 1 {
		t.Fatalf("Commit did not compare the actual Ready revision, topology and both members plus absent receipt: %+v", kv.commitChecks)
	}
}

func TestDueTimerTransferStagesAndReceipts(t *testing.T) {
	for _, scenario := range []struct {
		name string
		dueTimerTransferCase
	}{
		{name: "legacy"},
		{name: "direct", dueTimerTransferCase: dueTimerTransferCase{direct: true}},
		{name: "ambiguous_begin", dueTimerTransferCase: dueTimerTransferCase{direct: true, loseBegin: true}},
		{name: "ambiguous_ready", dueTimerTransferCase: dueTimerTransferCase{direct: true, loseReady: true}},
		{name: "commit_ready", dueTimerTransferCase: dueTimerTransferCase{direct: true, commitReady: true}},
		{name: "commit_ready_ambiguous_commit", dueTimerTransferCase: dueTimerTransferCase{direct: true, commitReady: true, loseCommit: true}},
		{name: "commit_ready_ambiguous_ready", dueTimerTransferCase: dueTimerTransferCase{direct: true, commitReady: true, loseReady: true}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			verifyCrossCellTimerTransfer(t, authoritykv.NewMemory(), scenario.dueTimerTransferCase)
		})
	}
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native_ambiguous_begin_and_ready", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyCrossCellTimerTransfer(t, backend, dueTimerTransferCase{direct: true, commitReady: true, loseBegin: true, loseReady: true, loseCommit: true})
		})
	}
}

func TestDueTimerReadyCommitRequiresPersistedTargetReady(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: authoritykv.NewMemory()}
	fixture, before, key := crossCellTimerFixture(t, ctx, kv, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.DurableEventTimerCommit = true
	client := *source.http
	original := source.http
	client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path == "/internal/v2/ready" {
			// A response alone cannot authorize the source to commit.
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		}
		return original.Transport.RoundTrip(request)
	})
	source.http = &client
	if err := source.runTick(ctx, tickEvents); !errors.Is(err, ErrPeerUnavailable) {
		t.Fatalf("premature ACK returned %v, want unavailable", err)
	}
	id := before.Authority.Entity
	pending, err := source.store.Get(ctx, id)
	if err != nil || pending.Migration == nil || pending.Migration.Stage != authority.Transferring ||
		pending.Authority != before.Authority || pending.Fencing != before.Fencing ||
		len(pending.Timers) != len(before.Timers) {
		t.Fatalf("premature ACK affected ownership or consumed a timer: row=%+v err=%v", pending, err)
	}
	if hit, err := source.store.LookupReceipt(ctx, id, key); hit || err != nil {
		t.Fatalf("receipt exists without durable Ready: hit=%t err=%v", hit, err)
	}
	if !slices.Equal(kv.stages, []authority.Stage{authority.Transferring}) {
		t.Fatalf("unexpected stages without target work: %v", kv.stages)
	}

	source.http = original
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	final, err := source.store.Get(ctx, id)
	if err != nil || !target.owns(final) || final.Migration == nil || final.Migration.ID != pending.Migration.ID ||
		final.State.Version != before.State.Version+1 || len(final.Timers) != 1 {
		t.Fatalf("original migration did not finish: %+v err=%v", final, err)
	}
	if !slices.Equal(kv.stages, []authority.Stage{authority.Transferring, authority.TargetReady, authority.Committed, authority.Forwarding}) {
		t.Fatalf("unexpected recovered stages: %v", kv.stages)
	}
}

func TestDueTimerReadyCommitFencesReplacedTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: authoritykv.NewMemory()}
	fixture, before, key := crossCellTimerFixture(t, ctx, kv, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.DurableEventTimerCommit = true
	kv.beforeCommit = func() error { return replaceTimerTransferMember(ctx, target) }
	if err := source.runTick(ctx, tickEvents); err == nil || kv.beforeCommit != nil {
		t.Fatalf("final CAS did not hit the target replacement test: %v", err)
	}
	current, err := source.store.Get(ctx, before.Authority.Entity)
	if err != nil || current.Migration == nil || current.Migration.Stage != authority.Aborted ||
		current.Authority != before.Authority || current.Fencing != before.Fencing ||
		current.State.Version != before.State.Version || len(current.Timers) != len(before.Timers) {
		t.Fatalf("replaced target changed the canonical source: current=%+v err=%v", current, err)
	}
	if hit, err := source.store.LookupReceipt(ctx, before.Authority.Entity, key); hit || err != nil {
		t.Fatalf("replaced target left a receipt: hit=%t err=%v", hit, err)
	}
	if !slices.Equal(kv.stages, []authority.Stage{authority.Transferring, authority.TargetReady, authority.Aborted}) {
		t.Fatalf("unexpected stages after target replacement: %v", kv.stages)
	}
}

func TestDueTimerReadyCommitLeavesOrdinaryCommandHandoffUnchanged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: authoritykv.NewMemory()}
	fixture, before, timerKey := crossCellTimerFixture(t, ctx, kv, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	source.config.DurableEventTimerCommit = true
	command := before.Timers[1].Command
	if result, err := source.Command(ctx, mesh.CommandRequest{ID: "ordinary-change", Command: command}); err != nil || result.Node != target.member.Node {
		t.Fatalf("ordinary command did not migrate: result=%+v err=%v", result, err)
	}
	want := []authority.Stage{authority.Preparing, authority.Frozen, authority.Transferring, authority.TargetReady,
		authority.Committing, authority.Committed, authority.Forwarding}
	if !slices.Equal(kv.stages, want) {
		t.Fatalf("ordinary command changed stages: %v", kv.stages)
	}
	if current, err := source.store.Get(ctx, before.Authority.Entity); err != nil || len(current.Timers) != len(before.Timers) {
		t.Fatalf("ordinary command consumed a pending timer: row=%+v err=%v", current, err)
	}
	if hit, err := source.store.LookupReceipt(ctx, before.Authority.Entity, timerKey); hit || err != nil {
		t.Fatalf("ordinary command wrote a timer receipt: hit=%t err=%v", hit, err)
	}
}

func TestDueTimerReadyCommitPreservesSourceLeaseRecovery(t *testing.T) {
	t.Run("controlled_lease_loss", func(t *testing.T) {
		verifyDueTimerReadyLeaseLoss(t, authoritykv.NewMemory())
	})
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native_lease_expiration", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyDueTimerReadyLeaseLoss(t, backend)
		})
	}
}

func verifyDueTimerReadyLeaseLoss(t *testing.T, backend prepareTestBackend) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: backend}
	fixture, before, key := crossCellTimerFixture(t, ctx, kv, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	target.config.DurableEventTimerTransfer, target.config.DurableEventTimerCommit = true, true
	id := before.Authority.Entity
	etcd, native := backend.(*authoritykv.Etcd)
	if native {
		lease, err := etcd.GrantLease(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		newSource := source.member
		newSource.Incarnation += "-leased"
		if err := source.store.AttachLeased(ctx, newSource, lease.ID); err != nil {
			t.Fatal(err)
		}
		source.member = newSource
		before, err = source.store.Recover(ctx, source.identity(), id)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		// Record the durable lease witness and later remove the ephemeral
		// membership key. The native mode exercises actual expiry.
		leaseKey := fixture.prefix + "leased-members/" + base64.RawURLEncoding.EncodeToString([]byte(source.member.Node))
		witness := authoritykv.Write{Key: leaseKey, Data: []byte(source.member.Incarnation)}
		if ok, err := backend.Transact(ctx, []authoritykv.Check{{Key: leaseKey}}, []authoritykv.Write{witness}); !ok || err != nil {
			t.Fatalf("lease witness fixture applied=%t err=%v", ok, err)
		}
	}
	command := before.Timers[1].Command
	state, err := entity.Restore(before.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(command); err != nil {
		t.Fatal(err)
	}
	top := source.topology.Load()
	move := authority.Migration{ID: "ready-source-expiry", Target: target.identity(), TargetCell: target.member.Cell,
		GeometryVersion: top.value.EffectiveGeometryVersion(), Destination: state.Snapshot(),
		Key: &key, Effect: &command, Timers: slices.Clone(before.Timers[:1])}
	sealed, err := source.store.BeginDueTimerTransfer(ctx, source.identity(), before, move, time.Now(), top.revision)
	if err != nil || !sealed.ProvesDueTimerTransfer() {
		t.Fatalf("could not stage an eligible timer: %+v err=%v", sealed, err)
	}
	if err := mesh.Call(ctx, source.http, target.member.Endpoint, "/internal/v2/ready", source.config.Secret,
		mesh.MigrationNotice{Entity: id, MigrationID: move.ID}, nil); err != nil {
		t.Fatal(err)
	}
	if !native {
		if err := source.store.Detach(ctx, source.identity()); err != nil {
			t.Fatal(err)
		}
	}
	wait := time.NewTicker(25 * time.Millisecond)
	defer wait.Stop()
	for {
		err := source.store.CheckMember(ctx, source.identity())
		if errors.Is(err, authority.ErrNoMember) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-wait.C:
		}
	}

	ready, err := source.store.Get(ctx, id)
	if err != nil || ready.Migration == nil || ready.Migration.Stage != authority.TargetReady || !ready.ProvesDueTimerTransfer() {
		t.Fatalf("Ready was lost before recovery: row=%+v err=%v", ready, err)
	}
	if _, err := target.store.AdvanceFrom(ctx, target.identity(), ready, authority.Committed); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("current Ready authorizes Commit directly after source expiry: %v", err)
	}
	if hit, err := target.store.LookupReceipt(ctx, id, key); hit || err != nil {
		t.Fatalf("timer settled without recovery: hit=%t err=%v", hit, err)
	}
	if err := target.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	final, err := target.store.Get(ctx, id)
	if err != nil || !target.owns(final) || final.Migration == nil || final.Migration.ID != move.ID ||
		final.Authority.Epoch != before.Authority.Epoch+1 || final.Fencing == before.Fencing ||
		final.State.Position != command.Vector || final.State.Version != before.State.Version+1 ||
		len(final.Timers) != 1 || final.Timers[0].ID != before.Timers[0].ID {
		t.Fatalf("lease recovery did not settle the original move once: row=%+v err=%v", final, err)
	}
	if !slices.Equal(kv.stages, []authority.Stage{authority.Transferring, authority.TargetReady, authority.Recovering, authority.Committed}) {
		t.Fatalf("expiry did not use the fenced recovery stages: %v", kv.stages)
	}
	if hit, err := target.store.LookupReceipt(ctx, id, key); !hit || err != nil {
		t.Fatalf("no receipt after recovery: hit=%t err=%v", hit, err)
	}
}

func TestDueTimerTransferRejectsFirstCASRaces(t *testing.T) {
	for _, race := range []string{"timer_replaced", "topology_changed", "topology_revision_changed", "member_replaced", "target_replaced"} {
		t.Run(race, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &dueTimerTransferKV{prepareTestBackend: authoritykv.NewMemory()}
			fixture, before, key := crossCellTimerFixture(t, ctx, kv, true)
			source := fixture.nodes[0]
			id := before.Authority.Entity
			expectedRow := before
			wantErr := authority.ErrConflict
			if race == "member_replaced" {
				wantErr = authority.ErrFenced
			}
			if race == "target_replaced" {
				wantErr = authority.ErrNoMember
			}
			kv.beforeBegin = func() error {
				switch race {
				case "timer_replaced":
					timers := slices.Clone(before.Timers)
					timers[1].At = timers[1].At.Add(time.Hour)
					timers[1].Command.Vector.Y++
					next, err := source.store.Commit(ctx, source.identity(), before, authority.Update{State: before.State, Timers: timers})
					expectedRow = next
					return err
				case "topology_changed":
					top := source.topology.Load()
					assignments := slices.Clone(top.value.Assignments)
					for index := range assignments {
						if assignments[index].Node == source.member.Node {
							assignments[index].Bounds.Max.X = -0.25
						} else {
							assignments[index].Bounds.Min.X = -0.25
						}
					}
					_, err := source.store.ApplyTopology(ctx, mesh.TopologyPlan{
						ID: "move-boundary", ExpectedVersion: top.value.Version, Assignments: assignments,
					})
					return err
				case "topology_revision_changed":
					// Publish the same public topology under a new exact
					// storage revision, as after an abandoned admission.
					key := fixture.prefix + "topology"
					row, found, err := kv.Get(ctx, key)
					if err != nil || !found {
						return errors.Join(err, authority.ErrNotFound)
					}
					ok, err := kv.Transact(ctx, []authoritykv.Check{{Key: key, Revision: row.Revision}}, []authoritykv.Write{{Key: key, Data: row.Data}})
					if !ok {
						return errors.Join(err, errors.New("fixture could not replace topology revision"))
					}
					return err
				case "target_replaced":
					return replaceTimerTransferMember(ctx, fixture.nodes[1])
				default:
					return replaceTimerTransferMember(ctx, source)
				}
			}
			if err := source.runTick(ctx, tickEvents); !errors.Is(err, wantErr) {
				t.Fatalf("racing %s resulted in %v, want %v", race, err, wantErr)
			}
			if kv.beforeBegin != nil || len(kv.stages) != 0 || fixture.peerRequests.Load() != 0 {
				t.Fatalf("stale transfer progressed: stages=%v peers=%d", kv.stages, fixture.peerRequests.Load())
			}
			current, err := source.store.Get(ctx, id)
			if err != nil || current.Authority != before.Authority || current.Fencing != before.Fencing ||
				current.State.Version != before.State.Version || current.State.Position != before.State.Position ||
				current.Migration != nil || len(current.Timers) != 2 ||
				!current.Timers[1].At.Equal(expectedRow.Timers[1].At) || current.Timers[1].Command.Vector != expectedRow.Timers[1].Command.Vector {
				t.Fatalf("stale timer intent changed the row: current=%+v error=%v", current, err)
			}
			if hit, err := source.store.LookupReceipt(ctx, id, key); err != nil || hit {
				t.Fatalf("rejected migration left a receipt: hit=%t error=%v", hit, err)
			}
		})
	}
}

func replaceTimerTransferMember(ctx context.Context, worker *Node) error {
	if err := worker.store.Detach(ctx, worker.identity()); err != nil {
		return err
	}
	replacement := worker.member
	replacement.Incarnation = "replacement"
	return worker.store.Attach(ctx, replacement)
}

func TestDueTimerTransferRecoveryRetainsTimerUntilCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: authoritykv.NewMemory()}
	fixture, before, key := crossCellTimerFixture(t, ctx, kv, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	oldActor := source.identity()
	kv.afterBegin = func() error {
		if err := replaceTimerTransferMember(ctx, source); err != nil {
			return err
		}
		return authoritykv.ErrResultUnknown
	}
	if err := source.runTick(ctx, tickEvents); err == nil {
		t.Fatal("lost source incarnation acknowledged the timer")
	}
	if !slices.Equal(kv.stages, []authority.Stage{authority.Transferring}) {
		t.Fatalf("source/peer advanced without a live source: %v", kv.stages)
	}
	id := before.Authority.Entity
	sealed, err := source.store.Get(ctx, id)
	if err != nil || sealed.Migration == nil || sealed.Migration.Stage != authority.Transferring || sealed.Fencing != before.Fencing {
		t.Fatalf("unknown timer start was lost or changed: %+v error=%v", sealed, err)
	}
	if _, err := source.store.AdvanceFrom(ctx, target.identity(), sealed, authority.TargetReady); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("target accepted Ready for a dead source: %v", err)
	}
	if hit, err := source.store.LookupReceipt(ctx, id, key); err != nil || hit {
		t.Fatalf("unready migration left a receipt: hit=%t error=%v", hit, err)
	}
	newMember, err := source.store.Member(ctx, oldActor.Node)
	if err != nil {
		t.Fatal(err)
	}
	replacement := mesh.Identity{Node: newMember.Node, Incarnation: newMember.Incarnation}
	recovered, err := source.store.Recover(ctx, replacement, id)
	if err != nil || recovered.Migration == nil || recovered.Migration.ID != sealed.Migration.ID || recovered.Migration.Stage != authority.Aborted ||
		recovered.Fencing == before.Fencing || recovered.Authority.Epoch != before.Authority.Epoch+1 ||
		recovered.State.Position != before.State.Position || recovered.State.Version != before.State.Version ||
		len(recovered.Timers) != 2 || recovered.Timers[1].ID != before.Timers[1].ID {
		t.Fatalf("recovery did not abort while preserving state and both timers: %+v error=%v", recovered, err)
	}
	if _, err := source.store.Commit(ctx, oldActor, before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("retired source regained authority: %v", err)
	}
	kv.afterBegin = nil
	source.member = newMember
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	final, err := source.store.Get(ctx, id)
	if err != nil || !target.owns(final) || final.Fencing == recovered.Fencing || final.Authority.Epoch != recovered.Authority.Epoch+1 ||
		final.State.Version != before.State.Version+1 || len(final.Timers) != 1 || final.Timers[0].ID != before.Timers[0].ID ||
		final.Migration == nil || final.Migration.ID == sealed.Migration.ID || final.State.Position != before.Timers[1].Command.Vector {
		t.Fatalf("new incarnation did not settle the original timer: %+v error=%v", final, err)
	}
	if hit, err := source.store.LookupReceipt(ctx, id, key); err != nil || !hit {
		t.Fatalf("recovered operation lacks its original receipt: hit=%t error=%v", hit, err)
	}
}

func TestDueTimerTransferUnknownWithoutObservedBegin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: authoritykv.NewMemory()}
	fixture, before, key := crossCellTimerFixture(t, ctx, kv, true)
	source := fixture.nodes[0]
	id := before.Authority.Entity
	kv.beforeBegin = func() error { return authoritykv.ErrResultUnknown }
	if err := source.runTick(ctx, tickEvents); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("unknown Begin returned %v", err)
	}
	if current, err := source.store.Get(ctx, id); err != nil || current.Revision != before.Revision || current.Migration != nil {
		t.Fatalf("unobserved Begin retried the timer in the same tick: current=%+v error=%v", current, err)
	}
	if fixture.peerRequests.Load() != 0 || len(kv.stages) != 0 {
		t.Fatalf("unobserved Begin contacted target or wrote stages: peers=%d stages=%v", fixture.peerRequests.Load(), kv.stages)
	}
	if hit, err := source.store.LookupReceipt(ctx, id, key); err != nil || hit {
		t.Fatalf("unobserved Begin left a receipt: hit=%t error=%v", hit, err)
	}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	if final, err := source.store.Get(ctx, id); err != nil || !fixture.nodes[1].owns(final) || final.State.Version != before.State.Version+1 {
		t.Fatalf("later inventory could not settle the still-pending timer once: final=%+v error=%v", final, err)
	}
}

func TestDueTimerTransferRejectsForgedTimerProofs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kv := &dueTimerTransferKV{prepareTestBackend: authoritykv.NewMemory()}
	fixture, before, key := crossCellTimerFixture(t, ctx, kv, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	top := source.topology.Load()
	timer := before.Timers[1]
	for _, wrong := range []string{"not_due", "wrong_first_timer", "wrong_digest", "more_timers_removed", "forged_destination"} {
		t.Run(wrong, func(t *testing.T) {
			cutoff := timer.At
			command := timer.Command
			request := authority.Migration{
				ID: wrong, Target: target.identity(), TargetCell: target.member.Cell,
				GeometryVersion: top.value.EffectiveGeometryVersion(), Key: &key, Effect: &command,
				Timers: []authority.Timer{before.Timers[0]},
			}
			switch wrong {
			case "not_due":
				cutoff = cutoff.Add(-time.Nanosecond)
			case "wrong_first_timer":
				other := before.Timers[0]
				command = other.Command
				otherKey, err := other.FiringKey()
				if err != nil {
					t.Fatal(err)
				}
				request.Key = &otherKey
				request.Timers = []authority.Timer{timer}
			case "wrong_digest":
				request.Key = &authority.CommandKey{ID: key.ID, Digest: strings.Repeat("0", 64)}
			case "more_timers_removed":
				request.Timers = []authority.Timer{}
			}
			state, err := entity.Restore(before.State)
			if err != nil {
				t.Fatal(err)
			}
			if err := state.Apply(command); err != nil {
				t.Fatal(err)
			}
			request.Destination = state.Snapshot()
			if wrong == "forged_destination" {
				request.Destination.Components["private"] = entity.Component{Data: []byte("forged")}
			}
			if _, err := source.store.BeginDueTimerTransfer(ctx, source.identity(), before, request, cutoff, top.revision); !errors.Is(err, authority.ErrConflict) {
				t.Fatalf("invalid due-timer proof %q managed to begin a migration: %v", wrong, err)
			}
		})
	}
	if current, err := source.store.Get(ctx, before.Authority.Entity); err != nil || current.Revision != before.Revision || current.Migration != nil {
		t.Fatalf("invalid due-timer proof changed the authoritative row: current=%+v error=%v", current, err)
	}
}
