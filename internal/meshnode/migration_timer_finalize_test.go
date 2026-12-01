package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type timerFinalizeBackend interface {
	prepareTestBackend
	authoritykv.WindowStore
}

type timerFinalizeTestKV struct {
	*dueTimerTransferKV
	windows      authoritykv.WindowStore
	loseCommit   bool
	beforeCommit func(context.Context) error
}

func (kv *timerFinalizeTestKV) ReadWindows(ctx context.Context, windows [2]authoritykv.ReadWindow,
	exact []string,
) (authoritykv.WindowSnapshot, error) {
	return kv.windows.ReadWindows(ctx, windows, exact)
}

func (kv *timerFinalizeTestKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	for _, write := range writes {
		if !strings.Contains(write.Key, "/records/") || write.Delete {
			continue
		}
		var row authority.Record
		if err := json.Unmarshal(write.Data, &row); err != nil {
			return false, 0, err
		}
		if row.Migration == nil || !row.Migration.TimerTargetFinalize || row.Migration.Stage != authority.Committed {
			continue
		}
		kv.mu.Lock()
		beforeCommit := kv.beforeCommit
		kv.mu.Unlock()
		if beforeCommit != nil {
			if err := beforeCommit(ctx); err != nil {
				return false, 0, err
			}
		}
		ok, revision, err := kv.dueTimerTransferKV.TransactRevision(ctx, checks, writes)
		if err == nil && ok && kv.loseCommit {
			return false, 0, authoritykv.ErrResultUnknown
		}
		return ok, revision, err
	}
	return kv.dueTimerTransferKV.TransactRevision(ctx, checks, writes)
}

func TestDueTimerTargetFinalize(t *testing.T) {
	for _, scenario := range []string{"lost_peer_ack", "lost_storage_ack", "lost_storage_ack_no_remaining", "first_peer_timeout", "false_peer_ack", "missing_route"} {
		t.Run(scenario, func(t *testing.T) {
			verifyDueTimerTargetFinalize(t, authoritykv.NewMemory(), scenario)
		})
	}
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		for _, scenario := range []string{"lost_peer_ack", "lost_storage_ack", "lost_storage_ack_no_remaining", "first_peer_timeout"} {
			t.Run("native_"+scenario, func(t *testing.T) {
				backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
				if err != nil {
					t.Fatal(err)
				}
				verifyDueTimerTargetFinalize(t, backend, scenario)
			})
		}
	}
}

func verifyDueTimerTargetFinalize(t *testing.T, backend timerFinalizeBackend, scenario string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	noRemaining := scenario == "lost_storage_ack_no_remaining"
	lostStorage := noRemaining || scenario == "lost_storage_ack"
	kv := &timerFinalizeTestKV{
		windows: backend, dueTimerTransferKV: &dueTimerTransferKV{prepareTestBackend: backend},
		loseCommit: lostStorage,
	}
	const width = 2
	fixture := newControlledHandoffCohortWithDeadline(t, ctx, kv, 1, false, width, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	for _, node := range fixture.nodes {
		node.config.SimulationMode = simulation.EventDriven
		node.config.DurableEventTimerTransfer = true
		node.config.DurableEventTimerActivation = true
		node.config.DurableEventTimerTargetFinalize = true
	}
	target.config.DurableEventTimerTargetFinalize = scenario != "missing_route"
	pending := make(map[foundation.EntityID]authority.Record)
	receipts := make(map[foundation.EntityID]authority.CommandKey)
	for _, row := range fixture.before {
		id := row.Authority.Entity
		command := entity.Command{Target: id, Kind: entity.MoveAndSetComponent,
			Vector: foundation.Vec2{X: 1, Y: row.State.Position.Y},
			Key:    "march", Component: entity.Component{Data: []byte("arrived"), Public: true}}
		due := authority.Timer{Group: "march", ID: "arrival", At: time.Now().Add(-time.Minute), Command: command}
		timers := []authority.Timer{due}
		if !noRemaining {
			remaining := authority.Timer{Group: "march", ID: "later", At: time.Now().Add(time.Hour), Command: command}
			timers = []authority.Timer{remaining, due}
		}
		record, err := source.store.Commit(ctx, source.identity(), row, authority.Update{
			State: row.State, Timers: timers,
		})
		if err != nil {
			t.Fatal(err)
		}
		key, err := due.FiringKey()
		if err != nil {
			t.Fatal(err)
		}
		pending[id], receipts[id] = record, key
	}

	var notices []mesh.FinalizeTimerTransferNotice
	firstAttempt := make(map[foundation.EntityID]mesh.FinalizeTimerTransferNotice)
	scalarReady, activation := 0, 0
	client := *source.http
	actualTransport := client.Transport
	client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/internal/v2/ready":
			scalarReady++
		case activateTimerPath, "/internal/v2/activate":
			activation++
		case finalizeTimerPath:
			raw, err := io.ReadAll(request.Body)
			if err != nil {
				return nil, err
			}
			if err := request.Body.Close(); err != nil {
				return nil, err
			}
			var notice mesh.FinalizeTimerTransferNotice
			if err := json.Unmarshal(raw, &notice); err != nil {
				return nil, err
			}
			notices = append(notices, notice)
			if scenario == "first_peer_timeout" {
				previous, ok := firstAttempt[notice.Entity]
				if !ok {
					firstAttempt[notice.Entity] = notice
					<-request.Context().Done()
					return nil, request.Context().Err()
				}
				if previous != notice {
					t.Errorf("finalize retry changed the fenced preparation: first=%+v retry=%+v", previous, notice)
				}
			}
			if scenario == "false_peer_ack" {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			}
			request.Body = io.NopCloser(bytes.NewReader(raw))
			reply, err := actualTransport.RoundTrip(request)
			if scenario == "lost_peer_ack" && err == nil && reply.StatusCode == http.StatusOK {
				reply.Body.Close()
				return nil, io.ErrUnexpectedEOF
			}
			return reply, err
		}
		return actualTransport.RoundTrip(request)
	})
	source.http = &client

	err := source.runTick(ctx, tickEvents)
	if scenario == "false_peer_ack" {
		if !errors.Is(err, authoritykv.ErrResultUnknown) {
			t.Fatalf("unproved peer ACK accepted: %v", err)
		}
		for _, notice := range notices {
			row, err := source.store.Get(ctx, notice.Entity)
			if err != nil || row.Migration == nil || row.Migration.Stage != authority.Transferring ||
				row.Migration.ID != notice.MigrationID {
				t.Fatalf("false ACK lost the original pending migration: %+v err=%v", row, err)
			}
		}
		err = source.runTick(ctx, tickEvents)
	}
	wantCalls, wantRetries := width, uint64(0)
	if scenario == "first_peer_timeout" {
		wantCalls, wantRetries = 2*width, width
	}
	if err != nil || len(notices) != wantCalls || source.load.timerTargetFinalize.retried.Load() != wantRetries {
		t.Fatalf("finalize outcome err=%v notices=%d retries=%d", err, len(notices), source.load.timerTargetFinalize.retried.Load())
	}
	usedScalar := scenario == "false_peer_ack" || scenario == "missing_route"
	if (scalarReady == width) != usedScalar || (activation == width) != usedScalar {
		t.Fatalf("unexpected scalar Ready or activation traffic: %d/%d", scalarReady, activation)
	}

	if lostStorage {
		for _, notice := range notices {
			if target.hasLocalReplica(notice.Entity) {
				t.Fatal("target treated an unconfirmed storage result as published")
			}
		}
		if err := target.refreshEventInventory(ctx); err != nil {
			t.Fatal(err)
		}
		for _, notice := range notices {
			if !target.hasLocalReplica(notice.Entity) {
				t.Fatal("V5 inventory did not recover target publication after lost storage ACK")
			}
		}
	}

	latest := make(map[foundation.EntityID]authority.Record)
	for _, notice := range notices {
		row, err := target.store.Get(ctx, notice.Entity)
		origin := pending[notice.Entity]
		if err != nil || !target.owns(row) || row.Authority.Epoch != origin.Authority.Epoch+1 ||
			row.Fencing == origin.Fencing || row.State.Version != origin.State.Version+1 ||
			row.State.ViewVersion != origin.State.ViewVersion+1 || row.Migration == nil ||
			row.Migration.ID != notice.MigrationID || row.Migration.Stage != authority.Committed ||
			string(row.State.Components["march"].Data) != "arrived" {
			t.Fatalf("invalid finalized timer: %+v err=%v", row, err)
		}
		if (noRemaining && len(row.Timers) != 0) || (!noRemaining && (len(row.Timers) != 1 || row.Timers[0].ID != "later")) {
			t.Fatalf("unexpected surviving timers: %+v", row.Timers)
		}
		if _, err := source.store.Commit(ctx, source.identity(), origin, authority.Update{State: origin.State}); !errors.Is(err, authority.ErrFenced) {
			t.Fatalf("old source can write after finalize: %v", err)
		}
		latest[notice.Entity] = row
		if err := target.acceptFinalizeTimerTransfer(ctx, notice); err != nil {
			t.Fatalf("terminal replay: %v", err)
		}
		after, err := target.store.Get(ctx, notice.Entity)
		if err != nil || after.Revision != row.Revision {
			t.Fatalf("terminal replay wrote revision %d after %d err=%v", after.Revision, row.Revision, err)
		}
		if !target.hasLocalReplica(notice.Entity) {
			t.Fatal("target publication did not install current canonical state")
		}
	}

	for i, node := range fixture.nodes {
		candidates, err := node.workIndex.ListEventCandidates(ctx, node.identity(), time.Now().Add(2*time.Hour))
		wantDeadlines := i * width
		if noRemaining {
			wantDeadlines = 0
		}
		if err != nil || candidates.RecoveryRows != 0 || candidates.DeadlineRows != wantDeadlines {
			t.Fatalf("V5 markers for %s: recovered=%d deadlines=%d err=%v",
				node.member.Node, candidates.RecoveryRows, candidates.DeadlineRows, err)
		}
	}
	revisions := make(map[int64]bool)
	_, err = source.store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		record, belongs := latest[entry.Entity]
		if !belongs || entry.ID != receipts[entry.Entity].ID {
			return nil
		}
		if revisions[entry.Revision] || entry.Revision != record.Revision || entry.Epoch != record.Authority.Epoch ||
			entry.Outcome != authority.Applied || entry.Digest != receipts[entry.Entity].Digest ||
			entry.ViewVersion != record.State.ViewVersion || entry.Version != record.State.Version ||
			entry.Effect == nil || string(entry.Effect.Component.Data) != "arrived" {
			t.Fatalf("invalid or duplicated journal settlement: %+v", entry)
		}
		revisions[entry.Revision] = true
		return nil
	})
	if err != nil || len(revisions) != width {
		t.Fatalf("expected %d independent journal revisions, got %d err=%v", width, len(revisions), err)
	}
	metrics := &source.load.timerTargetFinalize
	var wantTargetApplied, wantConfirmed uint64 = width, width
	if usedScalar || lostStorage {
		wantTargetApplied = 0
	}
	if usedScalar {
		wantConfirmed = 0
	}
	if metrics.requested.Load() != width || metrics.confirmed.Load() != wantConfirmed ||
		target.load.timerTargetFinalize.targetApplied.Load() != wantTargetApplied ||
		(metrics.unsupported.Load() == width) != (scenario == "missing_route") ||
		(metrics.unresolved.Load() == width) != (scenario == "false_peer_ack") {
		t.Fatal("timer finalize counters confused completed CAS, receipts, and fallback")
	}
	if !usedScalar && (slices.Contains(kv.stages, authority.TargetReady) || slices.Contains(kv.stages, authority.Committing)) {
		t.Fatalf("delegation wrote intermediate stages: %v", kv.stages)
	}
	if noRemaining {
		verifyTimerFinalizationAfterReturn(t, ctx, source, target, notices[0], latest[notices[0].Entity])
	}
}

func verifyTimerFinalizationAfterReturn(t *testing.T, ctx context.Context, source, target *Node,
	notice mesh.FinalizeTimerTransferNotice, committed authority.Record,
) {
	t.Helper()
	returned, err := target.applyDurable(ctx, committed, entity.Command{
		Target: notice.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: -1, Y: committed.State.Position.Y},
	}, nil, nil)
	if err != nil || !source.owns(returned) || returned.Authority.Epoch != committed.Authority.Epoch+1 ||
		returned.Revision <= committed.Revision || returned.Migration == nil || returned.Migration.ID == notice.MigrationID {
		t.Fatalf("follow-up migration did not supersede the committed timer: %+v err=%v", returned, err)
	}
	// The scalar acknowledgement may have advanced the return to Forwarding.
	current, err := source.store.Get(ctx, notice.Entity)
	if err != nil || current.Revision < returned.Revision || current.Authority != returned.Authority ||
		current.Migration == nil || current.Migration.ID != returned.Migration.ID {
		t.Fatalf("missing current authority for the return migration: %+v err=%v", current, err)
	}
	ref := timerFinalizeRef(notice)
	proven, err := source.store.ConfirmFinalizedDueTimerTransfer(ctx, target.identity(), source.identity(), ref)
	if err != nil || proven.Revision != current.Revision || proven.Authority != current.Authority || proven.Fencing != current.Fencing ||
		proven.Migration == nil || proven.Migration.ID != current.Migration.ID {
		t.Fatalf("historical timer proof did not return the latest authority: %+v err=%v", proven, err)
	}
	applied, err := target.store.FinalizeDueTimerTransfer(ctx, target.identity(), source.identity(), ref)
	if err != nil || applied {
		t.Fatalf("historical finalization replay attempted a second write: applied=%v err=%v", applied, err)
	}
	stillCurrent, err := source.store.Get(ctx, notice.Entity)
	if err != nil || stillCurrent.Revision != current.Revision || !source.owns(stillCurrent) {
		t.Fatalf("historical replay changed the returned authority: %+v err=%v", stillCurrent, err)
	}
}

func TestDueTimerTargetFinalizeStopsOldTickAfterReturn(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		verifyTimerFinalizationStopsOldTickAfterReturn(t, authoritykv.NewMemory())
	})
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyTimerFinalizationStopsOldTickAfterReturn(t, backend)
		})
	}
}

func verifyTimerFinalizationStopsOldTickAfterReturn(t *testing.T, backend timerFinalizeBackend) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohortWithDeadline(t, ctx, backend, 1, false, 1, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	for _, node := range fixture.nodes {
		node.config.SimulationMode = simulation.EventDriven
		node.config.DurableEventTimerTransfer = true
		node.config.DurableEventTimerTargetFinalize = true
	}
	row := fixture.before[0]
	id := row.Authority.Entity
	due := time.Now().Add(-time.Minute)
	timers := []authority.Timer{{ID: "arrival", At: due.Add(-time.Second), Command: entity.Command{
		Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 1, Y: row.State.Position.Y},
	}}}
	for _, key := range []string{"first", "second"} {
		timers = append(timers, authority.Timer{ID: key, At: due, Command: entity.Command{
			Target: id, Kind: entity.SetComponent, Key: key, Component: entity.Component{Public: true, Data: []byte("settled")},
		}})
	}
	if _, err := source.store.Commit(ctx, source.identity(), row, authority.Update{State: row.State, Timers: timers}); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(timers))
	for _, timer := range timers {
		key, err := timer.FiringKey()
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key.ID)
	}
	var returnErr error
	var crossed, returned authority.Record
	client := *source.http
	base := client.Transport
	client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
		reply, err := base.RoundTrip(request)
		if err != nil || request.URL.Path != finalizeTimerPath || reply.StatusCode != http.StatusOK {
			return reply, err
		}
		_ = reply.Body.Close()
		crossed, returnErr = target.store.Get(ctx, id)
		if returnErr != nil {
			return nil, returnErr
		}
		_, returnErr = target.applyDurable(ctx, crossed, entity.Command{
			Target: id, Kind: entity.Move, Vector: row.State.Position,
		}, crossed.Timers, nil)
		if returnErr != nil {
			return nil, returnErr
		}
		returned, returnErr = source.store.Get(ctx, id)
		return nil, errors.Join(io.ErrUnexpectedEOF, returnErr)
	})
	source.http = &client

	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	if returnErr != nil || !target.owns(crossed) || !source.owns(returned) || returned.Authority.Epoch != crossed.Authority.Epoch+1 ||
		crossed.Migration == nil || returned.Migration == nil || crossed.Migration.ID == returned.Migration.ID ||
		target.load.timerTargetFinalize.targetApplied.Load() != 1 || source.load.timerTargetFinalize.confirmed.Load() != 1 {
		t.Fatalf("lost-ACK round trip did not reach the returned epoch: crossed=%+v return=%+v err=%v", crossed, returned, returnErr)
	}
	inspection, err := source.store.InspectOperations(ctx, id, keys)
	if err != nil || len(inspection.Receipts) != len(keys) || !inspection.Receipts[0].Found ||
		inspection.Receipts[0].Revision != crossed.Revision || inspection.Receipts[0].Epoch != crossed.Authority.Epoch {
		t.Fatalf("first settlement was not retained: %+v err=%v", inspection, err)
	}
	if inspection.RecordRevision != returned.Revision || inspection.Receipts[1].Found || inspection.Receipts[2].Found {
		t.Fatalf("old tick settled timers after a newer epoch returned: post-return revision=%d, current=%+v", returned.Revision, inspection)
	}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	after, err := source.store.InspectOperations(ctx, id, keys)
	if err != nil || len(after.Receipts) != len(keys) || after.Receipts[0] != inspection.Receipts[0] ||
		!after.Receipts[1].Found || after.Receipts[1].Epoch != returned.Authority.Epoch ||
		!after.Receipts[2].Found || after.Receipts[2].Epoch != returned.Authority.Epoch ||
		after.Receipts[1].Revision >= after.Receipts[2].Revision || after.Version != returned.State.Version+2 {
		t.Fatalf("new tick did not settle both same-epoch timers once: %+v err=%v", after, err)
	}
}

func TestDueTimerTargetFinalizeCASFences(t *testing.T) {
	for _, scenario := range []string{"target_replaced", "topology_frozen"} {
		t.Run(scenario, func(t *testing.T) {
			verifyTimerTargetFinalizeCASFence(t, authoritykv.NewMemory(), scenario)
		})
		if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
			t.Run("native_"+scenario, func(t *testing.T) {
				backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
				if err != nil {
					t.Fatal(err)
				}
				verifyTimerTargetFinalizeCASFence(t, backend, scenario)
			})
		}
	}
}

func verifyTimerTargetFinalizeCASFence(t *testing.T, backend timerFinalizeBackend, scenario string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	kv := &timerFinalizeTestKV{windows: backend, dueTimerTransferKV: &dueTimerTransferKV{prepareTestBackend: backend}}
	fixture := newControlledHandoffCohortWithDeadline(t, ctx, kv, 1, false, 1, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	target.config.DurableEventTimerTargetFinalize = true
	row := fixture.before[0]
	id := row.Authority.Entity
	now := time.Now()
	timer := authority.Timer{ID: "one-arrival", At: now.Add(-time.Minute), Command: entity.Command{
		Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 1, Y: row.State.Position.Y},
	}}
	row, err := source.store.Commit(ctx, source.identity(), row, authority.Update{State: row.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	destination, err := entity.Restore(row.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := destination.Apply(timer.Command); err != nil {
		t.Fatal(err)
	}
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	live, err := source.store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := source.store.BeginDueTimerTargetFinalize(ctx, source.identity(), row, authority.Migration{
		ID: "timer-finalize-fence", Target: target.identity(), TargetCell: target.member.Cell,
		Destination: destination.Snapshot(), GeometryVersion: live.Topology.EffectiveGeometryVersion(),
		Timers: []authority.Timer{}, Key: &key, Effect: &timer.Command,
	}, now, live.Revision)
	if err != nil {
		t.Fatal(err)
	}
	notice := mesh.FinalizeTimerTransferNotice{
		MigrationNotice: mesh.MigrationNotice{Entity: id, MigrationID: prepared.Migration.ID},
		Source:          source.identity(), PrepareRevision: prepared.Revision, OperationID: key.ID, Digest: key.Digest,
	}
	// Pause after the target's exact reads and persist a competing fence
	// change before submitting the pending transaction to the real backend.
	var intervened atomic.Bool
	retryError := authority.ErrNoMember
	if scenario == "topology_frozen" {
		retryError = authority.ErrFrozen
	}
	kv.mu.Lock()
	kv.beforeCommit = func(ctx context.Context) error {
		intervened.Store(true)
		if scenario == "target_replaced" {
			replacement := target.member
			replacement.Incarnation = "east-replacement"
			return target.store.AttachWithEventDeadlineWorkIndex(ctx, replacement, 0)
		}
		// Inject the same topology-record shape used to freeze a Cell.
		// A live geometry plan would drain pending migrations before this step.
		topologyKey := fixture.prefix + "topology"
		value, found, err := backend.Get(ctx, topologyKey)
		if err != nil || !found || value.Revision != live.Revision {
			return fmt.Errorf("unexpected topology before fence injection: found=%v value=%+v err=%v", found, value, err)
		}
		var data map[string]json.RawMessage
		if err := json.Unmarshal(value.Data, &data); err != nil {
			return err
		}
		data["admission"] = json.RawMessage(`{"change_id":"timer-fence-injection","frozen_cells":["east"]}`)
		body, err := json.Marshal(data)
		if err != nil {
			return err
		}
		ok, err := backend.Transact(ctx, []authoritykv.Check{{Key: topologyKey, Revision: value.Revision}},
			[]authoritykv.Write{{Key: topologyKey, Data: body}})
		if err == nil && !ok {
			return errors.New("fence injection did not commit")
		}
		return err
	}
	kv.mu.Unlock()
	var rejected *mesh.HTTPError
	err = mesh.Call(ctx, source.http, target.member.Endpoint, finalizeTimerPath, source.config.Secret, notice, nil)
	if !errors.As(err, &rejected) || rejected.Status != http.StatusConflict || !intervened.Load() {
		t.Fatalf("target transaction was not rejected after the competing fence: intervened=%v err=%v", intervened.Load(), err)
	}
	if applied, err := target.store.FinalizeDueTimerTransfer(ctx, target.identity(), source.identity(), timerFinalizeRef(notice)); applied || !errors.Is(err, retryError) {
		t.Fatalf("target retried through the current fence: applied=%v err=%v", applied, err)
	}
	current, err := source.store.Get(ctx, id)
	if err != nil || current.Revision != prepared.Revision || current.Authority != row.Authority || current.Fencing != row.Fencing ||
		current.Migration == nil || current.Migration.Stage != authority.Transferring ||
		len(current.Timers) != 1 || current.Timers[0].ID != timer.ID {
		t.Fatalf("fenced transaction changed the frozen source: %+v err=%v", current, err)
	}
	inspection, err := source.store.InspectOperations(ctx, id, []string{key.ID})
	if err != nil || len(inspection.Receipts) != 1 || inspection.Receipts[0].Found || target.load.timerTargetFinalize.targetApplied.Load() != 0 {
		t.Fatalf("fenced transaction created a timer settlement: %+v err=%v", inspection, err)
	}
}

func TestDueTimerTargetFinalizeRejectsLegacyPreparation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohortWithDeadline(t, ctx, authoritykv.NewMemory(), 1, false, 1, true)
	source, target := fixture.nodes[0], fixture.nodes[1]
	for _, node := range fixture.nodes {
		node.config.SimulationMode = simulation.EventDriven
		node.config.DurableEventTimerTransfer = true
		node.config.DurableEventTimerTargetFinalize = true
	}
	origin := fixture.before[0]
	id := origin.Authority.Entity
	now := time.Now()
	timer := authority.Timer{Group: "march", ID: "arrival", At: now.Add(-time.Minute),
		Command: entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 1, Y: 1}}}
	origin, err := source.store.Commit(ctx, source.identity(), origin, authority.Update{State: origin.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	simulationState, err := entity.Restore(origin.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := simulationState.Apply(timer.Command); err != nil {
		t.Fatal(err)
	}
	key, err := timer.FiringKey()
	if err != nil {
		t.Fatal(err)
	}
	topology := source.topology.Load()
	legacy, err := source.store.BeginDueTimerTransfer(ctx, source.identity(), origin, authority.Migration{
		ID: "legacy-arrival", Target: target.identity(), TargetCell: target.member.Cell,
		Destination: simulationState.Snapshot(), GeometryVersion: topology.value.EffectiveGeometryVersion(),
		Timers: []authority.Timer{}, Key: &key, Effect: &timer.Command,
	}, now, topology.revision)
	if err != nil {
		t.Fatal(err)
	}
	notice := mesh.FinalizeTimerTransferNotice{
		MigrationNotice: mesh.MigrationNotice{Entity: id, MigrationID: legacy.Migration.ID},
		Source:          source.identity(), PrepareRevision: legacy.Revision, OperationID: key.ID, Digest: key.Digest,
	}
	if err := target.acceptFinalizeTimerTransfer(ctx, notice); !errors.Is(err, authority.ErrConflict) {
		t.Fatalf("nondelegated migration bypassed its scalar stages: %v", err)
	}
	pending, err := source.store.Get(ctx, id)
	if err != nil || pending.Revision != legacy.Revision || pending.Migration.Stage != authority.Transferring {
		t.Fatalf("nondelegated request changed its pending migration: %+v err=%v", pending, err)
	}
	if err := source.runTick(ctx, tickEvents); err != nil {
		t.Fatal(err)
	}
	final, err := source.store.Get(ctx, id)
	if err != nil || !target.owns(final) || final.Migration == nil || final.Migration.ID != legacy.Migration.ID {
		t.Fatalf("legacy preparation could not finish with the original ID: %+v err=%v", final, err)
	}
}
