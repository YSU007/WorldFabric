package meshnode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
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
	windows    authoritykv.WindowStore
	loseCommit bool
}

func (kv *timerFinalizeTestKV) ReadWindows(ctx context.Context, windows [2]authoritykv.ReadWindow,
	exact []string,
) (authoritykv.WindowSnapshot, error) {
	return kv.windows.ReadWindows(ctx, windows, exact)
}

func (kv *timerFinalizeTestKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, revision, err := kv.dueTimerTransferKV.TransactRevision(ctx, checks, writes)
	if err != nil || !ok || !kv.loseCommit {
		return ok, revision, err
	}
	for _, write := range writes {
		if !strings.Contains(write.Key, "/records/") || write.Delete {
			continue
		}
		var row authority.Record
		if err := json.Unmarshal(write.Data, &row); err != nil {
			return false, 0, err
		}
		if row.Migration != nil && row.Migration.TimerTargetFinalize && row.Migration.Stage == authority.Committed {
			return false, 0, authoritykv.ErrResultUnknown
		}
	}
	return ok, revision, err
}

func TestDueTimerTargetFinalize(t *testing.T) {
	for _, scenario := range []string{"lost_peer_ack", "lost_storage_ack", "false_peer_ack", "missing_route"} {
		t.Run(scenario, func(t *testing.T) {
			verifyDueTimerTargetFinalize(t, authoritykv.NewMemory(), scenario)
		})
	}
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		for _, scenario := range []string{"lost_peer_ack", "lost_storage_ack"} {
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
	kv := &timerFinalizeTestKV{
		windows: backend, dueTimerTransferKV: &dueTimerTransferKV{prepareTestBackend: backend},
		loseCommit: scenario == "lost_storage_ack",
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
		remaining := authority.Timer{Group: "march", ID: "later", At: time.Now().Add(time.Hour), Command: command}
		record, err := source.store.Commit(ctx, source.identity(), row, authority.Update{
			State: row.State, Timers: []authority.Timer{remaining, due},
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
	if err != nil || len(notices) != width {
		t.Fatalf("finalize outcome err=%v notices=%d", err, len(notices))
	}
	usedScalar := scenario == "false_peer_ack" || scenario == "missing_route"
	if (scalarReady == width) != usedScalar || (activation == width) != usedScalar {
		t.Fatalf("unexpected scalar Ready or activation traffic: %d/%d", scalarReady, activation)
	}

	if scenario == "lost_storage_ack" {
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
			len(row.Timers) != 1 || row.Timers[0].ID != "later" || string(row.State.Components["march"].Data) != "arrived" {
			t.Fatalf("invalid finalized timer: %+v err=%v", row, err)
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
		if err != nil || candidates.RecoveryRows != 0 || candidates.DeadlineRows != i*width {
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
	if usedScalar || scenario == "lost_storage_ack" {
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
