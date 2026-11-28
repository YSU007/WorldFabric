package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestSLGTimerHandoffSurvivesSourceKillBeforeCommitReply(t *testing.T) {
	testSLGTimerHandoffSurvivesSourceKillBeforeCommitReply(t, false)
}

func TestNativeSLGDeadlineIndexSurvivesSourceKillWithUnknownCommit(t *testing.T) {
	testSLGTimerHandoffSurvivesSourceKillBeforeCommitReply(t, true)
}

func testSLGTimerHandoffSurvivesSourceKillBeforeCommitReply(t *testing.T, useDeadlineIndex bool) {
	t.Helper()
	var gate *timerHandoffGate
	var meshConfig mesh.Config
	c := startAuthorityClusterWithWestStore(t, func(endpoint string) string {
		gate = startTimerHandoffGate(t, endpoint, meshConfig)
		return gate.sourceStore
	}, func(config *mesh.Config) {
		config.SimulationMode = simulation.EventDriven
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		if useDeadlineIndex {
			config.EventWorkMarkerDelta = true
			config.EventWorkMarkerWatch = true
			config.EventTimerWorkCache = true
			config.EventSettledWorkCache = true
			config.EventDeadlineWorkIndex = true
			config.DurableEventTimerTransfer = true
		} else {
			config.FusedWorkTickRead = true
		}
		meshConfig = *config
	})
	c.eastProcess.stop()
	c.eastProcess = c.startWorkerAtStore("east-timer-commit-gate", "east", gate.targetStore)
	_, store := failoverStore(t, c.config, []string{c.store})
	runtime, err := profilemesh.New(c.config, []string{c.west, c.east}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	cfg := slg.DefaultConfig()
	cfg.Bounds, cfg.ChunkSize = c.config.Bounds, c.config.ChunkSize
	game, err := slg.New(runtime, cfg)
	if err != nil {
		t.Fatal(err)
	}
	const alliance = "north"
	start, destination := foundation.Vec2{X: -4}, foundation.Vec2{X: 4}
	troop, err := game.AddTroop(c.ctx, alliance, "Scouts", start, 25)
	if err != nil {
		t.Fatal(err)
	}
	if err := game.March(c.ctx, alliance, slg.MarchRequest{
		ID: "cross-on-arrival", Troop: troop, Speed: 4, Waypoints: []foundation.Vec2{destination},
	}); err != nil {
		t.Fatal(err)
	}
	planned := slgRecord(t, c.ctx, store, troop)
	if planned.Authority.Node != "west" || planned.State.Position != start || len(planned.Timers) != 1 {
		t.Fatalf("expected a western troop with one persisted arrival timer: %+v", planned)
	}
	timer := planned.Timers[0]
	operation := "fire-plan:" + timer.Group + ":" + timer.ID
	if timer.Group == "" || timer.Command.Vector != destination || !timer.At.After(time.Now()) {
		t.Fatalf("unexpected pending crossing: %+v", timer)
	}
	gate.match.Store(&timerHandoffMatch{entity: troop, operation: operation})

	deadline, cancel := context.WithTimeout(c.ctx, 12*time.Second)
	defer cancel()
	var proof timerHandoffProof
	select {
	case proof = <-gate.committed:
		if err := c.westProcess.command.Process.Kill(); err != nil {
			t.Fatalf("kill source while Commit reply is withheld: %v", err)
		}
		<-c.westProcess.done
	case <-deadline.Done():
		t.Fatal("western timer never committed its crossing transaction")
	}
	select {
	case <-gate.abandoned:
	case <-deadline.Done():
		t.Fatal("source did not close the unanswered Commit request")
	}
	arrived := proof.record
	if proof.at.Before(timer.At) || arrived.Authority.Entity != troop || arrived.Authority.Node != "east" || arrived.Authority.Cell != "east" ||
		arrived.Authority.Epoch != planned.Authority.Epoch+1 || arrived.Fencing == "" || arrived.Fencing == planned.Fencing ||
		arrived.State.Position != destination || len(arrived.Timers) != 0 ||
		arrived.State.Version != planned.State.Version+1 || arrived.State.ViewVersion != planned.State.ViewVersion+1 {
		t.Fatalf("wrong committed arrival state: %+v", arrived)
	}
	visible, err := store.GetActive(c.ctx, troop)
	if err != nil || visible.Authority != arrived.Authority || visible.Fencing != arrived.Fencing ||
		len(visible.Timers) != 0 || !reflect.DeepEqual(visible.State, arrived.State) {
		t.Fatalf("linearizable arrival after source kill: %+v, %v", visible, err)
	}
	receipt := assertTimerHandoffReceipt(t, c.ctx, store, proof, timer)
	status, err := store.InspectMigration(c.ctx, troop, arrived.Migration.ID)
	if err != nil || status.Evidence != authority.MigrationEvidenceTerminal || status.Metadata == nil ||
		status.Metadata.Stage != authority.Committed || status.Revision != proof.revision {
		t.Fatalf("terminal handoff evidence = %+v, %v", status, err)
	}
	t.Logf("native etcd committed timer %s and migration %s at revision %d; source was killed while its Commit reply was withheld",
		receipt.ID, arrived.Migration.ID, proof.revision)

	c.westProcess = c.startWorker("west-timer-after-unanswered-commit", "west")
	west, err := store.Member(c.ctx, "west")
	if err != nil || west.Incarnation == planned.Authority.Incarnation {
		t.Fatalf("restart did not establish a fresh source incarnation: %+v, %v", west, err)
	}
	if _, err := store.Recover(c.ctx, mesh.Identity{Node: west.Node, Incarnation: west.Incarnation}, troop); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("new western process reopened migrated authority: %v", err)
	}
	assertTimerHandoffWriterFenced(t, c.ctx, store, planned)
	slgState := awaitTimerHandoffView(t, c, game, alliance, troop, timer, arrived)
	if slgState.Units != 25 || slgState.Version != 1 {
		t.Fatalf("unexpected arrived troop: %+v", slgState)
	}
	c.awaitView(c.west, foundation.Bounds{Min: destination, Max: destination}, troop, destination.X, "", "")

	c.eastProcess.stop()
	c.eastProcess = c.startWorker("east-timer-after-arrival", "east")
	waitFor(t, c.ctx, "target restarts without replaying the settled timer", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, troop)
		if err != nil {
			return err
		}
		if row.Authority.Incarnation == arrived.Authority.Incarnation {
			return fmt.Errorf("still awaiting a fresh target incarnation")
		}
		if row.Authority.Entity != troop || row.Authority.Node != "east" || row.Authority.Cell != "east" ||
			row.Authority.Epoch != arrived.Authority.Epoch+1 || row.Fencing == arrived.Fencing ||
			len(row.Timers) != 0 || !reflect.DeepEqual(row.State, arrived.State) {
			t.Fatalf("target recovery changed the settled arrival: %+v", row)
		}
		return nil
	})
	assertTimerHandoffWriterFenced(t, c.ctx, store, visible)
	if replayed := assertTimerHandoffReceipt(t, c.ctx, store, proof, timer); !reflect.DeepEqual(replayed, receipt) {
		t.Fatalf("original receipt changed across both restarts: %+v vs %+v", replayed, receipt)
	}
	_ = awaitTimerHandoffView(t, c, game, alliance, troop, timer, arrived)
	t.Logf("recovered source and target; stored effect, journal revision, and empty timer queue remained unchanged")
}

func awaitTimerHandoffView(t *testing.T, c *authorityCluster, game *slg.Game, alliance string, troop foundation.EntityID,
	timer authority.Timer, committed authority.Record,
) slg.TroopState {
	t.Helper()
	var latest slg.TroopState
	waitFor(t, c.ctx, "SLG exposes the committed arrival", func(ctx context.Context) error {
		state, err := game.Troop(ctx, alliance, troop)
		if err != nil {
			return err
		}
		if state.Status != slg.Arrived || state.StoredPosition != committed.State.Position ||
			state.Position != state.StoredPosition || state.ViewVersion != committed.State.ViewVersion || !state.ArrivalAt.Equal(timer.At) {
			return fmt.Errorf("arrived public state has not converged: %+v", state)
		}
		latest = state
		return nil
	})
	return latest
}

func assertTimerHandoffReceipt(t *testing.T, ctx context.Context, store *authority.Store, proof timerHandoffProof, timer authority.Timer) authority.JournalEntry {
	t.Helper()
	committed := proof.record
	var found authority.JournalEntry
	_, err := store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity != committed.Authority.Entity || (entry.ID != committed.Migration.Key.ID && !reflect.DeepEqual(entry.Effect, &timer.Command)) {
			return nil
		}
		if found.ID != "" || entry.ID != committed.Migration.Key.ID || entry.Digest != committed.Migration.Key.Digest ||
			entry.Outcome != authority.Applied || entry.Owner != committed.Authority.Node || entry.Epoch != committed.Authority.Epoch ||
			entry.Version != committed.State.Version || entry.ViewVersion != committed.State.ViewVersion || entry.Revision != proof.revision ||
			!reflect.DeepEqual(entry.Effect, &timer.Command) {
			return fmt.Errorf("duplicate or invalid arrival receipt: %+v", entry)
		}
		found = entry
		return nil
	})
	if err != nil || found.ID == "" {
		t.Fatalf("arrival receipt was not retained at the Commit revision: %+v, %v", found, err)
	}
	return found
}

func assertTimerHandoffWriterFenced(t *testing.T, ctx context.Context, store *authority.Store, retired authority.Record) {
	t.Helper()
	state, err := entity.Restore(retired.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(entity.Command{Target: retired.Authority.Entity, Kind: entity.SetComponent, Key: "stale",
		Component: entity.Component{Public: true, Data: []byte("must-not-write")}}); err != nil {
		t.Fatal(err)
	}
	actor := mesh.Identity{Node: retired.Authority.Node, Incarnation: retired.Authority.Incarnation}
	if _, err := store.Commit(ctx, actor, retired, authority.Update{State: state.Snapshot()}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("retired %s authority was not fenced: %v", actor.Node, err)
	}
}

type timerHandoffMatch struct {
	entity    foundation.EntityID
	operation string
	width     int // zero uses the scalar case
}

type timerHandoffProof struct {
	record   authority.Record
	revision int64
	at       time.Time
}

type timerHandoffGate struct {
	sourceStore string
	targetStore string
	match       atomic.Pointer[timerHandoffMatch]
	committed   chan timerHandoffProof
	abandoned   chan struct{}
}

func startTimerHandoffGate(t *testing.T, upstream string, config mesh.Config) *timerHandoffGate {
	t.Helper()
	target, err := url.Parse(upstream)
	if err != nil {
		t.Fatal(err)
	}
	reverse := httputil.NewSingleHostReverseProxy(target)
	namespace := authority.Namespace(config.World, config.Space)
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/records/"
	gate := &timerHandoffGate{committed: make(chan timerHandoffProof, 1), abandoned: make(chan struct{})}
	var confirmed atomic.Bool
	cleanup := make(chan struct{})
	start := func(source bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if source && confirmed.Load() {
				// A timeout on the held request cannot let the source confirm
				// the Commit with a successful read before the process kill.
				http.Error(w, "source link cut after Commit", http.StatusBadGateway)
				return
			}
			match := gate.match.Load()
			if r.URL.Path != "/v3/kv/txn" || match == nil || confirmed.Load() {
				reverse.ServeHTTP(w, r)
				return
			}
			records, _, err := motionTxnRows(r, prefix)
			if err != nil {
				http.Error(w, "invalid etcd transaction in timer fixture", http.StatusBadRequest)
				return
			}
			width := max(1, match.width)
			var matched *authority.Record
			if len(records) == width {
				for i := range records {
					record := &records[i]
					if record.Authority.Entity == match.entity && record.Migration != nil &&
						record.Migration.Stage == authority.Committed && record.Migration.Key != nil &&
						record.Migration.Key.ID == match.operation {
						matched = record
						break
					}
				}
			}
			if matched == nil {
				reverse.ServeHTTP(w, r)
				return
			}
			if !source {
				// Select the source Commit as the deterministic fault point.
				// Ready, reconciliation, and all unrelated traffic still run.
				http.Error(w, "waiting for source Commit", http.StatusServiceUnavailable)
				return
			}
			response := httptest.NewRecorder()
			reverse.ServeHTTP(response, r)
			var result struct {
				Succeeded bool
				Header    struct {
					Revision int64 `json:"revision,string"`
				}
			}
			if response.Code == http.StatusOK && json.Unmarshal(response.Body.Bytes(), &result) == nil && result.Succeeded &&
				result.Header.Revision > 0 && confirmed.CompareAndSwap(false, true) {
				gate.committed <- timerHandoffProof{record: *matched, revision: result.Header.Revision, at: time.Now()}
				select {
				case <-r.Context().Done():
					close(gate.abandoned)
				case <-cleanup:
				}
				return
			}
			maps.Copy(w.Header(), response.Header())
			w.WriteHeader(response.Code)
			_, _ = w.Write(response.Body.Bytes())
		}))
	}
	source, peer := start(true), start(false)
	gate.sourceStore, gate.targetStore = source.URL, peer.URL
	t.Cleanup(func() {
		close(cleanup)
		source.Close()
		peer.Close()
	})
	return gate
}
