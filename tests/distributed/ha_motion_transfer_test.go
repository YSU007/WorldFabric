package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestAtomicMotionTransferUnknownCommitSurvivesEtcdQuorumLoss(t *testing.T) {
	testMotionQuorumLoss(t, false)
}

func TestAtomicTargetFinalizedMotionSurvivesEtcdQuorumLoss(t *testing.T) {
	testMotionQuorumLoss(t, true)
}

func testMotionQuorumLoss(t *testing.T, targetCommit bool) {
	t.Helper()
	const velocity, targetX = 10., 29.
	ha := startHACluster(t, func(config *mesh.Config) {
		config.TickInterval = 3 * time.Second
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.DurableHandoffBatch = true
		config.DurableTargetCommit = targetCommit
	})
	c := ha.authorityCluster
	leader := ha.leader()
	survivor := (leader + 1) % len(ha.members)
	gate := startQuorumMotionCommitGate(t, ha.members[survivor].clientURL, c.config)
	c.eastProcess.stop()
	c.westProcess.stop()
	c.eastProcess = startAtomicMotionWorker(c, "quorum-motion-east", "east", c.east, c.east, gate.endpoint)
	store := ha.authorityStore()
	c.westProcess = startAtomicMotionWorker(c, "quorum-motion-west", "west", c.west, c.west, gate.endpoint)
	before := spawnAtomicMotionCohort(c, store, velocity)

	faultCtx, cancelFault := context.WithTimeout(c.ctx, 20*time.Second)
	defer cancelFault()
	var acknowledged motionCommitProof
	select {
	case acknowledged = <-gate.committed:
		for i, member := range ha.members {
			if i != survivor {
				member.process.stop()
			}
		}
		gate.drop()
	case <-faultCtx.Done():
		t.Fatalf("batch motion never reached successful Commit: %v", faultCtx.Err())
	}
	select {
	case dropped := <-gate.unknown:
		if !dropped {
			t.Fatal("source's Commit request ended before the majority-loss ACK drop")
		}
	case <-faultCtx.Done():
		t.Fatal("successful Commit confirmation was not discarded")
	}
	expectedValues := len(acknowledged.records)
	if targetCommit {
		expectedValues = 0
		if len(acknowledged.modRevisions) != 3+2*len(acknowledged.records) {
			t.Fatalf("target Commit did not compare both members, topology, and each record and stamp: %v", acknowledged.modRevisions)
		}
	}
	if acknowledged.revision == 0 || len(acknowledged.records) != atomicMotionCohortSize ||
		acknowledged.valueCompares != expectedValues {
		t.Fatalf("invalid upstream Commit proof: revision=%d, records=%d, value compares=%d",
			acknowledged.revision, len(acknowledged.records), acknowledged.valueCompares)
	}
	var witnessRevision int64
	namespace := authority.Namespace(c.config.World, c.config.Space)
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/"
	committed := make(map[foundation.EntityID]authority.Record, len(acknowledged.records))
	for _, row := range acknowledged.records {
		original, known := before[row.Authority.Entity]
		move := row.Migration
		witness, observed := gate.ready.Load(move.ID)
		if targetCommit {
			if observed {
				t.Fatalf("target finalization persisted a separate Ready for %s", move.ID)
			}
			witness, observed = gate.prepared.Load(move.ID)
			revision, _ := witness.(int64)
			entityKey := strconv.FormatUint(uint64(row.Authority.Entity), 16)
			stampKey := entityKey + "/" + base64.RawURLEncoding.EncodeToString([]byte(move.ID))
			if revision <= 0 || move.TickFinalizeMembers != len(acknowledged.records) ||
				acknowledged.modRevisions[prefix+"records/"+entityKey] != revision ||
				acknowledged.modRevisions[prefix+"migrations/"+stampKey] != revision {
				t.Fatalf("target Commit missed the confirmed Prepare revision for %d", row.Authority.Entity)
			}
		}
		revision, _ := witness.(int64)
		if !known || !observed || revision == 0 || revision >= acknowledged.revision ||
			move.Stage != authority.Committed || move.SourceEpoch != original.Authority.Epoch ||
			move.Source.Node != original.Authority.Node || move.Source.Incarnation != original.Authority.Incarnation ||
			move.Target.Node != row.Authority.Node || move.Target.Incarnation != row.Authority.Incarnation ||
			move.TargetCell != row.Authority.Cell || move.TargetEpoch != row.Authority.Epoch ||
			row.Authority.Node != "east" || row.Authority.Epoch != original.Authority.Epoch+1 ||
			row.Fencing == "" || row.Fencing != move.TargetFencing || row.Fencing == original.Fencing ||
			row.State.Position != (foundation.Vec2{X: targetX, Y: original.State.Position.Y}) ||
			row.State.Version != original.State.Version+1 || row.State.ViewVersion != original.State.ViewVersion+1 ||
			!reflect.DeepEqual(row.State, move.Destination) || !reflect.DeepEqual(row.Timers, original.Timers) {
			t.Fatalf("invalid Commit following the prior durable stage for entity %d: %+v", row.Authority.Entity, row)
		}
		if witnessRevision == 0 {
			witnessRevision = revision
		}
		if witnessRevision != revision {
			t.Fatalf("Commit includes entities without the same prior stage revision: %d", row.Authority.Entity)
		}
		committed[row.Authority.Entity] = row
	}
	if len(committed) != len(before) {
		t.Fatal("Commit contained duplicate entity IDs")
	}
	select {
	case <-ha.members[survivor].process.done:
		t.Fatal("the remaining etcd voter was not running")
	default:
	}
	verifyMotionQuorumLoss(t, c, ha.members[survivor].clientURL)
	ha.awaitStatus(c.west, "/readyz", http.StatusServiceUnavailable)
	ha.awaitStatus(c.east, "/readyz", http.StatusServiceUnavailable)
	chosen := acknowledged.records[0]
	retry := haCommand(chosen.Authority.Entity, "quorum-motion-retry", "settled", "once")
	if _, err := c.command(c.ctx, c.west, retry); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("world acknowledged the command without a majority: %v", err)
	}

	restoring := time.Now()
	for i := range ha.members {
		if i != survivor {
			ha.startMember(i, "motion-quorum-restored")
		}
	}
	ha.awaitQuorum()
	verifyAfterMotionQuorumRestore(t, ha, store, before, committed, acknowledged.revision, retry)
	priorStage := "Ready"
	if targetCommit {
		priorStage = "Prepare"
	}
	t.Logf("%s revision %d, unknown Commit revision %d, original ingress usable %s after restarting voters",
		priorStage, witnessRevision, acknowledged.revision, time.Since(restoring))
}

func verifyAfterMotionQuorumRestore(t *testing.T, ha *haCluster, store *authority.Store,
	before, committed map[foundation.EntityID]authority.Record, revision int64, retry mesh.CommandRequest,
) {
	t.Helper()
	c := ha.authorityCluster
	region := c.config.Bounds
	region.Min.X = 0.25
	waitFor(t, c.ctx, "recovered cohort retains the original Commit and one public displacement", func(ctx context.Context) error {
		var views []entity.View
		if err := c.call(ctx, c.west, "/v1/query", region, &views); err != nil {
			return err
		}
		if len(views) != len(committed) {
			return fmt.Errorf("read %d visible entities, want %d", len(views), len(committed))
		}
		seen := make(map[foundation.EntityID]bool, len(views))
		for _, view := range views {
			snapshot, known := committed[view.ID]
			row, err := store.GetActive(ctx, view.ID)
			if err != nil || !known || seen[view.ID] || row.Authority != snapshot.Authority || row.Fencing != snapshot.Fencing ||
				row.Migration == nil || row.Migration.ID != snapshot.Migration.ID ||
				(row.Migration.Stage != authority.Committed && row.Migration.Stage != authority.Forwarding) ||
				row.State.Position != snapshot.State.Position || row.State.ViewVersion != snapshot.State.ViewVersion ||
				row.State.Version != snapshot.State.Version+1 || row.State.Velocity != (foundation.Vec2{}) ||
				!reflect.DeepEqual(row.Timers, snapshot.Timers) || view.Position != row.State.Position ||
				view.Version != row.State.ViewVersion || len(view.Components["settled"]) != 0 {
				return fmt.Errorf("entity did not recover its single logical commit: view=%+v row=%+v err=%v", view, row, err)
			}
			seen[view.ID] = true
		}
		return nil
	})
	for id, snapshot := range committed {
		outcome, err := store.InspectMigration(c.ctx, id, snapshot.Migration.ID)
		if err != nil || outcome.Evidence != authority.MigrationEvidenceTerminal || outcome.Revision != revision ||
			outcome.Metadata == nil || outcome.Metadata.Stage != authority.Committed ||
			outcome.Metadata.TargetEpoch != snapshot.Authority.Epoch {
			t.Fatalf("unknown Commit %s lacks its immutable outcome: %+v, %v", snapshot.Migration.ID, outcome, err)
		}
	}

	old := before[retry.Command.Target]
	stale := mesh.RoutedCommandV2{Authority: old.Authority, Fencing: old.Fencing, Request: retry}
	if err := mesh.Call(c.ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, stale, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("source accepted its old fence after majority recovered: %v", err)
	}
	current := committed[old.Authority.Entity]
	if owner := c.awaitCommand(c.west, retry); owner != current.Authority {
		t.Fatalf("command after quorum recovery used the wrong authority: %+v", owner)
	}
	if owner := c.awaitCommand(c.east, retry); owner != current.Authority {
		t.Fatalf("command replay used the wrong authority: %+v", owner)
	}
	row, err := store.GetActive(c.ctx, old.Authority.Entity)
	if err != nil || row.State.ViewVersion != current.State.ViewVersion+1 || string(row.State.Components["settled"].Data) != "once" {
		t.Fatalf("replayed command settled more or less than once: %+v, %v", row, err)
	}
	var receipts, scheduled int
	if _, err := store.ReplayJournal(c.ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity != row.Authority.Entity {
			return nil
		}
		switch entry.ID {
		case "command:" + retry.ID:
			receipts++
		case "schedule:" + current.Timers[0].ID:
			scheduled++
		}
		return nil
	}); err != nil || receipts != 1 || scheduled != 1 {
		t.Fatalf("wrong receipt counts after quorum recovery: retry=%d timer=%d err=%v", receipts, scheduled, err)
	}
}

func verifyMotionQuorumLoss(t *testing.T, c *authorityCluster, survivor string) {
	t.Helper()
	backend, err := authoritykv.NewEtcd([]string{survivor}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
	defer cancel()
	if _, _, err := backend.Get(ctx, "test-quorum-read-probe"); err == nil {
		t.Fatal("the surviving voter served a successful linearizable read without a majority")
	}
}

type motionCommitProof struct {
	revision      int64
	records       []authority.Record
	valueCompares int
	modRevisions  map[string]int64
}

type quorumMotionCommitGate struct {
	endpoint  string
	ready     sync.Map
	prepared  sync.Map
	committed chan motionCommitProof
	unknown   chan bool
	drop      func()
}

// startQuorumMotionCommitGate forwards the real Ready and Commit to a real
// etcd voter. Only the Commit confirmation is discarded. It defers any
// independent scalar Commit until the source's batch CAS is witnessed.
func startQuorumMotionCommitGate(t *testing.T, upstream string, config mesh.Config) *quorumMotionCommitGate {
	t.Helper()
	target, err := url.Parse(upstream)
	if err != nil {
		t.Fatal(err)
	}
	reverse := httputil.NewSingleHostReverseProxy(target)
	var blocked, witnessed atomic.Bool
	blocked.Store(true)
	var releaseOnce sync.Once
	release := make(chan struct{})
	gate := &quorumMotionCommitGate{
		committed: make(chan motionCommitProof, 1),
		unknown:   make(chan bool, 1),
	}
	gate.drop = func() {
		blocked.Store(false)
		releaseOnce.Do(func() { close(release) })
	}
	namespace := authority.Namespace(config.World, config.Space)
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/records/"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !blocked.Load() || r.URL.Path != "/v3/kv/txn" {
			reverse.ServeHTTP(w, r)
			return
		}
		records, compares, err := motionTxnRows(r, prefix)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(records) == 0 {
			reverse.ServeHTTP(w, r)
			return
		}
		stage := records[0].Migration.Stage
		if stage == authority.Committing || stage == authority.Forwarding ||
			(stage == authority.Committed && (len(records) != atomicMotionCohortSize || witnessed.Load())) {
			http.Error(w, "scalar commit deferred by cohort test", http.StatusServiceUnavailable)
			return
		}
		witnessPrepare := config.DurableTargetCommit && stage == authority.Transferring
		if !witnessPrepare && stage != authority.TargetReady && stage != authority.Committed {
			reverse.ServeHTTP(w, r)
			return
		}
		upstream := httptest.NewRecorder()
		reverse.ServeHTTP(upstream, r)
		var result struct {
			Succeeded bool
			Header    struct {
				Revision int64 `json:"revision,string"`
			}
		}
		if upstream.Code == http.StatusOK && json.Unmarshal(upstream.Body.Bytes(), &result) == nil && result.Succeeded {
			if witnessPrepare {
				for _, row := range records {
					gate.prepared.Store(row.Migration.ID, result.Header.Revision)
				}
			} else if stage == authority.TargetReady {
				for _, row := range records {
					gate.ready.Store(row.Migration.ID, result.Header.Revision)
				}
			} else if witnessed.CompareAndSwap(false, true) {
				gate.committed <- motionCommitProof{
					revision: result.Header.Revision, records: records, valueCompares: compares.values, modRevisions: compares.mods,
				}
				select {
				case <-release:
					http.Error(w, "dropped successful Commit confirmation", http.StatusBadGateway)
					gate.unknown <- true
				case <-r.Context().Done():
					gate.unknown <- false
				}
				return
			}
		}
		maps.Copy(w.Header(), upstream.Header())
		w.WriteHeader(upstream.Code)
		_, _ = w.Write(upstream.Body.Bytes())
	}))
	gate.endpoint = server.URL
	t.Cleanup(func() {
		gate.drop()
		server.Close()
	})
	return gate
}

type motionTxnComparisons struct {
	values int
	mods   map[string]int64
}

func motionTxnRows(r *http.Request, prefix string) ([]authority.Record, motionTxnComparisons, error) {
	body, err := readMotionRelayBody(r, 2<<20)
	if err != nil {
		return nil, motionTxnComparisons{}, err
	}
	var txn struct {
		Compare []struct {
			Key         []byte
			Target      string
			ModRevision int64 `json:"mod_revision,string"`
		}
		Success []struct {
			Put struct {
				Key, Value []byte
			} `json:"request_put"`
		}
	}
	if err := json.Unmarshal(body, &txn); err != nil {
		return nil, motionTxnComparisons{}, err
	}
	var records []authority.Record
	for _, operation := range txn.Success {
		if !strings.HasPrefix(string(operation.Put.Key), prefix) {
			continue
		}
		var row authority.Record
		if err := json.Unmarshal(operation.Put.Value, &row); err != nil {
			return nil, motionTxnComparisons{}, err
		}
		if row.Migration != nil {
			records = append(records, row)
		}
	}
	compares := motionTxnComparisons{mods: make(map[string]int64)}
	for _, compare := range txn.Compare {
		if compare.Target == "VALUE" && strings.HasPrefix(string(compare.Key), prefix) {
			compares.values++
		}
		if compare.Target == "MOD" {
			compares.mods[string(compare.Key)] = compare.ModRevision
		}
	}
	return records, compares, nil
}
