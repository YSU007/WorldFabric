package distributed_test

import (
	"bytes"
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
	testMotionQuorumLoss(t, sourceMotionCommit, nil)
}

func TestAtomicTargetFinalizedMotionSurvivesEtcdQuorumLoss(t *testing.T) {
	testMotionQuorumLoss(t, targetMotionCommit, nil)
}

func TestAtomicDirectMotionSurvivesEtcdQuorumLoss(t *testing.T) {
	testMotionQuorumLoss(t, directMotionCommit, nil)
}

func TestAtomicDirectMotionCannotCommitWithoutEtcdQuorum(t *testing.T) {
	cut := &motionPreCommitCut{
		reached: make(chan motionCommitProof, 1),
		resume:  make(chan context.Context),
		result:  make(chan motionNativeResponse, 1),
	}
	testMotionQuorumLoss(t, directMotionCommit, cut)
}

type motionCommitMode uint8

const (
	sourceMotionCommit motionCommitMode = iota
	targetMotionCommit
	directMotionCommit
)

func testMotionQuorumLoss(t *testing.T, mode motionCommitMode, cut *motionPreCommitCut) {
	t.Helper()
	const velocity, targetX = 10., 29.
	ha := startHACluster(t, func(config *mesh.Config) {
		config.TickInterval = 3 * time.Second
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.DurableHandoffBatch = true
		config.DurableTargetCommit = mode != sourceMotionCommit
		config.DurableDirectHandoff = mode == directMotionCommit
	})
	c := ha.authorityCluster
	prefix := motionQuorumPrefix(c.config)
	leader := ha.leader()
	survivor := (leader + 1) % len(ha.members)
	gate := startQuorumMotionCommitGate(t, ha.members[survivor].clientURL, c.config, cut)
	c.eastProcess.stop()
	c.westProcess.stop()
	c.eastProcess = startAtomicMotionWorker(c, "quorum-motion-east", "east", c.east, c.east, gate.eastEndpoint)
	store := ha.authorityStore()
	c.westProcess = startAtomicMotionWorker(c, "quorum-motion-west", "west", c.west, c.west, gate.westEndpoint)
	var directChecks map[string]int64
	if mode == directMotionCommit && cut == nil {
		directChecks = motionDirectQuorumChecks(t, ha, store, prefix)
	}
	before := spawnAtomicMotionCohort(c, store, velocity)

	faultCtx, cancelFault := context.WithTimeout(c.ctx, 20*time.Second)
	defer cancelFault()
	if cut != nil {
		verifyDirectMotionQuorumLossBeforeCommit(t, faultCtx, ha, store, survivor, before, cut)
		return
	}
	var acknowledged motionCommitProof
	select {
	case acknowledged = <-gate.committed:
		stopOtherMotionVoters(ha, survivor)
		gate.drop()
	case <-faultCtx.Done():
		t.Fatalf("batch motion never reached successful Commit: %v", faultCtx.Err())
	}
	select {
	case dropped := <-gate.unknown:
		if !dropped {
			t.Fatal("worker's Commit request ended before the majority-loss ACK drop")
		}
	case <-faultCtx.Done():
		t.Fatal("successful Commit confirmation was not discarded")
	}
	expectedValues := len(acknowledged.records)
	if mode != sourceMotionCommit {
		expectedValues = 0
	}
	if mode == targetMotionCommit {
		if len(acknowledged.compares.mods) != 3+2*len(acknowledged.records) {
			t.Fatalf("target Commit did not compare both members, topology, and each record and stamp: %v", acknowledged.compares.mods)
		}
	}
	if acknowledged.revision == 0 || len(acknowledged.records) != atomicMotionCohortSize ||
		acknowledged.compares.values != expectedValues {
		t.Fatalf("invalid upstream Commit proof: revision=%d, records=%d, value compares=%d",
			acknowledged.revision, len(acknowledged.records), acknowledged.compares.values)
	}
	if mode == directMotionCommit {
		if acknowledged.worker != "east" {
			t.Fatalf("direct ownership CAS was submitted by %s, want east", acknowledged.worker)
		}
		for key, revision := range directChecks {
			if acknowledged.compares.mods[key] != revision {
				t.Fatalf("direct Commit did not compare %q at revision %d: %v", key, revision, acknowledged.compares.mods)
			}
		}
		if !bytes.Equal(acknowledged.compares.puts[prefix+"migration-barrier"], []byte{1}) {
			t.Fatal("direct Commit did not advance the topology migration barrier in its ownership CAS")
		}
	}
	var witnessRevision int64
	committed := make(map[foundation.EntityID]authority.Record, len(acknowledged.records))
	for _, row := range acknowledged.records {
		original, known := before[row.Authority.Entity]
		move := row.Migration
		witness, observed := gate.ready.Load(move.ID)
		if mode == directMotionCommit {
			if !known {
				t.Fatalf("direct Commit contains unknown entity %d", row.Authority.Entity)
			}
			if _, prepared := gate.prepared.Load(move.ID); prepared || observed {
				t.Fatalf("direct Commit persisted an earlier migration stage for %s", move.ID)
			}
			verifyDirectMotionComparisons(t, acknowledged, prefix, original, row)
			witness, observed = original.Revision, true
		}
		if mode == targetMotionCommit {
			if observed {
				t.Fatalf("target finalization persisted a separate Ready for %s", move.ID)
			}
			witness, observed = gate.prepared.Load(move.ID)
			revision, _ := witness.(int64)
			entityKey, stampKey := motionCommitKeys(prefix, row)
			if revision <= 0 || move.TickFinalizeMembers != len(acknowledged.records) ||
				acknowledged.compares.mods[entityKey] != revision ||
				acknowledged.compares.mods[stampKey] != revision {
				t.Fatalf("target Commit missed the confirmed Prepare revision for %d", row.Authority.Entity)
			}
		}
		revision, _ := witness.(int64)
		if !known || !observed || revision == 0 || revision >= acknowledged.revision ||
			move.Stage != authority.Committed || move.SourceEpoch != original.Authority.Epoch ||
			move.Source.Node != original.Authority.Node || move.Source.Incarnation != original.Authority.Incarnation ||
			move.SourceCell != original.Authority.Cell ||
			move.Target.Node != row.Authority.Node || move.Target.Incarnation != row.Authority.Incarnation ||
			move.TargetCell != row.Authority.Cell || move.TargetEpoch != row.Authority.Epoch ||
			row.Authority.Node != "east" || row.Authority.Epoch != original.Authority.Epoch+1 ||
			row.Fencing == "" || row.Fencing != move.TargetFencing || row.Fencing == original.Fencing ||
			row.State.Position != (foundation.Vec2{X: targetX, Y: original.State.Position.Y}) ||
			row.State.Version != original.State.Version+1 || row.State.ViewVersion != original.State.ViewVersion+1 ||
			!reflect.DeepEqual(row.State, move.Destination) || !reflect.DeepEqual(row.Timers, original.Timers) {
			t.Fatalf("invalid committed motion for entity %d: %+v", row.Authority.Entity, row)
		}
		if witnessRevision == 0 {
			witnessRevision = revision
		}
		if mode != directMotionCommit && witnessRevision != revision {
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
	restoreOtherMotionVoters(ha, survivor)
	verifyAfterMotionQuorumRestore(t, ha, store, before, committed, acknowledged.revision, retry)
	if mode == directMotionCommit {
		t.Logf("direct Commit revision %d, original ingress usable %s after restarting voters",
			acknowledged.revision, time.Since(restoring))
		return
	}
	priorStage := "Ready"
	if mode == targetMotionCommit {
		priorStage = "Prepare"
	}
	t.Logf("%s revision %d, unknown Commit revision %d, original ingress usable %s after restarting voters",
		priorStage, witnessRevision, acknowledged.revision, time.Since(restoring))
}

func stopOtherMotionVoters(ha *haCluster, survivor int) {
	for i, member := range ha.members {
		if i != survivor {
			member.process.stop()
		}
	}
}

func restoreOtherMotionVoters(ha *haCluster, survivor int) {
	for i := range ha.members {
		if i != survivor {
			ha.startMember(i, "motion-quorum-restored")
		}
	}
	ha.awaitQuorum()
}

func verifyDirectMotionQuorumLossBeforeCommit(t *testing.T, faultCtx context.Context, ha *haCluster,
	store *authority.Store, survivor int, before map[foundation.EntityID]authority.Record, cut *motionPreCommitCut,
) {
	t.Helper()
	var proposal motionCommitProof
	select {
	case proposal = <-cut.reached:
	case <-faultCtx.Done():
		t.Fatalf("did not capture the direct ownership CAS: %v", faultCtx.Err())
	}
	if proposal.worker != "east" || len(proposal.records) != len(before) {
		t.Fatalf("unexpected direct proposal from %q with %d records", proposal.worker, len(proposal.records))
	}
	prefix := motionQuorumPrefix(ha.config)
	for _, row := range proposal.records {
		verifyDirectMotionComparisons(t, proposal, prefix, before[row.Authority.Entity], row)
	}
	stopOtherMotionVoters(ha, survivor)
	verifyMotionQuorumLoss(t, ha.authorityCluster, ha.members[survivor].clientURL)
	select {
	case cut.resume <- faultCtx:
	case <-faultCtx.Done():
		t.Fatalf("failed to forward the held proposal to the minority: %v", faultCtx.Err())
	}
	select {
	case rejection := <-cut.result:
		// These codes are the etcd gateway's native gRPC status for
		// DeadlineExceeded and Unavailable. A proxy transport error
		// would not decode as a native response.
		if rejection.Succeeded || rejection.status < 500 || (rejection.Code != 4 && rejection.Code != 14) {
			t.Fatalf("etcd did not reject the ownership CAS without quorum: %+v", rejection)
		}
	case <-faultCtx.Done():
		t.Fatalf("minority returned no native CAS result: %v", faultCtx.Err())
	}

	// Prevent a newly sampled tick from racing the post-mortem reads.
	ha.westProcess.stop()
	restoreOtherMotionVoters(ha, survivor)
	for _, proposed := range proposal.records {
		id := proposed.Authority.Entity
		row, err := store.GetActive(ha.ctx, id)
		if err != nil || !reflect.DeepEqual(row, before[id]) {
			t.Fatalf("rejected CAS changed entity %d: revision=%d err=%v", id, row.Revision, err)
		}
		if _, err := store.InspectMigration(ha.ctx, id, proposed.Migration.ID); !errors.Is(err, authority.ErrNotFound) {
			t.Fatalf("rejected CAS consumed migration %s: %v", proposed.Migration.ID, err)
		}
	}
	backend, err := authoritykv.NewEtcd(strings.Split(ha.endpoints(), ","), ha.client)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := backend.Get(ha.ctx, prefix+"migration-barrier"); err != nil || found {
		t.Fatalf("rejected CAS changed the topology migration barrier: found=%t err=%v", found, err)
	}
}

func motionQuorumPrefix(config mesh.Config) string {
	namespace := authority.Namespace(config.World, config.Space)
	return "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/"
}

func motionDirectQuorumChecks(t *testing.T, ha *haCluster, store *authority.Store, prefix string) map[string]int64 {
	t.Helper()
	topology, err := store.TopologyState(ha.ctx)
	if err != nil {
		t.Fatal(err)
	}
	backend, err := authoritykv.NewEtcd(strings.Split(ha.endpoints(), ","), ha.client)
	if err != nil {
		t.Fatal(err)
	}
	checks := map[string]int64{prefix + "topology": topology.Revision}
	for _, node := range []string{"west", "east"} {
		key := prefix + "members/" + base64.RawURLEncoding.EncodeToString([]byte(node))
		value, found, err := backend.Get(ha.ctx, key)
		if err != nil || !found || value.Revision <= 0 {
			t.Fatalf("read %s's registered member revision: found=%t revision=%d err=%v", node, found, value.Revision, err)
		}
		checks[key] = value.Revision
	}
	return checks
}

func motionCommitKeys(prefix string, row authority.Record) (record, stamp string) {
	id := strconv.FormatUint(uint64(row.Authority.Entity), 16)
	return prefix + "records/" + id, prefix + "migrations/" + id + "/" +
		base64.RawURLEncoding.EncodeToString([]byte(row.Migration.ID))
}

func verifyDirectMotionComparisons(t *testing.T, proof motionCommitProof, prefix string, before, after authority.Record) {
	t.Helper()
	entityKey, stampKey := motionCommitKeys(prefix, after)
	if proof.compares.mods[entityKey] != before.Revision || before.Revision <= 0 || !proof.compares.absent[stampKey] {
		t.Fatalf("direct Commit lacked original record revision or unused migration stamp for %d", after.Authority.Entity)
	}
	move := after.Migration
	outcome := authority.MigrationStatusDetail{
		Stage: authority.Committed, Source: move.Source, Target: move.Target,
		SourceCell: move.SourceCell, TargetCell: move.TargetCell, SourceEpoch: move.SourceEpoch,
		TargetEpoch: move.TargetEpoch, GeometryVersion: move.GeometryVersion, DestinationVersion: move.Destination.Version,
	}
	var written authority.MigrationStatusDetail
	if err := json.Unmarshal(proof.compares.puts[stampKey], &written); err != nil || written != outcome {
		t.Fatalf("direct Commit lacked the terminal outcome in its ownership CAS for %d: %+v, %v", after.Authority.Entity, written, err)
	}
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
	revision int64
	records  []authority.Record
	compares motionTxnEvidence
	worker   foundation.NodeID
}

type quorumMotionCommitGate struct {
	eastEndpoint string
	westEndpoint string
	ready        sync.Map
	prepared     sync.Map
	committed    chan motionCommitProof
	unknown      chan bool
	drop         func()
}

type motionPreCommitCut struct {
	reached chan motionCommitProof
	resume  chan context.Context
	result  chan motionNativeResponse
}

type motionNativeResponse struct {
	status    int
	Code      int
	Succeeded bool
	Header    struct {
		Revision int64 `json:"revision,string"`
	}
}

// startQuorumMotionCommitGate witnesses durable migration stages at a real
// etcd voter and discards a successful cohort Commit confirmation. It defers
// unrelated scalar Commit attempts until the cohort CAS is witnessed.
func startQuorumMotionCommitGate(t *testing.T, upstream string, config mesh.Config, cut *motionPreCommitCut) *quorumMotionCommitGate {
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
	prefix := motionQuorumPrefix(config) + "records/"
	serve := func(worker foundation.NodeID, w http.ResponseWriter, r *http.Request) {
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
		priorCut := cut != nil && stage == authority.Committed
		if priorCut {
			if !witnessed.CompareAndSwap(false, true) {
				http.Error(w, "another ownership CAS was already captured", http.StatusServiceUnavailable)
				return
			}
			cut.reached <- motionCommitProof{records: records, compares: compares, worker: worker}
			select {
			case ctx := <-cut.resume:
				// Send the same body to the voter even if the Worker RPC
				// exceeded its own deadline while waiting at the gate.
				r = r.WithContext(ctx)
			case <-release:
				return
			}
		}
		upstream := httptest.NewRecorder()
		reverse.ServeHTTP(upstream, r)
		result := motionNativeResponse{status: upstream.Code}
		decodeErr := json.Unmarshal(upstream.Body.Bytes(), &result)
		if priorCut {
			cut.result <- result
		}
		if upstream.Code == http.StatusOK && decodeErr == nil && result.Succeeded {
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
					revision: result.Header.Revision, records: records, compares: compares, worker: worker,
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
	}
	east := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serve("east", w, r)
	}))
	west := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serve("west", w, r)
	}))
	gate.eastEndpoint, gate.westEndpoint = east.URL, west.URL
	t.Cleanup(func() {
		gate.drop()
		east.Close()
		west.Close()
	})
	return gate
}

type motionTxnEvidence struct {
	values int
	mods   map[string]int64
	absent map[string]bool
	puts   map[string][]byte
}

func motionTxnRows(r *http.Request, prefix string) ([]authority.Record, motionTxnEvidence, error) {
	body, err := readMotionRelayBody(r, 2<<20)
	if err != nil {
		return nil, motionTxnEvidence{}, err
	}
	var txn struct {
		Compare []struct {
			Key         []byte
			Target      string
			Result      string
			ModRevision int64 `json:"mod_revision,string"`
			Version     string
		}
		Success []struct {
			Put struct {
				Key, Value []byte
			} `json:"request_put"`
		}
	}
	if err := json.Unmarshal(body, &txn); err != nil {
		return nil, motionTxnEvidence{}, err
	}
	var records []authority.Record
	evidence := motionTxnEvidence{
		mods: make(map[string]int64), absent: make(map[string]bool), puts: make(map[string][]byte),
	}
	for _, operation := range txn.Success {
		key := string(operation.Put.Key)
		if key == "" {
			continue
		}
		evidence.puts[key] = operation.Put.Value
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		var row authority.Record
		if err := json.Unmarshal(operation.Put.Value, &row); err != nil {
			return nil, motionTxnEvidence{}, err
		}
		if row.Migration != nil {
			records = append(records, row)
		}
	}
	for _, compare := range txn.Compare {
		if compare.Result != "EQUAL" {
			continue
		}
		key := string(compare.Key)
		switch compare.Target {
		case "VALUE":
			if strings.HasPrefix(key, prefix) {
				evidence.values++
			}
		case "MOD":
			evidence.mods[key] = compare.ModRevision
		case "VERSION":
			if compare.Version == "0" {
				evidence.absent[key] = true
			}
		}
	}
	return records, evidence, nil
}
