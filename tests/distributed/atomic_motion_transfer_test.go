package distributed_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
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

func TestAtomicMotionTransferSurvivesSourceDeathBeforeReady(t *testing.T) {
	const targetX = 2.
	fixture := newAtomicMotionFixture(t, 1, atomicMotionFault{batchPath: batchReadyPath, scalarPath: readyPath})
	c, store, before := fixture.cluster, fixture.store, fixture.before

	ctx, cancel := context.WithTimeout(c.ctx, 25*time.Second)
	defer cancel()
	var notice mesh.MigrationBatchNotice
	select {
	case notice = <-fixture.reached:
		// The relay has not sent this request to East.
		c.westProcess.stop()
	case <-ctx.Done():
		t.Fatalf("source did not attempt batch Ready: %v", ctx.Err())
	}
	if notice.Source.Node != "west" || len(notice.Moves) != atomicMotionCohortSize || len(before) != atomicMotionCohortSize {
		t.Fatalf("expected one batched Ready for the entire cohort: %+v", notice)
	}
	barrierKey := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(fixture.namespace)) + "/migration-barrier"
	barrier, found, err := fixture.backend.Get(ctx, barrierKey)
	if err != nil || !found || barrier.Revision <= 0 {
		t.Fatalf("missing durable motion preparation barrier: %+v, %v", barrier, err)
	}
	prepared := make(map[foundation.EntityID]authority.Record, atomicMotionCohortSize)
	for _, move := range notice.Moves {
		old, exists := before[move.Entity]
		record, err := store.Get(ctx, move.Entity)
		migration := record.Migration
		if !exists || err != nil || migration == nil || migration.ID != move.MigrationID ||
			migration.Stage != authority.Transferring || record.Revision != barrier.Revision ||
			record.Authority != old.Authority || record.Fencing != old.Fencing ||
			migration.Source != notice.Source || migration.SourceEpoch != old.Authority.Epoch ||
			migration.SourceFencing != old.Fencing || migration.Target.Node != "east" ||
			migration.TargetEpoch != old.Authority.Epoch+1 || migration.TargetFencing != "" ||
			migration.Key != nil || migration.Effect != nil ||
			migration.Destination.Position != (foundation.Vec2{X: targetX, Y: old.State.Position.Y}) ||
			migration.Destination.Version != old.State.Version+1 ||
			!reflect.DeepEqual(record.State, old.State) || !reflect.DeepEqual(record.Timers, old.Timers) ||
			!reflect.DeepEqual(migration.Timers, old.Timers) {
			t.Fatalf("entity %d was not prepared by the same CAS with the original authority: %+v, %v", move.Entity, record, err)
		}
		prepared[move.Entity] = record
	}
	if len(prepared) != atomicMotionCohortSize {
		t.Fatalf("Ready contained duplicate cohort IDs: %+v", notice)
	}
	waitFor(t, ctx, "killed source's etcd lease expires", func(ctx context.Context) error {
		member, err := store.Member(ctx, "west")
		if errors.Is(err, authority.ErrNoMember) {
			return nil
		}
		return fmt.Errorf("source membership is still present: %+v, %v", member, err)
	})

	// Exercise the real destination endpoints after expiry, bypassing the relay.
	if err := mesh.Call(ctx, c.client, c.east, batchReadyPath, c.config.Secret, notice, nil); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("destination did not reject Ready for the expired source: %v", err)
	}
	if err := mesh.Call(ctx, c.client, c.east, batchActivatePath, c.config.Secret, notice, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("destination did not reject uncommitted activation: %v", err)
	}
	chosen := prepared[notice.Moves[0].Entity]
	target := chosen.Migration.Target
	settlement := mesh.RoutedCommandV2{
		Authority: mesh.Authority{Entity: chosen.Authority.Entity, Node: target.Node, Cell: chosen.Migration.TargetCell,
			Epoch: chosen.Migration.TargetEpoch, Incarnation: target.Incarnation, Endpoint: fixture.relay},
		Fencing: chosen.Fencing,
		Request: haCommand(chosen.Authority.Entity, "premature-settlement", "settled", "unexpected"),
	}
	if err := mesh.Call(ctx, c.client, c.east, "/internal/v2/command", c.config.Secret, settlement, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("destination did not reject settlement using the staged authority: %v", err)
	}
	eastRegion := c.config.Bounds
	eastRegion.Min.X = 0.25
	var views []entity.View
	if err := c.call(ctx, c.east, "/v1/query", eastRegion, &views); err != nil || len(views) != 0 {
		t.Fatalf("destination exposed uncommitted real entities: %+v, %v", views, err)
	}
	for id, old := range prepared {
		record, err := store.Get(ctx, id)
		if err != nil || !reflect.DeepEqual(record, old) {
			t.Fatalf("expired-source recovery or attempted settlement mutated entity %d: %+v, %v", id, record, err)
		}
	}

	fixture.allow()
	c.westProcess = c.startWorker("atomic-motion-west-restarted", "west")
	waitFor(t, ctx, "replacement source rebinds and crosses with a fresh migration", func(ctx context.Context) error {
		restarted, err := store.Member(ctx, "west")
		if err != nil || restarted.Incarnation == notice.Source.Incarnation {
			return fmt.Errorf("source was not restarted: %+v, %v", restarted, err)
		}
		for id, old := range prepared {
			record, err := store.GetActive(ctx, id)
			move := record.Migration
			if err != nil || move == nil || (move.Stage != authority.Committed && move.Stage != authority.Forwarding) ||
				move.ID == old.Migration.ID || move.Source != (mesh.Identity{Node: restarted.Node, Incarnation: restarted.Incarnation}) ||
				move.SourceEpoch != old.Authority.Epoch+1 || record.Authority.Epoch != old.Authority.Epoch+2 ||
				record.Authority.Node != "east" || record.Fencing != move.TargetFencing || record.Fencing == old.Fencing ||
				!reflect.DeepEqual(move.Destination, old.Migration.Destination) ||
				!reflect.DeepEqual(record.Timers, old.Timers) {
				return fmt.Errorf("entity %d has not recovered and migrated with the expected state: %+v, %v", id, record, err)
			}
		}
		return nil
	})
	waitFor(t, ctx, "all recovered entities appear once via the original ingress", func(ctx context.Context) error {
		var views []entity.View
		if err := c.call(ctx, c.west, "/v1/query", eastRegion, &views); err != nil {
			return err
		}
		if len(views) != atomicMotionCohortSize {
			return fmt.Errorf("visible cohort has %d entities, want %d", len(views), atomicMotionCohortSize)
		}
		seen := make(map[foundation.EntityID]bool, len(views))
		for _, view := range views {
			old, exists := before[view.ID]
			if !exists || seen[view.ID] || view.Position.X < targetX || view.Position.Y != old.State.Position.Y ||
				len(view.Components["settled"]) != 0 {
				return fmt.Errorf("unexpected entity view after source recovery: %+v", view)
			}
			seen[view.ID] = true
		}
		return nil
	})
}

func TestAtomicMotionTransferSurvivesTargetDeathAfterCommit(t *testing.T) {
	// The first three-second step lands at x=29 from x=-1. A subsequent
	// tick stops the velocity at the world edge without another public move.
	const velocity, targetX = 10., 29.
	fixture := newAtomicMotionFixture(t, velocity, atomicMotionFault{batchPath: batchActivatePath})
	c, store := fixture.cluster, fixture.store
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	var notice mesh.MigrationBatchNotice
	select {
	case notice = <-fixture.reached:
		// Commit already succeeded, but the relay has not delivered Activate.
		c.eastProcess.stop()
	case <-ctx.Done():
		t.Fatalf("source did not attempt batch Activate: %v", ctx.Err())
	}
	if notice.Source.Node != "west" || len(notice.Moves) != atomicMotionCohortSize {
		t.Fatalf("expected one queued Activate for the committed cohort: %+v", notice)
	}

	committed := make(map[foundation.EntityID]authority.Record, len(notice.Moves))
	var oldTarget mesh.Identity
	for _, ref := range notice.Moves {
		original, exists := fixture.before[ref.Entity]
		record, err := store.Get(ctx, ref.Entity)
		move := record.Migration
		if err != nil || !exists || move == nil || move.ID != ref.MigrationID || move.Stage != authority.Committed ||
			move.Source != notice.Source || move.SourceEpoch != original.Authority.Epoch || move.Target.Node != "east" ||
			move.TargetEpoch != original.Authority.Epoch+1 || move.TargetEpoch != record.Authority.Epoch ||
			move.TargetFencing == "" || move.TargetFencing != record.Fencing || record.Fencing == original.Fencing ||
			record.Authority.Node != move.Target.Node || record.Authority.Incarnation != move.Target.Incarnation ||
			move.Destination.Position != (foundation.Vec2{X: targetX, Y: original.State.Position.Y}) ||
			move.Destination.Version != original.State.Version+1 || move.Destination.ViewVersion != original.State.ViewVersion+1 ||
			record.State.Position != move.Destination.Position || record.State.ViewVersion != move.Destination.ViewVersion ||
			!reflect.DeepEqual(record.Timers, original.Timers) {
			t.Fatalf("entity %d did not commit before Activate: %+v, %v", ref.Entity, record, err)
		}
		if oldTarget.Node == "" {
			oldTarget = move.Target
		}
		if move.Target != oldTarget {
			t.Fatalf("motion cohort committed across different target incarnations: %+v", move.Target)
		}
		committed[ref.Entity] = record
	}
	if len(committed) != atomicMotionCohortSize {
		t.Fatalf("Activate contained duplicate cohort IDs: %+v", notice)
	}
	waitFor(t, ctx, "committed target's etcd lease expires", func(ctx context.Context) error {
		member, err := store.Member(ctx, "east")
		if errors.Is(err, authority.ErrNoMember) {
			return nil
		}
		return fmt.Errorf("target membership is still present: %+v, %v", member, err)
	})
	chosen := committed[notice.Moves[0].Entity]
	blockedCommand := haCommand(chosen.Authority.Entity, "between-commit-and-restart", "arrival", "unexpected")
	if _, err := c.command(ctx, c.west, blockedCommand); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("original ingress did not fail closed while the committed target was absent: %v", err)
	}
	for id, old := range committed {
		record, err := store.Get(ctx, id)
		if err != nil || !reflect.DeepEqual(record, old) {
			t.Fatalf("target loss changed committed entity %d: %+v, %v", id, record, err)
		}
	}

	fixture.allow()
	c.eastProcess = startAtomicMotionWorker(c, "atomic-motion-east-restarted", "east", c.east, fixture.relay, c.store)
	recovered := make(map[foundation.EntityID]authority.Record, len(committed))
	waitFor(t, ctx, "replacement target rebinds the committed migration", func(ctx context.Context) error {
		member, err := store.Member(ctx, "east")
		if err != nil || member.Incarnation == oldTarget.Incarnation {
			return fmt.Errorf("target was not restarted: %+v, %v", member, err)
		}
		for id, old := range committed {
			record, err := store.GetActive(ctx, id)
			if err != nil || record.Authority.Node != member.Node || record.Authority.Cell != member.Cell ||
				record.Authority.Incarnation != member.Incarnation || record.Authority.Epoch != old.Authority.Epoch+1 ||
				record.Fencing == "" || record.Fencing == old.Fencing ||
				!reflect.DeepEqual(record.Migration, old.Migration) || !reflect.DeepEqual(record.Timers, old.Timers) ||
				record.State.Position != old.Migration.Destination.Position ||
				record.State.ViewVersion != old.Migration.Destination.ViewVersion ||
				record.State.Version != old.Migration.Destination.Version+1 || record.State.Velocity != (foundation.Vec2{}) {
				return fmt.Errorf("entity %d has not rebound its terminal commit: %+v, %v", id, record, err)
			}
			recovered[id] = record
		}
		return nil
	})
	if err := mesh.Call(ctx, c.client, c.east, batchActivatePath, c.config.Secret, notice, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("late Activate was accepted for a replaced target incarnation: %v", err)
	}
	stale := mesh.RoutedCommandV2{Authority: chosen.Authority, Fencing: chosen.Fencing, Request: blockedCommand}
	if err := mesh.Call(ctx, c.client, c.east, "/internal/v2/command", c.config.Secret, stale, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("previous target fence accepted after replacement: %v", err)
	}
	if record, err := store.GetActive(ctx, chosen.Authority.Entity); err != nil || !reflect.DeepEqual(record, recovered[chosen.Authority.Entity]) {
		t.Fatalf("stale activation or command changed the rebound authority: %+v, %v", record, err)
	}
	region := c.config.Bounds
	region.Min.X = 0.25
	waitFor(t, ctx, "original ingress projects each committed entity exactly once", func(ctx context.Context) error {
		var views []entity.View
		if err := c.call(ctx, c.west, "/v1/query", region, &views); err != nil {
			return err
		}
		if len(views) != atomicMotionCohortSize {
			return fmt.Errorf("visible cohort has %d entities, want %d", len(views), atomicMotionCohortSize)
		}
		seen := make(map[foundation.EntityID]bool, len(views))
		for _, view := range views {
			record, exists := recovered[view.ID]
			if !exists || seen[view.ID] || view.Position != record.State.Position ||
				view.Version != record.State.ViewVersion || len(view.Components["arrival"]) != 0 {
				return fmt.Errorf("unexpected view after target recovery: %+v", view)
			}
			seen[view.ID] = true
		}
		return nil
	})
	if owner := c.awaitCommand(c.west, blockedCommand); owner != recovered[chosen.Authority.Entity].Authority {
		t.Fatalf("retry did not route to the rebound target: %+v", owner)
	}
}

func TestAtomicMotionTransferTargetRecoversAfterReadySourceDeath(t *testing.T) {
	const velocity, targetX = 10., 29.
	var allowCommit func()
	var recovering *sync.Map
	fixture := newAtomicMotionFixture(t, velocity, atomicMotionFault{
		batchPath: batchReadyPath, scalarPath: readyPath, holdACK: true,
		storeEndpoint: func(c *authorityCluster) string {
			var endpoint string
			endpoint, allowCommit, recovering = fenceMotionCommitUntilSourceExpiry(c)
			return endpoint
		},
	})
	c, store := fixture.cluster, fixture.store
	ctx, cancel := context.WithTimeout(c.ctx, 35*time.Second)
	defer cancel()
	var notice mesh.MigrationBatchNotice
	select {
	case notice = <-fixture.reached:
		// East returned success after persisting Ready. West has not received it.
		c.westProcess.stop()
	case <-ctx.Done():
		t.Fatalf("target did not acknowledge durable batch Ready: %v", ctx.Err())
	}
	if notice.Source.Node != "west" || len(notice.Moves) != atomicMotionCohortSize {
		t.Fatalf("wrong cohort reached durable Ready: %+v", notice)
	}

	ready := make(map[foundation.EntityID]authority.Record, len(notice.Moves))
	var readyRevision int64
	var target mesh.Identity
	for _, ref := range notice.Moves {
		original, known := fixture.before[ref.Entity]
		record, err := store.Get(ctx, ref.Entity)
		move := record.Migration
		if err != nil || !known || move == nil || move.ID != ref.MigrationID || move.Stage != authority.TargetReady ||
			move.Source != notice.Source || move.Target.Node != "east" || move.TargetFencing != "" ||
			record.Authority != original.Authority || record.Fencing != original.Fencing ||
			move.SourceEpoch != original.Authority.Epoch || move.TargetEpoch != original.Authority.Epoch+1 ||
			move.Destination.Position != (foundation.Vec2{X: targetX, Y: original.State.Position.Y}) ||
			move.Destination.Version != original.State.Version+1 || move.Destination.ViewVersion != original.State.ViewVersion+1 ||
			!reflect.DeepEqual(record.State, original.State) || !reflect.DeepEqual(record.Timers, original.Timers) {
			t.Fatalf("entity %d was not durably Ready under the old authority: %+v, %v", ref.Entity, record, err)
		}
		if readyRevision == 0 {
			readyRevision, target = record.Revision, move.Target
		}
		if record.Revision != readyRevision || move.Target != target {
			t.Fatalf("batch Ready did not persist once with the same target: %+v", record)
		}
		ready[ref.Entity] = record
	}
	if len(ready) != atomicMotionCohortSize {
		t.Fatalf("Ready contained duplicate cohort IDs: %+v", notice)
	}
	waitFor(t, ctx, "the Ready cohort's source lease expires", func(ctx context.Context) error {
		if err := store.CheckMember(ctx, notice.Source); !errors.Is(err, authority.ErrNoMember) {
			return fmt.Errorf("source membership not yet absent: %v", err)
		}
		return store.CheckMember(ctx, target)
	})
	region := c.config.Bounds
	region.Min.X = 0.25
	var premature []entity.View
	if err := c.call(ctx, c.east, "/v1/query", region, &premature); err != nil || len(premature) != 0 {
		t.Fatalf("destination exposed Ready state before commit: %+v, %v", premature, err)
	}
	chosen := ready[notice.Moves[0].Entity]
	request := haCommand(chosen.Authority.Entity, "ready-source-lost-operation", "settled", "once")
	if _, err := c.command(ctx, c.east, request); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("destination command before commit did not fail closed: %v", err)
	}
	for id, snapshot := range ready {
		row, err := store.Get(ctx, id)
		if err != nil || !reflect.DeepEqual(row, snapshot) {
			t.Fatalf("authority changed before lease-expiry recovery for entity %d: %+v, %v", id, row, err)
		}
	}

	fixture.allow()
	allowCommit()
	recovered := make(map[foundation.EntityID]authority.Record, len(ready))
	waitFor(t, ctx, "same destination process recovers every original Ready migration", func(ctx context.Context) error {
		if err := store.CheckMember(ctx, target); err != nil {
			return fmt.Errorf("original Ready target lost membership: %w", err)
		}
		for id, snapshot := range ready {
			row, err := store.GetActive(ctx, id)
			move := row.Migration
			if err != nil || move == nil || move.ID != snapshot.Migration.ID || move.Stage != authority.Committed ||
				move.Source != notice.Source || move.Target != target ||
				row.Authority.Node != target.Node || row.Authority.Incarnation != target.Incarnation ||
				row.Authority.Epoch != snapshot.Authority.Epoch+1 || row.Authority.Epoch != move.TargetEpoch ||
				row.Fencing == "" || row.Fencing != move.TargetFencing || row.Fencing == snapshot.Fencing ||
				!reflect.DeepEqual(move.Destination, snapshot.Migration.Destination) ||
				row.State.Position != move.Destination.Position || row.State.ViewVersion != move.Destination.ViewVersion ||
				row.State.Version != move.Destination.Version+1 || row.State.Velocity != (foundation.Vec2{}) ||
				!reflect.DeepEqual(row.Timers, snapshot.Timers) {
				return fmt.Errorf("entity %d has not recovered its original Ready migration: %+v, %v", id, row, err)
			}
			if worker, observed := recovering.Load(move.ID); !observed || worker != target {
				return fmt.Errorf("entity %d committed without an observed destination Recovering transaction", id)
			}
			recovered[id] = row
		}
		return nil
	})
	if err := store.CheckMember(ctx, notice.Source); !errors.Is(err, authority.ErrNoMember) {
		t.Fatalf("source returned before destination completed recovery: %v", err)
	}

	waitFor(t, ctx, "recovered entities are projected once each", func(ctx context.Context) error {
		var views []entity.View
		if err := c.call(ctx, c.east, "/v1/query", region, &views); err != nil {
			return err
		}
		if len(views) != len(recovered) {
			return fmt.Errorf("visible cohort has %d entities, want %d", len(views), len(recovered))
		}
		seen := make(map[foundation.EntityID]bool, len(views))
		for _, view := range views {
			row, known := recovered[view.ID]
			if !known || seen[view.ID] || view.Position != row.State.Position || view.Version != row.State.ViewVersion ||
				len(view.Components["settled"]) != 0 {
				return fmt.Errorf("unexpected view after target recovery: %+v", view)
			}
			seen[view.ID] = true
		}
		return nil
	})

	// Process late frames and an old writer after the original ingress resumes.
	c.westProcess = c.startWorker("atomic-motion-west-after-durable-ready", "west")
	for _, path := range []string{batchReadyPath, batchActivatePath} {
		err := mesh.Call(ctx, c.client, c.east, path, c.config.Secret, notice, nil)
		if err != nil && !httpStatus(err, http.StatusConflict) && !httpStatus(err, http.StatusServiceUnavailable) {
			t.Fatalf("unexpected response to late %s: %v", path, err)
		}
	}
	stale := mesh.RoutedCommandV2{Authority: chosen.Authority, Fencing: chosen.Fencing, Request: request}
	if err := mesh.Call(ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, stale, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("old source fence accepted after destination recovery: %v", err)
	}
	for id, snapshot := range recovered {
		row, err := store.GetActive(ctx, id)
		if err != nil || !reflect.DeepEqual(row, snapshot) {
			t.Fatalf("late protocol replay or old writer changed entity %d: %+v, %v", id, row, err)
		}
	}
	want := recovered[chosen.Authority.Entity]
	if owner := c.awaitCommand(c.west, request); owner != want.Authority {
		t.Fatalf("business retry used the wrong authority: %+v", owner)
	}
	first, err := store.GetActive(ctx, chosen.Authority.Entity)
	if err != nil || first.State.ViewVersion != want.State.ViewVersion+1 ||
		string(first.State.Components["settled"].Data) != "once" {
		t.Fatalf("business retry did not settle once: %+v, %v", first, err)
	}
	if owner := c.awaitCommand(c.east, request); owner != want.Authority {
		t.Fatalf("business replay used the wrong authority: %+v", owner)
	}
	if replayed, err := store.GetActive(ctx, chosen.Authority.Entity); err != nil || !reflect.DeepEqual(replayed, first) {
		t.Fatalf("duplicate CommandID rewrote settled state: %+v, %v", replayed, err)
	}
	receipts := 0
	if _, err := store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == chosen.Authority.Entity && entry.ID == "command:"+request.ID {
			receipts++
		}
		return nil
	}); err != nil || receipts != 1 {
		t.Fatalf("business operation produced %d durable receipts: %v", receipts, err)
	}
}

const atomicMotionCohortSize = 5

type atomicMotionFixture struct {
	cluster   *authorityCluster
	store     *authority.Store
	backend   *authoritykv.Etcd
	namespace string
	before    map[foundation.EntityID]authority.Record
	relay     string
	reached   <-chan mesh.MigrationBatchNotice
	allow     func()
}

type atomicMotionFault struct {
	batchPath     string
	scalarPath    string
	holdACK       bool
	storeEndpoint func(*authorityCluster) string
}

func newAtomicMotionFixture(t *testing.T, velocity float64, fault atomicMotionFault) *atomicMotionFixture {
	t.Helper()
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.TickInterval = 3 * time.Second
		config.MemberLeaseTTL = 3 * time.Second
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.DurableHandoffBatch = true
	})
	storeEndpoint := c.store
	if fault.storeEndpoint != nil {
		storeEndpoint = fault.storeEndpoint(c)
	}
	relay, reached, allow := holdMotionHandoff(t, c.east, fault)
	c.eastProcess.stop()
	c.eastProcess = startAtomicMotionWorker(c, "atomic-motion-east", "east", c.east, relay, storeEndpoint)

	backend, err := authoritykv.NewEtcd([]string{c.store}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	namespace := authority.Namespace(c.config.World, c.config.Space)
	store, err := authority.New(backend, namespace)
	if err != nil {
		t.Fatal(err)
	}

	// Start the source tick clock immediately before creating the cohort.
	c.westProcess.stop()
	c.westProcess = startAtomicMotionWorker(c, "atomic-motion-west", "west", c.west, c.west, storeEndpoint)
	before := spawnAtomicMotionCohort(c, store, velocity)
	return &atomicMotionFixture{
		cluster: c, store: store, backend: backend, namespace: namespace,
		before: before, relay: relay, reached: reached, allow: allow,
	}
}

func spawnAtomicMotionCohort(c *authorityCluster, store *authority.Store, velocity float64) map[foundation.EntityID]authority.Record {
	t := c.t
	t.Helper()
	const sourceX = -1.
	before := make(map[foundation.EntityID]authority.Record, atomicMotionCohortSize)
	at := time.Now().UTC().Add(time.Hour)
	for i := range atomicMotionCohortSize {
		input := entity.Spec{Kind: "crossing", Position: foundation.Vec2{X: sourceX, Y: float64(i)},
			Velocity: foundation.Vec2{X: velocity}}
		var created mesh.Authority
		if err := c.call(c.ctx, c.west, "/v1/spawn", input, &created); err != nil {
			t.Fatal(err)
		}
		timer := mesh.TimerRequest{
			ID:      "transfer-preserved-timer",
			At:      at,
			Command: haCommand(created.Entity, "", "transfer-arrival", "reached").Command,
		}
		if err := c.call(c.ctx, c.west, "/v2/timer", timer, nil); err != nil {
			t.Fatal(err)
		}
		record, err := store.Get(c.ctx, created.Entity)
		if err != nil || record.Authority != created || record.Migration != nil ||
			len(record.Timers) != 1 || record.State.Position != input.Position {
			t.Fatalf("fixture crossed before cohort was ready: %+v, %v", record, err)
		}
		before[created.Entity] = record
	}
	return before
}

func startAtomicMotionWorker(c *authorityCluster, name, node, endpoint, advertise, storeEndpoint string) *serviceProcess {
	c.t.Helper()
	process := startService(c.t, c.work, name, c.world,
		"-mesh", c.configPath, "-node", node, "-listen", strings.TrimPrefix(endpoint, "http://"),
		"-advertise", advertise, "-directory", c.directory, "-store", storeEndpoint)
	waitHealthy(c.t, c.ctx, name, c.client, endpoint, process)
	return process
}

func holdMotionHandoff(t *testing.T, east string, fault atomicMotionFault) (string, <-chan mesh.MigrationBatchNotice, func()) {
	t.Helper()
	upstream, err := url.Parse(east)
	if err != nil {
		t.Fatal(err)
	}
	reverse := httputil.NewSingleHostReverseProxy(upstream)
	var blocked atomic.Bool
	blocked.Store(true)
	var releaseOnce sync.Once
	release := make(chan struct{})
	reached := make(chan mesh.MigrationBatchNotice, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !blocked.Load() || (r.URL.Path != fault.batchPath && r.URL.Path != fault.scalarPath) {
			reverse.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == fault.batchPath {
			body, err := readMotionRelayBody(r, mesh.MaxBody)
			var notice mesh.MigrationBatchNotice
			if err != nil || json.Unmarshal(body, &notice) != nil {
				http.Error(w, "invalid motion batch notice in test", http.StatusBadRequest)
				return
			}
			if fault.holdACK {
				reply := httptest.NewRecorder()
				reverse.ServeHTTP(reply, r)
				if reply.Code != http.StatusOK {
					maps.Copy(w.Header(), reply.Header())
					w.WriteHeader(reply.Code)
					_, _ = w.Write(reply.Body.Bytes())
					return
				}
			}
			select {
			case reached <- notice:
			default:
			}
		}
		select {
		case <-r.Context().Done():
		case <-release:
			http.Error(w, "held notice discarded by test", http.StatusServiceUnavailable)
		}
	}))
	allow := func() {
		blocked.Store(false)
		releaseOnce.Do(func() { close(release) })
	}
	t.Cleanup(func() {
		allow()
		server.Close()
	})
	return server.URL, reached, allow
}

func readMotionRelayBody(request *http.Request, limit int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(request.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, errors.New("relay request exceeds size limit")
	}
	_ = request.Body.Close()
	request.Body = io.NopCloser(bytes.NewReader(body))
	return body, nil
}

// fenceMotionCommitUntilSourceExpiry allows durable Ready and membership
// traffic while preventing either Worker from committing under a live
// source lease. It records Recovering writes after the gate is lifted.
func fenceMotionCommitUntilSourceExpiry(c *authorityCluster) (string, func(), *sync.Map) {
	c.t.Helper()
	target, err := url.Parse(c.store)
	if err != nil {
		c.t.Fatal(err)
	}
	reverse := httputil.NewSingleHostReverseProxy(target)
	var fenced atomic.Bool
	fenced.Store(true)
	recovering := new(sync.Map)
	namespace := authority.Namespace(c.config.World, c.config.Space)
	recordPrefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/records/"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v3/kv/txn" {
			reverse.ServeHTTP(w, r)
			return
		}
		body, err := readMotionRelayBody(r, 2<<20)
		var txn struct {
			Success []struct {
				Put struct {
					Key   []byte `json:"key"`
					Value []byte `json:"value"`
				} `json:"request_put"`
			} `json:"success"`
		}
		if err != nil || json.Unmarshal(body, &txn) != nil {
			http.Error(w, "invalid etcd transaction in motion test", http.StatusBadRequest)
			return
		}
		for _, op := range txn.Success {
			if !strings.HasPrefix(string(op.Put.Key), recordPrefix) {
				continue
			}
			var row struct {
				Migration *authority.Migration `json:"migration"`
			}
			if err := json.Unmarshal(op.Put.Value, &row); err != nil {
				http.Error(w, "invalid authority record in motion test", http.StatusBadRequest)
				return
			}
			if row.Migration == nil {
				continue
			}
			stage := row.Migration.Stage
			if fenced.Load() && (stage == authority.Committing || stage == authority.Recovering || stage == authority.Committed) {
				http.Error(w, "commit gated until the source lease expiry is observed", http.StatusServiceUnavailable)
				return
			}
			if stage == authority.Recovering {
				recovering.Store(row.Migration.ID, row.Migration.Target)
			}
		}
		reverse.ServeHTTP(w, r)
	}))
	c.t.Cleanup(server.Close)
	return server.URL, func() { fenced.Store(false) }, recovering
}
