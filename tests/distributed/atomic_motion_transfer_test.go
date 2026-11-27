package distributed_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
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
	const cohortSize = 5
	const sourceX, targetX = -1., 2.
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.TickInterval = 3 * time.Second
		config.MemberLeaseTTL = 3 * time.Second
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.DurableHandoffBatch = true
	})
	relay, reached, allowReady := holdMotionReady(t, c.east)
	c.eastProcess.stop()
	c.eastProcess = startService(t, c.work, "atomic-motion-east", c.world,
		"-mesh", c.configPath, "-node", "east", "-listen", strings.TrimPrefix(c.east, "http://"),
		"-advertise", relay, "-directory", c.directory, "-store", c.store)
	waitHealthy(t, c.ctx, "atomic motion target", c.client, c.east, c.eastProcess)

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
	c.westProcess = c.startWorker("atomic-motion-west", "west")
	before := make(map[foundation.EntityID]authority.Record, cohortSize)
	at := time.Now().UTC().Add(time.Hour)
	for i := range cohortSize {
		input := entity.Spec{Kind: "crossing", Position: foundation.Vec2{X: sourceX, Y: float64(i)},
			Velocity: foundation.Vec2{X: 1}}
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

	ctx, cancel := context.WithTimeout(c.ctx, 25*time.Second)
	defer cancel()
	var notice mesh.MigrationBatchNotice
	select {
	case notice = <-reached:
		// The relay has not sent this request to East.
		c.westProcess.stop()
	case <-ctx.Done():
		t.Fatalf("source did not attempt batch Ready: %v", ctx.Err())
	}
	if notice.Source.Node != "west" || len(notice.Moves) != cohortSize || len(before) != cohortSize {
		t.Fatalf("expected one batched Ready for the entire cohort: %+v", notice)
	}
	barrierKey := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/migration-barrier"
	barrier, found, err := backend.Get(ctx, barrierKey)
	if err != nil || !found || barrier.Revision <= 0 {
		t.Fatalf("missing durable motion preparation barrier: %+v, %v", barrier, err)
	}
	prepared := make(map[foundation.EntityID]authority.Record, cohortSize)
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
	if len(prepared) != cohortSize {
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
			Epoch: chosen.Migration.TargetEpoch, Incarnation: target.Incarnation, Endpoint: relay},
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

	allowReady()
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
		if len(views) != cohortSize {
			return fmt.Errorf("visible cohort has %d entities, want %d", len(views), cohortSize)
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

func holdMotionReady(t *testing.T, east string) (string, <-chan mesh.MigrationBatchNotice, func()) {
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
		if !blocked.Load() || (r.URL.Path != batchReadyPath && r.URL.Path != readyPath) {
			reverse.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == batchReadyPath {
			var notice mesh.MigrationBatchNotice
			if err := json.NewDecoder(r.Body).Decode(&notice); err != nil {
				http.Error(w, "invalid batch Ready in test", http.StatusBadRequest)
				return
			}
			select {
			case reached <- notice:
			default:
			}
		}
		select {
		case <-r.Context().Done():
		case <-release:
			http.Error(w, "held Ready discarded after source termination", http.StatusServiceUnavailable)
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
