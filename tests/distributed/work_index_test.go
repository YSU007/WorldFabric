package distributed_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestScopedWorlddUpgradesAndRecoversLegacyTimersAndProjection(t *testing.T) {
	cluster := startAuthorityCluster(t)
	initial := cluster.spawn(cluster.west, "upgrade", -8)
	before := cluster.awaitView(cluster.west, authorityRegion(-8), initial.Entity, -8, "", "")
	timer := mesh.TimerRequest{
		ID: "legacy-scheduled", At: time.Now().UTC().Add(4 * time.Second),
		Command: entity.Command{Target: initial.Entity, Kind: entity.SetComponent, Key: "arrival",
			Component: entity.Component{Public: true, Data: []byte("restored")}},
	}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	cluster.westProcess.stop()
	cluster.eastProcess.stop()

	kv, err := authoritykv.NewEtcd([]string{cluster.store}, nil)
	if err != nil {
		t.Fatal(err)
	}
	namespace := authority.Namespace(cluster.config.World, cluster.config.Space)
	store, err := authority.New(kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := store.Get(cluster.ctx, initial.Entity)
	if err != nil || len(legacy.Timers) != 1 {
		t.Fatalf("legacy pending timer missing before startup: %+v %v", legacy, err)
	}
	// Emulate a pre-index datastore. The canonical records, authority
	// incarnation, topology, timer and receipt keys remain unchanged.
	indexPrefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/work/v1/"
	indexed, err := kv.List(cluster.ctx, indexPrefix)
	if err != nil || len(indexed) != 1 {
		t.Fatalf("unexpected fixture index: %+v %v", indexed, err)
	}
	if ok, err := kv.Transact(cluster.ctx, nil, []authoritykv.Write{{Key: indexed[0].Key, Delete: true}}); !ok || err != nil {
		t.Fatal(ok, err)
	}

	legacyConfig := filepath.Join(cluster.work, "legacy-mesh.json")
	old, err := os.ReadFile(cluster.configPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacyConfig, old, 0o600); err != nil {
		t.Fatal(err)
	}
	cluster.config.ScopedWorkIndex = true
	updated, err := json.Marshal(cluster.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cluster.configPath, updated, 0o600); err != nil {
		t.Fatal(err)
	}

	cluster.westProcess = cluster.startWorker("west-indexed", "west")
	cluster.eastProcess = cluster.startWorker("east-indexed", "east")
	seen := cluster.awaitView(cluster.west, authorityRegion(-8), initial.Entity, -8, "arrival", "restored")
	if seen.Version != before.Version+1 {
		t.Fatalf("legacy timer applied %d public state changes", seen.Version-before.Version)
	}
	recovered, err := store.Get(cluster.ctx, initial.Entity)
	if err != nil || recovered.Authority.Epoch != initial.Epoch+1 ||
		recovered.Authority.Incarnation == initial.Incarnation || len(recovered.Timers) != 0 {
		t.Fatalf("legacy entity not recovered: %+v %v", recovered, err)
	}

	// Mutate through the authoritative store so the Worker can only
	// discover the deletion via a scoped snapshot, without a direct event.
	actor := mesh.Identity{Node: recovered.Authority.Node, Incarnation: recovered.Authority.Incarnation}
	if _, err := store.Commit(cluster.ctx, actor, recovered, authority.Update{State: recovered.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, cluster.ctx, "projection withdraws on scoped absence", func(ctx context.Context) error {
		var views []entity.View
		if err := cluster.call(ctx, cluster.west, "/v1/query", authorityRegion(-8), &views); err != nil {
			return err
		}
		for _, view := range views {
			if view.ID == initial.Entity {
				return fmt.Errorf("retired projection still visible")
			}
		}
		return nil
	})

	address := authorityAddresses(t, 1)[0]
	endpoint := url.URL{Scheme: "http", Host: address}
	rejected := startService(t, cluster.work, "legacy-rejected", cluster.world, "-mesh", legacyConfig, "-node", "west",
		"-listen", address, "-advertise", endpoint.String(), "-store", cluster.store)
	select {
	case <-rejected.done:
		if rejected.waitErr == nil {
			t.Fatal("legacy configuration unexpectedly started")
		}
		log, err := os.ReadFile(filepath.Join(cluster.work, "legacy-rejected.log"))
		if err != nil || !bytes.Contains(log, []byte(authority.ErrWorkIndexRequired.Error())) {
			t.Fatalf("legacy configuration exited without the expected schema rejection: %s %v", log, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("legacy configuration was not rejected by the durable marker")
	}
}

func TestRevisionedWorkerRebuildsV1AndObservesColdWrites(t *testing.T) {
	cluster := startAuthorityCluster(t, func(cfg *mesh.Config) { cfg.ScopedWorkIndex = true })
	initial := cluster.spawn(cluster.west, "cold-before-v2", -8)
	view := cluster.awaitView(cluster.west, authorityRegion(-8), initial.Entity, -8, "", "")
	kv, err := authoritykv.NewEtcd([]string{cluster.store}, nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := authority.New(kv, authority.Namespace(cluster.config.World, cluster.config.Space))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureRevisionedWorkIndex(cluster.ctx); !errors.Is(err, authority.ErrWorkIndexOnline) {
		t.Fatalf("revisioned upgrade while v1 running: %v", err)
	}
	for _, p := range []*serviceProcess{cluster.westProcess, cluster.eastProcess} {
		if err := p.command.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		select {
		case <-p.done:
			if p.waitErr != nil {
				t.Fatalf("gracefully stop the old worker: %v", p.waitErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("old worker did not stop")
		}
	}
	cluster.config.RevisionedWorkIndex = true
	data, err := json.Marshal(cluster.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cluster.configPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	cluster.westProcess = cluster.startWorker("west-revisioned", "west")
	cluster.eastProcess = cluster.startWorker("east-revisioned", "east")
	waitFor(t, cluster.ctx, "cold authority recovered", func(ctx context.Context) error {
		cold, err := store.Get(ctx, initial.Entity)
		if err != nil {
			return err
		}
		if cold.Authority.Epoch != initial.Epoch+1 || cold.Authority.Incarnation == initial.Incarnation {
			return fmt.Errorf("waiting on replacement authority: %+v", cold.Authority)
		}
		return nil
	})
	cold, err := store.Get(cluster.ctx, initial.Entity)
	if err != nil {
		t.Fatal(err)
	}
	actor := mesh.Identity{Node: cold.Authority.Node, Incarnation: cold.Authority.Incarnation}
	record, err := entity.Restore(cold.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := record.Apply(entity.Command{Target: initial.Entity, Kind: entity.SetComponent, Key: "flag",
		Component: entity.Component{Public: true, Data: []byte("changed out of band")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(cluster.ctx, actor, cold, authority.Update{State: record.Snapshot()}); err != nil {
		t.Fatal(err)
	}
	got := cluster.awaitView(cluster.west, authorityRegion(-8), initial.Entity, -8, "flag", "changed out of band")
	if got.Version != view.Version+1 {
		t.Fatalf("cold snapshot did not converge at the authoritative version: %d -> %d", view.Version, got.Version)
	}
}
