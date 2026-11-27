package distributed_test

import (
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/protocol/mesh"
)

func TestKeyedSpawnSurvivesLostWorkerHTTPResponse(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.AdminToken = "test-spawn-admin"
	})
	baseline := c.spawn(c.west, "legacy-spawn", -10)
	kv, store := failoverStore(t, c.config, []string{c.store})
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(authority.Namespace(c.config.World, c.config.Space))) + "/"
	sequence := func(expected foundation.EntityID) authoritykv.Value {
		t.Helper()
		value, found, err := kv.Get(c.ctx, prefix+"next-id")
		id, parseErr := strconv.ParseUint(string(value.Data), 10, 64)
		if err != nil || parseErr != nil || !found || id != uint64(expected) {
			t.Fatalf("entity sequence=%q, found=%t, err=%v, expected ID=%d", value.Data, found, errors.Join(err, parseErr), expected)
		}
		return value
	}

	request := mesh.KeyedSpawnRequest{ID: "create-1", Spec: entity.Spec{
		Kind: "keyed-player", Position: foundation.Vec2{X: 2},
		Components: map[string]entity.Component{"name": {Public: true, Data: []byte("pilot")}},
	}}
	for _, path := range []string{mesh.KeyedSpawnPath, mesh.KeyedSpawnLookupPath} {
		for _, wrongToken := range []string{"", c.config.ClientToken, c.config.AdminToken} {
			if err := mesh.Call(c.ctx, c.client, c.east, path, wrongToken, request, nil); !httpStatus(err, http.StatusUnauthorized) {
				t.Fatalf("unauthorized %s request returned %v", path, err)
			}
		}
		for _, field := range []string{"scope", "actor", "thread"} {
			if err := mesh.Call(c.ctx, c.client, c.east, path, c.config.Secret, map[string]any{
				"id": request.ID, "spec": request.Spec, field: "override",
			}, nil); !httpStatus(err, http.StatusBadRequest) {
				t.Fatalf("request-controlled %s on %s: %v", field, path, err)
			}
		}
	}
	var result mesh.KeyedSpawnResult
	if err := mesh.Call(c.ctx, c.client, c.west, mesh.KeyedSpawnLookupPath, c.config.Secret, request, &result); err != nil ||
		result != (mesh.KeyedSpawnResult{}) {
		t.Fatalf("initial lookup: %+v, %v", result, err)
	}
	if err := mesh.Call(c.ctx, c.client, c.west, mesh.KeyedSpawnPath, c.config.Secret, request, nil); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("new spawn was accepted outside of its owner: %v", err)
	}
	sequence(baseline.Entity)

	// Observe a successful upstream response, then close the actual incoming
	// TCP connection before any HTTP status reaches the caller.
	c.eastProxy.dropNextSpawn.Store(true)
	err := mesh.Call(c.ctx, c.client, c.eastProxy.endpoint, mesh.KeyedSpawnPath, c.config.Secret, request, &result)
	var status *mesh.HTTPError
	if err == nil || errors.As(err, &status) || c.eastProxy.spawnDrops.Load() != 1 || result.Entity != 0 {
		t.Fatalf("did not lose a successful worker response: drops=%d entity=%d err=%v", c.eastProxy.spawnDrops.Load(), result.Entity, err)
	}

	key := authority.SpawnKey{Scope: mesh.KeyedSpawnScope, ID: request.ID}
	id, found, err := store.LookupSpawn(c.ctx, key, request.Spec)
	if err != nil || !found || id != baseline.Entity+1 {
		t.Fatalf("commit was not discoverable by its operation: entity=%d found=%t err=%v", id, found, err)
	}
	entityBefore := failoverRecord(t, c.ctx, store, id)
	highWater := sequence(id)
	receipts, err := kv.List(c.ctx, prefix+"spawns/v1/")
	if err != nil || len(receipts) != 1 || receipts[0].Revision != entityBefore.Revision ||
		highWater.Revision != entityBefore.Revision || entityBefore.Authority.Node != "east" {
		t.Fatalf("spawn receipt, Real and sequence were not committed together: rows=%d entity=%+v sequence_revision=%d err=%v",
			len(receipts), entityBefore.Authority, highWater.Revision, err)
	}
	for _, path := range []string{mesh.KeyedSpawnPath, mesh.KeyedSpawnLookupPath} {
		if err := mesh.Call(c.ctx, c.client, c.west, path, c.config.Secret, request, &result); err != nil ||
			result.Entity != id || !result.Replayed {
			t.Fatalf("retry at other worker on %s: %+v, %v", path, result, err)
		}
	}

	initial := c.topology(c.west)
	reassign := mesh.TopologyPlan{ID: "move-spawn-owner", ExpectedVersion: initial.Version, Assignments: slices.Clone(initial.Assignments)}
	for i := range reassign.Assignments {
		a := &reassign.Assignments[i]
		if a.Cell == "west" {
			a.Bounds.Max.X = 4
		} else {
			a.Bounds.Min.X = 4
		}
	}
	if top := c.applyPlan(c.west, reassign); top.Version <= initial.Version {
		t.Fatalf("layout did not change: %+v", top)
	}
	entityAfter := failoverRecord(t, c.ctx, store, id)
	if entityAfter.Authority.Node != "west" || entityAfter.Authority.Epoch <= entityBefore.Authority.Epoch ||
		entityAfter.Fencing == entityBefore.Fencing {
		t.Fatalf("entity did not change owners: before=%+v after=%+v", entityBefore.Authority, entityAfter.Authority)
	}
	c.eastProcess.stop()
	_ = c.startWorker("east-restart-after-spawn", "east")
	if err := mesh.Call(c.ctx, c.client, c.east, mesh.KeyedSpawnPath, c.config.Secret, request, &result); err != nil ||
		result.Entity != id || !result.Replayed {
		t.Fatalf("old owner after restart did not replay the original result: %+v, %v", result, err)
	}
	runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := runtime.SpawnKeyed(c.ctx, request.ID, request.Spec); err != nil || got != id {
		t.Fatalf("profile spawn retry: entity=%d err=%v", got, err)
	}

	changed := request
	changed.Spec.Velocity.X = 1
	for _, path := range []string{mesh.KeyedSpawnPath, mesh.KeyedSpawnLookupPath} {
		err := mesh.Call(c.ctx, c.client, c.east, path, c.config.Secret, changed, nil)
		status = nil
		if !errors.As(err, &status) || status.Status != http.StatusConflict || status.Code != "operation_conflict" {
			t.Fatalf("changed spec on %s returned %v", path, err)
		}
	}
	after := sequence(id)
	finalReceipts, err := kv.List(c.ctx, prefix+"spawns/v1/")
	records, recordsErr := store.List(c.ctx)
	if err != nil || recordsErr != nil || len(records) != 2 || records[1].Authority != entityAfter.Authority ||
		records[1].Revision != entityAfter.Revision || records[1].Deleted || after.Revision != highWater.Revision ||
		len(finalReceipts) != 1 || finalReceipts[0].Revision != receipts[0].Revision {
		t.Fatalf("retry changed committed data: entity_count=%d receipt_count=%d errors=%v %v", len(records), len(finalReceipts), err, recordsErr)
	}
	c.awaitTopologyViews(c.west, map[foundation.EntityID]float64{baseline.Entity: -10, id: 2})

	// The client looks up on the west entry, submits to the discovered east
	// owner, then looks up on the west entry again after losing the response.
	request.ID = "create-via-profile"
	request.Spec.Position.X = 8
	c.eastProxy.dropNextSpawn.Store(true)
	fromClient, err := runtime.SpawnKeyed(c.ctx, request.ID, request.Spec)
	if err != nil || fromClient != id+1 || c.eastProxy.spawnDrops.Load() != 2 {
		t.Fatalf("profile client failed to resolve dropped response: entity=%d drops=%d err=%v", fromClient, c.eastProxy.spawnDrops.Load(), err)
	}
	sequence(fromClient)
	key.ID = request.ID
	stored, found, err := store.LookupSpawn(c.ctx, key, request.Spec)
	if err != nil || !found || stored != fromClient {
		t.Fatalf("profile client's recovered spawn is not durable: entity=%d found=%t err=%v", stored, found, err)
	}
}
