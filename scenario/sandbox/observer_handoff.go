package sandbox

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/transporttls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/scenario"
)

type observerHandoffRun struct {
	*recoveryRun
	scope         v1.ControlScope
	source        foundation.NodeID
	operator      *v1.Client
	developer     *v1.Client
	connections   []func()
	observer      uint64
	revision      uint64
	configuration v1.DebugObserverConfiguration
	ready         authority.Record
	committed     authority.Record
	tileClient    *v1.Client
	tileInstance  string
	tileStorage   uint64
	release       sync.Once
	move          chan error
}

func (r *observerHandoffRun) execution() scenario.Execution {
	run := r.recoveryRun.execution()
	cleanup := run.Cleanup
	run.Cleanup = func(ctx context.Context) error {
		r.releaseReady()
		for _, closeIdle := range r.connections {
			closeIdle()
		}
		return cleanup(ctx)
	}
	run.Steps = []scenario.Step{
		{ID: "environment", Name: "start isolated etcd, Workers and authenticated Gateway", Kind: scenario.Setup, Execute: r.start},
		{ID: "initial-observer", Name: "observe the source entity through the scoped Management API", Kind: scenario.AssertionStep, Execute: r.open},
		{ID: "source-tiles", Name: "verify one source-side entity before handoff", Kind: scenario.AssertionStep, Execute: r.sourceTiles},
		{ID: "ready", Name: "hold and read the durable TargetReady revision", Kind: scenario.Command, Execute: r.holdReady},
		{ID: "configure", Name: "apply a new AOI revision while the source still has authority", Kind: scenario.AssertionStep, Execute: r.configure},
		{ID: "destination", Name: "commit to the other Worker and verify the retained AOI revision", Kind: scenario.Await, Execute: r.commit},
		{ID: "committed-tiles", Name: "verify destination authority and one logical entity in the committed tiles", Kind: scenario.AssertionStep, Execute: r.committedTiles},
		{ID: "membership", Name: "verify scoped authorization, resync and actual cross-Worker membership", Kind: scenario.AssertionStep, Execute: r.membership},
		{ID: "observer-cleanup", Name: "remove the observer lease and verify its release", Kind: scenario.AssertionStep, Execute: r.remove},
		{ID: "native-events", Name: "verify the native configuration, Enter and lifecycle history", Kind: scenario.AssertionStep, Execute: r.events},
	}
	return run
}

func (r *observerHandoffRun) start(ctx context.Context) error {
	if !r.binaries.hasGateway {
		return fmt.Errorf("%w: managed gatewayd binary", scenario.ErrUnsupported)
	}
	if err := r.startLinked(ctx, false, 1); err != nil {
		return err
	}
	c := r.cluster
	tiles, err := c.west.client.Capabilities(ctx)
	if err != nil {
		return err
	}
	if tiles.WorldID != c.config.World || len(tiles.Spaces) != 1 || tiles.Spaces[0].ID != c.config.Space || tiles.InstanceID == "" {
		return errors.New("the committed tile provider is outside the managed World or Space")
	}
	if err := scenario.Supports([]string{v1.CommittedSpatialTilesQuery, v1.SpatialAuthorityCountsQuery}, tiles.Queries); err != nil {
		return err
	}
	r.tileInstance, r.tileClient = tiles.InstanceID, c.west.client.WithInstance(tiles.InstanceID)
	addresses, err := c.reserveAddresses(2)
	if err != nil {
		return err
	}
	c.gatewayAddr = addresses[0]
	listen := addresses[1]
	server, access, err := transporttls.IssueLoopback(c.dir)
	if err != nil {
		return err
	}
	origin := "https://" + listen
	policy := struct {
		Principals []observerScenarioPrincipal `json:"principals"`
	}{}
	for _, role := range []string{"Operator", "Developer"} {
		entry := observerScenarioPrincipal{ID: "scenario-" + role, Role: role, Worlds: []foundation.WorldID{c.config.World}}
		if role == "Operator" {
			entry.Control = []string{v1.DebugObserverControlAction}
		}
		var token [24]byte
		if _, err := rand.Read(token[:]); err != nil {
			return err
		}
		secret := []byte(hex.EncodeToString(token[:]))
		digest := sha256.Sum256(secret)
		entry.TokenHash = hex.EncodeToString(digest[:])
		tokenFile := filepath.Join(c.dir, entry.ID+".token")
		if err := os.WriteFile(tokenFile, secret, 0600); err != nil {
			return err
		}
		policy.Principals = append(policy.Principals, entry)
		settings := managementhttp.ClientSettings{Origin: origin, TokenFile: tokenFile,
			CAFile: access.CAFile, CertFile: access.CertFile, KeyFile: access.KeyFile}
		client, closeIdle, err := settings.Connect()
		if err != nil {
			return err
		}
		r.connections = append(r.connections, closeIdle)
		if role == "Operator" {
			r.operator = client
		} else {
			r.developer = client
		}
	}
	auth, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	policyFile := filepath.Join(c.dir, "observer-access.json")
	if err := os.WriteFile(policyFile, auth, 0600); err != nil {
		return err
	}
	joinFile := filepath.Join(c.dir, "observer-join")
	if err := os.WriteFile(joinFile, []byte(c.config.ClientToken), 0600); err != nil {
		return err
	}
	c.gateway, err = c.start("gateway", gatewayBin, addresses, "-listen", c.gatewayAddr, "-mesh", c.configPath,
		"-worlds", "http://"+c.west.gameAddr+",http://"+c.east.gameAddr, "-join-token-file", joinFile,
		"-management-listen", listen, "-management-traces", "-management-mode", "production", "-management-cert-file", server.CertFile,
		"-management-key-file", server.KeyFile, "-management-client-ca-file", access.CAFile, "-management-access-file", policyFile,
		"-management-control", "-management-debug-observer-control", "-management-debug-observer-max-extent", "12")
	if err != nil {
		return err
	}
	if err := c.wait(ctx, c.gateway, func(probe context.Context) error {
		return c.checkStatus(probe, "http://"+c.gatewayAddr+"/healthz")
	}); err != nil {
		return err
	}
	caps, err := r.operator.Capabilities(ctx)
	if err != nil {
		return err
	}
	if caps.Mode != "gateway" || caps.Profile != "mmo" || caps.WorldID != c.config.World ||
		len(caps.Spaces) != 1 || caps.Spaces[0].ID != c.config.Space {
		return fmt.Errorf("%w: isolated MMO Gateway scope", scenario.ErrUnsupported)
	}
	if err := scenario.Supports([]string{v1.DebugObserversQuery, v1.DebugObserverEventQuery, v1.DebugObserverControlAction}, slices.Concat(caps.Queries, caps.Control)); err != nil {
		return err
	}
	r.source = caps.NodeID
	r.scope = v1.ControlScope{InstanceID: caps.InstanceID, WorldID: caps.WorldID, SpaceID: c.config.Space}
	kv, err := authoritykv.NewEtcd([]string{"http://" + c.storageAddr}, c.http)
	if err != nil {
		return err
	}
	r.store, err = authority.New(kv, authority.Namespace(c.config.World, c.config.Space))
	return err
}

type observerScenarioPrincipal struct {
	ID        string               `json:"id"`
	Role      string               `json:"role"`
	Worlds    []foundation.WorldID `json:"worlds"`
	TokenHash string               `json:"tokenSha256"`
	Control   []string             `json:"control,omitempty"`
}

func (r *observerHandoffRun) open(ctx context.Context) error {
	c := r.cluster
	var actor mesh.Authority
	start := foundation.Vec2{X: -7}
	if err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v1/spawn", c.config.ClientToken,
		entity.Spec{Kind: mmo.KindNPC, Position: start}, &actor); err != nil {
		return err
	}
	r.entity, r.evidence.EntityID, r.result.BeforeEpoch = actor.Entity, actor.Entity, actor.Epoch
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 2, Hysteresis: 1, MaxEntities: 8, Enabled: true}
	create := v1.DebugObserverCommand{Action: v1.ObserverCreate, RequestID: "managed-handoff", Position: &start, Configuration: &config}
	created, err := r.operator.ManageDebugObserver(ctx, r.scope, create)
	if err != nil {
		return err
	}
	if created.Observer == nil || created.Observer.Revision != 1 || created.Observer.Center != start || created.Observer.Effective != config ||
		!slices.Equal(created.Observer.Membership, []string{strconv.FormatUint(uint64(r.entity), 10)}) {
		return fmt.Errorf("unexpected source Observer baseline: %+v", created.Observer)
	}
	r.observer, r.revision = created.ID, created.Observer.Revision
	return nil
}

func (r *observerHandoffRun) holdReady(ctx context.Context) error {
	c := r.cluster
	r.command = mesh.CommandRequest{ID: "managed-debug-observer-handoff", Command: entity.Command{
		Target: r.entity, Kind: entity.Move, Vector: foundation.Vec2{X: 7},
	}}
	c.ready.armed.Store(true)
	r.move = make(chan error, 1)
	go func() {
		r.move <- mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v2/command", c.config.ClientToken, r.command, nil)
	}()
	select {
	case at := <-c.ready.reached:
		marked := at.UTC()
		r.result.MigrationReadyAt = &marked
	case err := <-r.move:
		return fmt.Errorf("source command ended before durable TargetReady: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	}
	ready, err := r.store.GetActive(ctx, r.entity)
	if err != nil {
		return err
	}
	if ready.Authority.Node != c.west.id || ready.Migration == nil || ready.Migration.Stage != authority.TargetReady {
		return errors.New("durable canonical entity is outside TargetReady")
	}
	r.ready = ready
	return nil
}

func (r *observerHandoffRun) releaseReady() {
	if r.cluster != nil && r.cluster.ready != nil {
		r.release.Do(func() { close(r.cluster.ready.release) })
	}
}

func (r *observerHandoffRun) configure(ctx context.Context) error {
	// A disabled fixed-position Debug Observer can accept configuration even
	// when the source Worker is serializing the held authority transition.
	next := v1.DebugObserverConfiguration{Shape: "rectangle", Width: 6, Height: 4,
		Hysteresis: 1, Offset: foundation.Vec2{X: 14}, MaxEntities: 8}
	if _, err := r.apply(ctx, next, 0); err != nil {
		return err
	}
	current, err := r.store.GetActive(ctx, r.entity)
	if err != nil {
		return err
	}
	before := r.ready
	if current.Migration == nil || current.Migration.ID != before.Migration.ID || current.Migration.Stage != authority.TargetReady ||
		current.Authority != before.Authority || current.Fencing != before.Fencing || current.State.Version != before.State.Version {
		return errors.New("configuration was not accepted within the original held TargetReady revision")
	}
	r.result.MigrationID = current.Migration.ID
	return nil
}

func (r *observerHandoffRun) commit(ctx context.Context) error {
	c := r.cluster
	r.releaseReady()
	select {
	case <-r.move:
		// Verify the actual persisted receipt even if the original client
		// transport did not receive its acknowledgement before timing out.
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := c.wait(ctx, c.east.process, func(probe context.Context) error {
		current, err := r.store.GetActive(probe, r.entity)
		if err != nil {
			return err
		}
		if current.Authority.Node != c.east.id || current.Authority.Epoch != r.result.BeforeEpoch+1 ||
			current.State.ID != r.entity || current.State.Position.X != 7 {
			return errors.New("canonical state has not committed on East")
		}
		receipt, err := c.east.client.Receipt(probe, r.scope.WorldID, r.scope.SpaceID, r.entity, r.command.ID)
		if err != nil {
			return err
		}
		if !receipt.Found || receipt.Outcome != "applied" || receipt.Epoch != current.Authority.Epoch || receipt.Revision == 0 {
			return errors.New("missing authoritative handoff command receipt")
		}
		r.result.AfterEpoch = receipt.Epoch
		r.committed = current
		return nil
	}); err != nil {
		return err
	}
	retained, err := r.developer.DebugObservers(ctx, r.query())
	if err != nil {
		return err
	}
	return r.check(retained.Observer, r.configuration, r.revision, 0)
}

func (r *observerHandoffRun) sourceTiles(ctx context.Context) error {
	source, err := r.store.GetActive(ctx, r.entity)
	if err != nil {
		return err
	}
	if source.Authority.Node != r.cluster.west.id || source.Migration != nil {
		return errors.New("initial entity is outside the source Worker before handoff")
	}
	return r.checkTiles(ctx, source, "source")
}

func (r *observerHandoffRun) committedTiles(ctx context.Context) error {
	return r.checkTiles(ctx, r.committed, "committed")
}

func (r *observerHandoffRun) checkTiles(ctx context.Context, record authority.Record, stage string) error {
	c := r.cluster
	query := v1.TileQuery{World: r.scope.WorldID, Space: r.scope.SpaceID, Level: 1, Width: 2, Height: 2,
		Committed: true, GroupAuthority: true}
	var sample v1.SpatialTilePage
	err := c.wait(ctx, c.west.process, func(probe context.Context) error {
		page, err := r.tileClient.SpatialTiles(probe, query)
		if err != nil {
			return err
		}
		if page.Coverage != v1.TileCoverageComplete || page.Consistency != v1.TileConsistencyCommitted ||
			page.Revision < uint64(record.Revision) || !page.Matches(query, r.tileInstance) ||
			page.LogicalCount != 1 || (r.tileStorage != 0 && page.StorageCluster != r.tileStorage) ||
			!slices.Equal(page.AuthorityCounts, []v1.SpatialAuthorityCount{{NodeID: record.Authority.Node, Count: 1}}) {
			return fmt.Errorf("unexpected committed tile sample: revision=%d logical=%d authority=%v", page.Revision, page.LogicalCount, page.AuthorityCounts)
		}
		for _, tile := range page.Tiles {
			want := uint64(0)
			if tile.Bounds.Owns(record.State.Position) {
				want = 1
			}
			if tile.LogicalCount != want {
				return fmt.Errorf("unexpected committed tile count at (%d,%d): got %d want %d", tile.X, tile.Y, tile.LogicalCount, want)
			}
		}
		sample = page
		return nil
	})
	if err != nil {
		return err
	}
	r.tileStorage = sample.StorageCluster
	r.evidence.Measurements = append(r.evidence.Measurements,
		scenario.Measurement{Name: "spatial.tiles." + stage + ".revision", Value: strconv.FormatUint(sample.Revision, 10), Unit: "revision", Source: "worker.management"},
		scenario.Measurement{Name: "spatial.tiles." + stage + ".authority", Value: string(record.Authority.Node), Unit: "worker", Source: "worker.management"},
	)
	return nil
}

func (r *observerHandoffRun) membership(ctx context.Context) error {
	enabled := r.configuration
	enabled.Enabled = true
	attempt := v1.DebugObserverCommand{ID: r.observer, Action: v1.ObserverConfigure, ExpectedRevision: r.revision, Configuration: &enabled}
	if _, err := r.developer.ManageDebugObserver(ctx, r.scope, attempt); !errors.Is(err, v1.ErrForbidden) {
		return fmt.Errorf("incorrect response to developer control attempt: %v", err)
	}
	if _, err := r.apply(ctx, enabled, 1); err != nil {
		return err
	}
	fresh := v1.DebugObserverCommand{ID: r.observer, Action: v1.ObserverResync}
	resynced, err := r.operator.ManageDebugObserver(ctx, r.scope, fresh)
	if err != nil {
		return err
	}
	if err := r.check(resynced.Observer, enabled, r.revision, 1); err != nil {
		return err
	}
	r.evidence.Measurements = append(r.evidence.Measurements,
		scenario.Measurement{Name: "observer.configuration.revision", Value: strconv.FormatUint(r.revision, 10), Unit: "revision", Source: "gateway.management"},
		scenario.Measurement{Name: "observer.membership.logical", Value: strconv.Itoa(len(resynced.Observer.Membership)), Unit: "entity", Source: "gateway.management"},
		scenario.Measurement{Name: "authority.handoff.epoch", Value: strconv.FormatUint(uint64(r.result.AfterEpoch), 10), Unit: "epoch", Source: "worker.receipt"},
	)
	return nil
}

func (r *observerHandoffRun) query() v1.DebugObserverQuery {
	return v1.DebugObserverQuery{World: r.scope.WorldID, Space: r.scope.SpaceID, Observer: r.observer}
}

func (r *observerHandoffRun) apply(ctx context.Context, config v1.DebugObserverConfiguration, count int) (v1.DebugObserverReceipt, error) {
	command := v1.DebugObserverCommand{ID: r.observer, Action: v1.ObserverConfigure, ExpectedRevision: r.revision, Configuration: &config}
	applied, err := r.operator.ManageDebugObserver(ctx, r.scope, command)
	if err != nil {
		return applied, err
	}
	if err := r.check(applied.Observer, config, r.revision+1, count); err != nil {
		return applied, err
	}
	r.revision, r.configuration = applied.Observer.Revision, applied.Observer.Effective
	return applied, nil
}

func (r *observerHandoffRun) check(observer *v1.DebugObserver, config v1.DebugObserverConfiguration, revision uint64, count int) error {
	if observer == nil || observer.ID != r.observer || observer.Revision != revision || observer.Effective != config ||
		observer.Center.X != 7 || len(observer.Membership) != count ||
		count != 0 && observer.Membership[0] != strconv.FormatUint(uint64(r.entity), 10) {
		return fmt.Errorf("unexpected Runtime Observer at revision %d: %+v", revision, observer)
	}
	return nil
}

func (r *observerHandoffRun) remove(ctx context.Context) error {
	if _, err := r.operator.ManageDebugObserver(ctx, r.scope, v1.DebugObserverCommand{
		ID: r.observer, Action: v1.ObserverRemove, ExpectedRevision: r.revision,
	}); err != nil {
		return err
	}
	if _, err := r.developer.DebugObservers(ctx, r.query()); !errors.Is(err, v1.ErrNotFound) {
		return fmt.Errorf("removed Observer can still be accessed: %v", err)
	}
	return nil
}

func (r *observerHandoffRun) events(ctx context.Context) error {
	query := v1.EventQuery{World: r.scope.WorldID, Space: r.scope.SpaceID, Worker: r.source, DebugObserverID: r.observer}
	page, err := r.developer.Events(ctx, query)
	if err != nil {
		return err
	}
	if page.More || len(page.Gap) != 0 || page.SourceID != string(r.source) {
		return errors.New("incomplete scoped Gateway Observer event page")
	}
	var configured v1.Event
	var entered, resynced, removed bool
	for _, event := range page.Events {
		if event.EventOrigin != v1.NativeRuntimeEvent || event.WorkerID != r.source {
			return errors.New("non-native or wrong-source event in scoped Observer history")
		}
		payload, _ := event.Payload.(map[string]any)
		switch event.Type {
		case runtimeevents.ObserverConfigurationChanged:
			if payload["configurationRevision"] == "3" {
				configured = event
			}
		case runtimeevents.AOIEntered:
			if event.EntityID == r.entity && configured.TraceID != "" && event.TraceID == configured.TraceID && payload["reset"] != true {
				entered = true
			}
		case runtimeevents.ObserverResynced:
			resynced = true
		case runtimeevents.ObserverClosed:
			removed = true
		}
	}
	if !entered || !resynced || !removed {
		return fmt.Errorf("native Gateway evidence is incomplete: entered=%t resynced=%t removed=%t", entered, resynced, removed)
	}
	trace, err := r.developer.Trace(ctx, v1.TraceQuery{
		World: r.scope.WorldID, Space: r.scope.SpaceID, Source: r.source, TraceID: configured.TraceID,
	})
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
		return span.ID == configured.SpanID && span.Name == "gateway.debug_observer.control"
	}) {
		return errors.New("missing matched Gateway Observer configuration span")
	}
	r.evidence.Events, r.evidence.Traces = page.Events, []v1.TraceReport{trace}
	return nil
}
