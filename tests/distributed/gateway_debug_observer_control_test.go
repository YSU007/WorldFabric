package distributed_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	"distributed_world_engine/management/observationarchive"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestGatewayControlsActualCrossWorkerDebugObserversOverMutualTLS(t *testing.T) {
	c := startAuthorityCluster(t)
	cert, key, ca, clientCert, clientKey, tlsIdentity := testtls.Issue(t)
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(c.work, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	var principals []map[string]any
	credentials := make(map[string]string)
	for _, entry := range []struct{ name, role, world, grant string }{
		{"operator", "Operator", string(c.config.World), v1.DebugObserverControlAction},
		{"player-operator", "Operator", string(c.config.World), v1.PlayerObserverControlAction},
		{"developer", "Developer", string(c.config.World), ""},
		{"density-reader", "Developer", string(c.config.World), ""},
		{"viewer", "Viewer", string(c.config.World), ""},
		{"other-world", "Operator", "other", v1.DebugObserverControlAction},
	} {
		value := []byte("fixture-gateway-debug-observer-" + entry.name)
		digest := sha256.Sum256(value)
		principal := map[string]any{"id": entry.name, "role": entry.role, "worlds": []string{entry.world}, "tokenSha256": hex.EncodeToString(digest[:])}
		if entry.grant != "" {
			principal["control"] = []string{entry.grant}
		}
		principals = append(principals, principal)
		credentials[entry.name] = write(entry.name+".token", value)
	}
	policy, err := json.Marshal(map[string]any{"principals": principals})
	if err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 3)
	browserE2E := os.Getenv("WF_STUDIO_MESH_DEBUG_BROWSER") == "1"
	policyFile := write("debug-gateway-policy.json", policy)
	if browserE2E {
		c.westProcess.stop()
		c.westProcess = c.startWorkerAtStore("west-secure-debug-inspection", "west", c.store,
			"-management-listen", address[2], "-management-mode", "production", "-management-cert-file", cert,
			"-management-key-file", key, "-management-client-ca-file", ca, "-management-access-file", policyFile)
	}
	const name = "debug-observer-gateway"
	const token = "fixture-debug-observer-game-join"
	gameURL, managerURL := "http://"+address[0], "https://"+address[1]
	process := startService(t, c.work, name, buildGateway(t, c), "-listen", address[0], "-mesh", c.configPath, "-worlds", c.west,
		"-join-token", token, "-management-id", name, "-management-listen", address[1], "-management-traces",
		"-management-mode", "production", "-management-cert-file", cert, "-management-key-file", key, "-management-client-ca-file", ca,
		"-management-access-file", policyFile, "-management-control", "-management-debug-observer-control",
		"-management-debug-observer-max-extent", "16", "-management-player-observer-control", "-management-player-observer-max-outer-radius", "24")
	waitHealthy(t, c.ctx, name, c.client, gameURL, process)
	connect := func(role string) *v1.Client {
		t.Helper()
		client, cleanup, err := (managementhttp.ClientSettings{Origin: managerURL, CAFile: ca, CertFile: clientCert,
			KeyFile: clientKey, TokenFile: credentials[role]}).Connect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cleanup)
		return client
	}
	operator, viewer, developer := connect("operator"), connect("viewer"), connect("developer")
	densityReader := connect("density-reader")
	caps, err := operator.Capabilities(c.ctx)
	if err != nil || !slices.Equal(caps.Control, []string{v1.DebugObserverControlAction}) ||
		!slices.Contains(caps.Queries, v1.DebugObserverComparisonQuery) || !slices.Contains(caps.Queries, v1.DebugObserverDensityQuery) ||
		!caps.Spaces[0].DebugObservers {
		t.Fatalf("production operator Debug Observer capability: %+v %v", caps, err)
	}
	limited, err := viewer.Capabilities(c.ctx)
	if err != nil || len(limited.Control) != 0 || slices.Contains(limited.Queries, v1.DebugObserversQuery) ||
		slices.Contains(limited.Queries, v1.DebugObserverDensityQuery) {
		t.Fatalf("production viewer Debug Observer capability: %+v %v", limited, err)
	}
	scope := v1.ControlScope{InstanceID: caps.InstanceID, WorldID: c.config.World, SpaceID: c.config.Space}
	for _, metric := range []string{v1.DebugObserversOpenMetric, v1.DebugObserverUpdatesMetric, v1.DebugObserverRejectionsMetric} {
		if !slices.Contains(caps.Diagnostics, metric) || slices.Contains(limited.Diagnostics, metric) {
			t.Fatalf("diagnostic capability is missing or visible to a Viewer: %s", metric)
		}
	}
	assertGatewayDebugObserverMetrics(c, developer, scope, name, "0", "0", "0")
	if _, err := viewer.Diagnostics(c.ctx, scope.WorldID, scope.SpaceID); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer can read Gateway Observer metrics: %v", err)
	}
	target := c.spawn(c.west, mmo.KindNPC, -1)
	distant := c.spawn(c.east, mmo.KindNPC, 11)
	var player gateway.JoinResponse
	if err := mesh.Call(c.ctx, c.client, gameURL, "/v1/join", token, profile.JoinRequest{Name: "debug-isolation", Position: foundation.Vec2{X: -3}}, &player); err != nil {
		t.Fatal(err)
	}
	playerBefore, err := operator.PlayerObserver(c.ctx, scope.WorldID, scope.SpaceID, player.Entity)
	if err != nil {
		t.Fatal(err)
	}
	query := v1.DebugObserverQuery{World: scope.WorldID, Space: scope.SpaceID}
	densityQuery := query
	densityQuery.Density = true
	assertDensity := func(west, east uint64) v1.DebugObserverDensity {
		t.Helper()
		result, err := densityReader.WithInstance(scope.InstanceID).DebugObservers(c.ctx, densityQuery)
		if err != nil || result.Density == nil || result.Density.Total != west+east || result.Density.Unassigned != 0 ||
			!slices.Equal(result.Density.Cells, []v1.DebugObserverCellDensity{{Cell: "east", Count: east}, {Cell: "west", Count: west}}) {
			t.Fatalf("actual Gateway projection density, expected %d west and %d east: %+v (%v)", west, east, result.Density, err)
		}
		return *result.Density
	}
	assertDensity(0, 0)
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 4, Hysteresis: 2, MaxEntities: 8, Enabled: true}
	create := v1.DebugObserverCommand{Action: v1.ObserverCreate, RequestID: "scope-test-west", Target: target.Entity, Configuration: &config}
	otherWorld := connect("other-world")
	for _, client := range []*v1.Client{viewer, developer, otherWorld} {
		if _, err := client.ManageDebugObserver(c.ctx, scope, create); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("debug write passed without its scoped grant: %v", err)
		}
	}
	wrong := scope
	wrong.InstanceID = "different-incarnation"
	if _, err := operator.ManageDebugObserver(c.ctx, wrong, create); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("debug write passed with a mismatched process: %v", err)
	}
	for _, client := range []*v1.Client{viewer, otherWorld} {
		if _, err := client.DebugObservers(c.ctx, query); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("debug membership passed without diagnostics scope: %v", err)
		}
		if _, err := client.DebugObservers(c.ctx, densityQuery); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("debug density passed without diagnostics scope: %v", err)
		}
	}
	var first v1.DebugObserverReceipt
	waitFor(t, c.ctx, "Management creates the real scoped cross-Worker projection", func(ctx context.Context) error {
		var err error
		first, err = operator.ManageDebugObserver(ctx, scope, create)
		return err
	})
	distantID := strconv.FormatUint(uint64(distant.Entity), 10)
	if first.ID == 0 || first.Observer == nil || first.Observer.Revision != 1 ||
		first.Observer.Diagnostics.MemberSource != v1.DebugObserverMeshPublicEntities || first.Observer.LeaseExpiresAt.IsZero() ||
		slices.Contains(first.Observer.Membership, distantID) {
		t.Fatalf("initial retained Runtime Debug Observer: %+v", first)
	}
	again, err := operator.ManageDebugObserver(c.ctx, scope, create)
	if err != nil || again.ID != first.ID || !again.Observer.LeaseExpiresAt.Equal(first.Observer.LeaseExpiresAt) {
		t.Fatalf("create retry changed the lease: %+v %v", again, err)
	}
	secondRequest := create
	secondRequest.RequestID, secondRequest.Target = "scope-test-east", distant.Entity
	second, err := operator.ManageDebugObserver(c.ctx, scope, secondRequest)
	if err != nil || second.ID == first.ID || !slices.Contains(second.Observer.Membership, distantID) {
		t.Fatalf("independent eastern observation: %+v %v", second, err)
	}
	initialDensity := assertDensity(1, 1)
	eastRegion := foundation.Bounds{Min: foundation.Vec2{X: 0, Y: -4}, Max: foundation.Vec2{X: 12, Y: 4}}
	regionalQuery := densityQuery
	regionalQuery.Region = &eastRegion
	assertRegion := func(expected, outside uint64) {
		t.Helper()
		report, err := densityReader.DebugObservers(c.ctx, regionalQuery)
		if err != nil || report.Density == nil || report.Density.Region == nil || report.Density.Region.Bounds != eastRegion ||
			report.Density.Total != expected || report.Density.Region.Outside != outside {
			t.Fatalf("Gateway retained Debug center region expected %d in and %d out: %+v (%v)", expected, outside, report.Density, err)
		}
	}
	assertRegion(1, 1)

	if !initialDensity.OldestSampleAt.Equal(first.Observer.SampledAt) || !initialDensity.NewestSampleAt.Equal(second.Observer.SampledAt) {
		t.Fatalf("Gateway lost the real sample times: %+v", initialDensity)
	}
	query.Target = target.Entity
	list, err := developer.DebugObservers(c.ctx, query)
	if err != nil || !slices.Equal(list.IDs, []string{strconv.FormatUint(first.ID, 10)}) {
		t.Fatalf("diagnostic target lookup: %+v %v", list, err)
	}
	query.Target = 0
	query.Compare = []uint64{first.ID, second.ID}
	compare, err := developer.DebugObservers(c.ctx, query)
	if err != nil || len(compare.Comparison.SharedMembers) != 0 || !slices.Contains(compare.Comparison.Rows[1].Difference, distantID) {
		t.Fatalf("cross-Worker retained sample comparison: %+v %v", compare, err)
	}

	wide := config
	wide.Shape, wide.Radius, wide.Width, wide.Height = "rectangle", 0, 28, 4
	change := v1.DebugObserverCommand{Action: v1.ObserverConfigure, ID: first.ID, ExpectedRevision: 1, Configuration: &wide}
	wide.Width = 32
	if _, err := operator.ManageDebugObserver(c.ctx, scope, change); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("excessive Mesh Debug Observer window accepted: %v", err)
	}
	wide.Width = 28
	encoded, err := json.Marshal(change)
	if err != nil {
		t.Fatal(err)
	}
	cli := exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "observers", "configure",
		"-runtime", managerURL, "-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey, "-token-file", credentials["operator"],
		"-world", string(scope.WorldID), "-space", string(scope.SpaceID), "-instance", scope.InstanceID, "-request", write("debug-change.json", encoded))
	cli.Dir = "../.."
	output, err := cli.CombinedOutput()
	var updated v1.DebugObserverReceipt
	if err != nil || json.Unmarshal(output, &updated) != nil || updated.Observer == nil || updated.Observer.Revision != 2 ||
		updated.Observer.Effective.Shape != "rectangle" || !slices.Contains(updated.Entered, distantID) ||
		updated.Observer.Diagnostics == nil || updated.Observer.Diagnostics.MembershipReconciliationNs <= 0 ||
		updated.Observer.Diagnostics.MembershipReconciliationNs > updated.Observer.Diagnostics.SamplingDurationNs {
		t.Fatalf("wfctl did not reconcile actual remote membership: %v %s", err, output)
	}
	if _, err := operator.ManageDebugObserver(c.ctx, scope, change); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("stale observer update was accepted: %v", err)
	}
	compare, err = developer.DebugObservers(c.ctx, query)
	if err != nil || !slices.Contains(compare.Comparison.SharedMembers, distantID) {
		t.Fatalf("delta did not reach retained comparisons: %+v %v", compare, err)
	}

	moved := c.awaitCommand(c.west, moveRequest("management-debug-migrate-anchor", target.Entity, 3))
	requireAuthority(t, moved, target.Entity, "east", target.Epoch+1)
	resync := v1.DebugObserverCommand{Action: v1.ObserverResync, ID: first.ID}
	waitFor(t, c.ctx, "authorized Debug Observer re-samples after actual anchor handoff", func(ctx context.Context) error {
		result, err := operator.ManageDebugObserver(ctx, scope, resync)
		if err != nil {
			return err
		}
		if result.Observer.Center.X != 3 || result.Observer.Revision != 2 || !slices.Contains(result.Observer.Membership, distantID) {
			return fmt.Errorf("management observer did not follow its authority: %+v", result.Observer)
		}
		return nil
	})
	movedDensity := assertDensity(0, 2)
	assertRegion(2, 0)

	if !movedDensity.NewestSampleAt.After(initialDensity.NewestSampleAt) || movedDensity.TopologyVersion != initialDensity.TopologyVersion {
		t.Fatalf("retained centers did not refresh after actual handoff: %+v", movedDensity)
	}
	densityCLI := exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "observers", "density",
		"-runtime", managerURL, "-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey,
		"-token-file", credentials["density-reader"], "-world", string(scope.WorldID), "-space", string(scope.SpaceID))
	densityCLI.Dir = "../.."
	densityBytes, err := densityCLI.CombinedOutput()
	var reported v1.DebugObserverResult
	if err != nil || json.Unmarshal(densityBytes, &reported) != nil || reported.Density == nil ||
		!slices.Equal(reported.Density.Cells, movedDensity.Cells) {
		t.Fatalf("wfctl could not read the actual Gateway counts: %v %s", err, densityBytes)
	}
	playerAfter, err := operator.PlayerObserver(c.ctx, scope.WorldID, scope.SpaceID, player.Entity)
	if err != nil || playerBefore.Configuration.Revision != playerAfter.Configuration.Revision || playerBefore.Configuration.Effective != playerAfter.Configuration.Effective {
		t.Fatalf("Debug Observer write affected a real player configuration: %+v %+v %v", playerBefore, playerAfter, err)
	}
	events := assertGatewayDebugObserverEvents(c, developer.WithInstance(scope.InstanceID), viewer, scope, name, first.ID, distant.Entity)
	assertGatewayDebugObserverMetrics(c, developer, scope, name, "2", "1", "2")

	if browserE2E {
		var initialPlayerFrame gateway.ObserveResponse
		waitFor(t, c.ctx, "real player observation becomes available to Gateway Management", func(ctx context.Context) error {
			return mesh.Call(ctx, c.client, gameURL, "/v1/observe", player.Token, gateway.ObserveRequest{Resync: true}, &initialPlayerFrame)
		})
		if initialPlayerFrame.Reliable == nil {
			t.Fatal("the first real player observation did not contain a reliable baseline")
		}
		ack := initialPlayerFrame.Reliable.Sequence
		observe := func(ctx context.Context) error {
			var next gateway.ObserveResponse
			err := mesh.Call(ctx, c.client, gameURL, "/v1/observe", player.Token, gateway.ObserveRequest{Ack: ack}, &next)
			if err == nil && next.Reliable != nil {
				ack = next.Reliable.Sequence
			}
			return err
		}
		workerRead := managementhttp.ClientSettings{Origin: "https://" + address[2], CAFile: ca, CertFile: clientCert,
			KeyFile: clientKey, TokenFile: credentials["developer"]}
		gatewayRead := workerRead
		gatewayRead.Origin = managerURL
		otherGateway, otherSource := startObserverDensityGateway(c, workerRead, credentials["operator"], policyFile, cert, key, ca, token, first.ID)
		runProductionDebugObserverBrowser(c, cert, key, tlsIdentity, workerRead, gatewayRead, otherGateway, otherSource,
			credentials["operator"], credentials["player-operator"], scope, name, first.ID, second.ID, distant.Entity, player.Entity, observe)
	}

	events.After = eventsCursor(developer.WithInstance(scope.InstanceID), c, events)
	remove := v1.DebugObserverCommand{Action: v1.ObserverRemove, ID: first.ID, ExpectedRevision: 2}
	if _, err := operator.ManageDebugObserver(c.ctx, scope, remove); err != nil {
		t.Fatal(err)
	}
	assertDensity(0, 1)
	events.Type = runtimeevents.ObserverClosed
	var closed v1.EventPage
	stopWatch := errors.New("closed event observed")
	watchContext, cancelWatch := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancelWatch()
	if err := developer.WatchEvents(watchContext, events, func(page v1.EventPage) error {
		if len(page.Events) == 0 {
			return nil
		}
		closed = page
		return stopWatch
	}); !errors.Is(err, stopWatch) || len(closed.Events) != 1 || closed.Events[0].Type != runtimeevents.ObserverClosed {
		t.Fatalf("native closure was not resumable: %+v %v", closed, err)
	}

	if browserE2E {
		assertGatewayDebugObserverMetrics(c, developer, scope, name, "1", "2", "2")
	} else {
		assertGatewayDebugObserverMetrics(c, developer, scope, name, "1", "1", "2")
	}
	query.Compare, query.Observer = nil, first.ID
	if _, err := developer.DebugObservers(c.ctx, query); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("removed lease remained readable: %v", err)
	}
	logPath := filepath.Join(c.work, name+".log")
	waitFor(t, c.ctx, "authenticated control audit record", func(context.Context) error {
		body, err := os.ReadFile(logPath)
		if err != nil {
			return err
		}
		if !strings.Contains(string(body), "operator") || !strings.Contains(string(body), "configure") {
			return fmt.Errorf("expected actual configure audit entry")
		}
		return nil
	})
	assertGatewayPeriodicDebugObserver(c, operator, developer, scope, name, moved)
	assertGatewayDebugConfigurationDuringReady(c, operator, developer, scope)
	t.Log("mTLS, exact scope, temporary independent leases, actual remote Enter and periodic Leave, wfctl, handoff Resync, comparison and cleanup")
}

func assertGatewayDebugConfigurationDuringReady(c *authorityCluster, operator, developer *v1.Client, scope v1.ControlScope) {
	t := c.t
	t.Helper()
	anchor := c.spawn(c.west, mmo.KindNPC, -7)
	initial := v1.DebugObserverConfiguration{Shape: "circle", Radius: 2, Hysteresis: 1, MaxEntities: 8, Enabled: true}
	position := foundation.Vec2{X: -7}
	created, err := operator.ManageDebugObserver(c.ctx, scope, v1.DebugObserverCommand{
		Action: v1.ObserverCreate, RequestID: "configure-during-target-ready", Position: &position, Configuration: &initial,
	})
	if err != nil || created.Observer == nil || created.Observer.Center.X != -7 {
		t.Fatalf("could not anchor Diagnostic Observer before transfer: %+v %v", created.Observer, err)
	}
	gate := &readyGate{reached: make(chan struct{}), release: make(chan struct{})}
	c.eastProxy.holdNextReady.Store(gate)
	defer func() {
		select {
		case <-gate.release:
		default:
			close(gate.release)
		}
	}()
	command := moveRequest("debug-configuration-in-target-ready", anchor.Entity, 7)
	move := make(chan error, 1)
	go func() {
		_, err := c.command(c.ctx, c.west, command)
		move <- err
	}()
	select {
	case <-gate.reached:
	case <-time.After(5 * time.Second):
		t.Fatal("observed entity did not reach true TargetReady")
	}
	store := geometryAuthorityStore(c)
	ready, err := store.GetActive(c.ctx, anchor.Entity)
	if err != nil || ready.Authority.Node != anchor.Node || ready.Migration == nil || ready.Migration.Stage != authority.TargetReady {
		t.Fatalf("Debug Observer did not start in the real Ready stage: %+v %v", ready, err)
	}
	// Disable a fixed diagnostic region while the source serializes the
	// handoff. Its accepted shape can be changed without reading the
	// temporarily busy simulation. Enabling it later queries real members.
	next := v1.DebugObserverConfiguration{Shape: "rectangle", Width: 6, Height: 4, Hysteresis: 1,
		Offset: foundation.Vec2{X: 14}, MaxEntities: 8}
	changed, err := operator.ManageDebugObserver(c.ctx, scope, v1.DebugObserverCommand{
		Action: v1.ObserverConfigure, ID: created.ID, ExpectedRevision: 1, Configuration: &next,
	})
	if err != nil || changed.Observer == nil || changed.Observer.Revision != 2 || changed.Observer.Effective != next ||
		changed.Observer.Center.X != 7 || len(changed.Observer.Membership) != 0 {
		t.Fatalf("invalid actual Debug configuration while source remains authoritative: %+v %v", changed.Observer, err)
	}
	stillReady, err := store.GetActive(c.ctx, anchor.Entity)
	if err != nil || stillReady.Migration == nil || stillReady.Migration.ID != ready.Migration.ID ||
		stillReady.Migration.Stage != authority.TargetReady || stillReady.Authority != ready.Authority ||
		stillReady.Fencing != ready.Fencing || stillReady.State.Version != ready.State.Version {
		t.Fatalf("configuration did not happen within held phase: before %+v after %+v %v", ready, stillReady, err)
	}
	close(gate.release)
	select {
	case <-move:
	case <-c.ctx.Done():
		t.Fatal(c.ctx.Err())
	}
	moved := c.awaitCommand(c.west, command)
	requireAuthority(t, moved, anchor.Entity, "east", anchor.Epoch+1)
	query := v1.DebugObserverQuery{World: scope.WorldID, Space: scope.SpaceID, Observer: created.ID}
	waitFor(t, c.ctx, "Gateway diagnostic retains and enables the accepted geometry after actual commit", func(ctx context.Context) error {
		result, err := developer.DebugObservers(ctx, query)
		if err != nil {
			return err
		}
		if o := result.Observer; o == nil || o.Revision != 2 || o.Effective != next || o.Center.X != 7 || len(o.Membership) != 0 {
			return fmt.Errorf("retained sample at canonical new authority: %+v", result.Observer)
		}
		return nil
	})
	next.Enabled = true
	enabled, err := operator.ManageDebugObserver(c.ctx, scope, v1.DebugObserverCommand{
		Action: v1.ObserverConfigure, ID: created.ID, ExpectedRevision: 2, Configuration: &next,
	})
	if err != nil || enabled.Observer == nil || enabled.Observer.Revision != 3 ||
		!slices.Contains(enabled.Observer.Membership, strconv.FormatUint(uint64(anchor.Entity), 10)) {
		t.Fatalf("enabled rectangle did not include the actual committed entity: %+v %v", enabled.Observer, err)
	}
	if _, err := operator.ManageDebugObserver(c.ctx, scope, v1.DebugObserverCommand{
		Action: v1.ObserverRemove, ID: created.ID, ExpectedRevision: 3,
	}); err != nil {
		t.Fatal(err)
	}
	t.Log("real TargetReady accepted scoped AOI revision, then Commit preserved it across the Worker boundary")
}

func assertGatewayPeriodicDebugObserver(c *authorityCluster, operator, developer *v1.Client,
	scope v1.ControlScope, source string, target mesh.Authority,
) {
	t := c.t
	t.Helper()
	position := foundation.Vec2{X: 3}
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 2, MaxEntities: 8, Enabled: true, UpdateIntervalMS: 250}
	create := v1.DebugObserverCommand{Action: v1.ObserverCreate, RequestID: "periodic-gateway", Position: &position, Configuration: &config}
	created, err := operator.ManageDebugObserver(c.ctx, scope, create)
	targetID := strconv.FormatUint(uint64(target.Entity), 10)
	if err != nil || created.Observer == nil || created.Observer.Effective.UpdateIntervalMS != 250 ||
		!slices.Contains(created.Observer.Membership, targetID) {
		t.Fatalf("periodic Gateway Observer did not begin with the Runtime member: %+v %v", created.Observer, err)
	}
	caps, err := developer.Capabilities(c.ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.DebugObserverPeriodicQuery) {
		t.Fatalf("authorized periodic observer capability: %+v %v", caps.Queries, err)
	}
	eventClient := developer.WithInstance(scope.InstanceID)
	eventQuery := v1.EventQuery{World: scope.WorldID, Space: scope.SpaceID, Worker: foundation.NodeID(source), DebugObserverID: created.ID}
	eventQuery.After = eventsCursor(eventClient, c, eventQuery)
	moved := c.awaitCommand(c.east, moveRequest("management-debug-periodic-handoff", target.Entity, -5))
	requireAuthority(t, moved, target.Entity, "west", target.Epoch+1)
	read := v1.DebugObserverQuery{World: scope.WorldID, Space: scope.SpaceID, Observer: created.ID}
	waitFor(t, c.ctx, "periodic scoped observer detects actual Leave across Workers", func(ctx context.Context) error {
		result, err := developer.DebugObservers(ctx, read)
		if err != nil {
			return err
		}
		entry := result.Observer
		if entry == nil || !entry.SampledAt.After(created.Observer.SampledAt) || entry.Revision != 1 ||
			slices.Contains(entry.Membership, targetID) {
			return fmt.Errorf("latest periodic sample has not reconciled membership: %+v", entry)
		}
		page, err := eventClient.Events(ctx, eventQuery)
		if err != nil {
			return err
		}
		for _, event := range page.Events {
			if event.Type == runtimeevents.ObserverResynced {
				return fmt.Errorf("periodic scope included unexpected explicit resync")
			}
			if event.Type == runtimeevents.AOILeft && event.EntityID == target.Entity && event.EventOrigin == v1.NativeRuntimeEvent {
				return nil
			}
		}
		return fmt.Errorf("periodic member leave not yet published")
	})
	config.Enabled = false
	configure := v1.DebugObserverCommand{Action: v1.ObserverConfigure, ID: created.ID, ExpectedRevision: 1, Configuration: &config}
	disabled, err := operator.ManageDebugObserver(c.ctx, scope, configure)
	if err != nil || disabled.Observer == nil || disabled.Observer.Effective.Enabled || len(disabled.Observer.Membership) != 0 {
		t.Fatalf("disabling periodic Gateway observer retained members: %+v %v", disabled.Observer, err)
	}
	page, err := eventClient.Events(c.ctx, eventQuery)
	if err != nil || !slices.ContainsFunc(page.Events, func(event v1.Event) bool {
		payload, _ := event.Payload.(map[string]any)
		effective, _ := payload["effectiveConfiguration"].(map[string]any)
		return event.Type == runtimeevents.ObserverConfigurationChanged && effective["updateIntervalMs"] == float64(250)
	}) {
		t.Fatalf("periodic configuration missing from native history: %+v %v", page.Events, err)
	}
	time.Sleep(600 * time.Millisecond)
	retained, err := developer.DebugObservers(c.ctx, read)
	if err != nil || retained.Observer == nil || !retained.Observer.SampledAt.Equal(disabled.Observer.SampledAt) {
		t.Fatalf("disabled periodic observer still runs: %+v %v", retained.Observer, err)
	}
	if _, err = operator.ManageDebugObserver(c.ctx, scope, v1.DebugObserverCommand{Action: v1.ObserverRemove,
		ID: created.ID, ExpectedRevision: 2}); err != nil {
		t.Fatal(err)
	}
}

func assertGatewayDebugObserverMetrics(c *authorityCluster, client *v1.Client, scope v1.ControlScope, source, open, updates, rejected string) {
	t := c.t
	t.Helper()
	metrics, err := client.Diagnostics(c.ctx, scope.WorldID, scope.SpaceID)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct{ name, value, kind, unit string }{
		{v1.DebugObserversOpenMetric, open, "gauge", "observer"},
		{v1.DebugObserverUpdatesMetric, updates, "counter", "operation"},
		{v1.DebugObserverRejectionsMetric, rejected, "counter", "operation"},
	} {
		index := slices.IndexFunc(metrics, func(metric v1.Metric) bool { return metric.Name == want.name })
		if index < 0 {
			t.Fatalf("missing actual %s sample in %+v", want.name, metrics)
		}
		got := metrics[index]
		if got.Value != want.value || got.Type != want.kind || got.Unit != want.unit || got.Scope != source ||
			got.InstanceID != scope.InstanceID || got.Source != "gateway.debug_observer" || got.SampledAt.IsZero() {
			t.Fatalf("unexpected actual Debug Observer metric: %+v, want %+v", got, want)
		}
	}
}

func eventsCursor(client *v1.Client, c *authorityCluster, query v1.EventQuery) v1.EventCursor {
	c.t.Helper()
	page, err := client.Events(c.ctx, query)
	if err != nil || page.Next.Generation == "" || page.Next.Sequence == 0 || page.More || len(page.Gap) != 0 {
		c.t.Fatalf("usable native Debug Observer resume cursor: %+v %v", page, err)
	}
	return page.Next
}

func assertGatewayDebugObserverEvents(c *authorityCluster, developer, viewer *v1.Client,
	scope v1.ControlScope, source string, observer uint64, distant foundation.EntityID,
) v1.EventQuery {
	t := c.t
	t.Helper()
	query := v1.EventQuery{World: scope.WorldID, Space: scope.SpaceID, Worker: foundation.NodeID(source), DebugObserverID: observer}
	page, err := developer.Events(c.ctx, query)
	if err != nil || page.SourceID != source || len(page.Next.Generation) != 32 || page.Next.Generation == scope.InstanceID || len(page.Gap) != 0 {
		t.Fatalf("native Debug Observer journal not readable: %+v %v", page, err)
	}
	if _, err := viewer.Events(c.ctx, query); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer received protected native Debug history: %v", err)
	}
	unscoped := query
	unscoped.DebugObserverID = 0
	if public, err := viewer.Events(c.ctx, unscoped); err != nil || slices.ContainsFunc(public.Events, func(event v1.Event) bool {
		payload, _ := event.Payload.(map[string]any)
		return payload["scope"] == "debug"
	}) {
		t.Fatalf("native Mesh Debug events leaked into the unscoped timeline: %v %v", public.Events, err)
	}
	var accepted, entered v1.Event
	rejectedOperations := map[string]bool{}
	kinds := map[string]int{}
	for _, event := range page.Events {
		payload, _ := event.Payload.(map[string]any)
		if payload["observerId"] != strconv.FormatUint(observer, 10) || event.EventOrigin != v1.NativeRuntimeEvent || event.WorkerID != foundation.NodeID(source) {
			t.Fatalf("event did not carry actual scoped source identity: %+v", event)
		}
		kinds[event.Type]++
		switch event.Type {
		case runtimeevents.ObserverConfigurationChanged:
			accepted = event
			previous, _ := payload["previousConfiguration"].(map[string]any)
			current, _ := payload["effectiveConfiguration"].(map[string]any)
			if previous["shape"] != "circle" || current["shape"] != "rectangle" || payload["configurationRevision"] != "2" {
				t.Fatalf("native configuration history lost its actual transition: %+v", payload)
			}
		case runtimeevents.ObserverConfigurationRejected:
			if !strings.HasPrefix(event.OperationID, "observer-") || rejectedOperations[event.OperationID] {
				t.Fatalf("invalid or duplicate rejected attempt: %+v", event)
			}
			rejectedOperations[event.OperationID] = true
		case runtimeevents.AOIEntered:
			if event.EntityID == distant && payload["reset"] != true {
				entered = event
			}
		case runtimeevents.ObserverMembershipChanged:
			if payload["entered"].(float64) < 1 && payload["left"].(float64) < 1 {
				t.Fatalf("membership transition did not reflect actual set changes: %+v", payload)
			}
		}
	}
	if kinds[runtimeevents.ObserverCreated] != 1 || kinds[runtimeevents.ObserverConfigurationChanged] != 1 ||
		kinds[runtimeevents.ObserverConfigurationRejected] != 2 || kinds[runtimeevents.ObserverResynced] < 1 ||
		kinds[runtimeevents.ObserverMembershipChanged] < 1 || accepted.TraceID == "" || accepted.TraceID != entered.TraceID ||
		accepted.SpanID != entered.SpanID || accepted.CorrelationID != accepted.TraceID || accepted.CorrelationID != entered.CorrelationID ||
		!strings.HasPrefix(accepted.OperationID, "observer-") || accepted.OperationID != entered.OperationID || rejectedOperations[accepted.OperationID] {
		t.Fatalf("native Debug transition and correlated Enter: %v %+v %+v", kinds, accepted, entered)
	}

	correlatedQuery := query
	correlatedQuery.CorrelationID = accepted.CorrelationID
	correlated, err := developer.Events(c.ctx, correlatedQuery)
	if err != nil || !slices.ContainsFunc(correlated.Events, func(event v1.Event) bool { return event.ID == entered.ID }) {
		t.Fatalf("native correlation filter omitted the actual Enter: %+v %v", correlated, err)
	}
	waitFor(t, c.ctx, "native Debug Observer transition resolves to its retained Gateway span", func(ctx context.Context) error {
		trace, err := developer.Trace(ctx, v1.TraceQuery{World: scope.WorldID, Space: scope.SpaceID,
			Source: foundation.NodeID(source), TraceID: accepted.TraceID})
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
			return span.ID == accepted.SpanID && span.Name == "gateway.debug_observer.control"
		}) {
			return fmt.Errorf("actual scoped Debug span not found: %+v", trace)
		}
		return nil
	})
	return query
}

func startObserverDensityGateway(c *authorityCluster, settings managementhttp.ClientSettings, operatorToken, policyFile,
	cert, key, ca, joinToken string, firstObserver uint64,
) (managementhttp.ClientSettings, v1.ObserverSource) {
	t := c.t
	t.Helper()
	const name = "secondary-debug-gateway"
	addresses := authorityAddresses(t, 2)
	gameURL := "http://" + addresses[0]
	settings.Origin = "https://" + addresses[1]
	process := startService(t, c.work, name, buildGateway(t, c), "-listen", addresses[0], "-mesh", c.configPath, "-worlds", c.east,
		"-join-token", joinToken, "-management-id", name, "-management-listen", addresses[1],
		"-management-mode", "production", "-management-cert-file", cert, "-management-key-file", key, "-management-client-ca-file", ca,
		"-management-access-file", policyFile, "-management-control", "-management-debug-observer-control",
		"-management-debug-observer-max-extent", "16")
	waitHealthy(t, c.ctx, name, c.client, gameURL, process)
	operatorSettings := settings
	operatorSettings.TokenFile = operatorToken
	operator, cleanup, err := operatorSettings.Connect()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	caps, err := operator.Capabilities(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	scope := v1.ControlScope{InstanceID: caps.InstanceID, WorldID: c.config.World, SpaceID: c.config.Space}
	operator = operator.WithInstance(caps.InstanceID)
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 2, MaxEntities: 8, Enabled: true}
	var debug v1.DebugObserverReceipt
	waitFor(t, c.ctx, "second real Gateway receives an independent West Debug lease", func(ctx context.Context) error {
		var err error
		debug, err = operator.ManageDebugObserver(ctx, scope, v1.DebugObserverCommand{Action: v1.ObserverCreate, RequestID: "isolated-other",
			Position: &foundation.Vec2{X: -4}, Configuration: &config})
		return err
	})
	if debug.ID != firstObserver {
		t.Fatalf("fixture must exercise two independent Gateways retaining the same Observer ID, got %d and %d", debug.ID, firstObserver)
	}
	var player gateway.JoinResponse
	if err := mesh.Call(c.ctx, c.client, gameURL, "/v1/join", joinToken, profile.JoinRequest{
		Name: "secondary-observer", Position: foundation.Vec2{X: 8},
	}, &player); err != nil {
		t.Fatal(err)
	}
	waitFor(t, c.ctx, "second Gateway commits an actual East player projection", func(ctx context.Context) error {
		var frame gateway.ObserveResponse
		return mesh.Call(ctx, c.client, gameURL, "/v1/observe", player.Token, gateway.ObserveRequest{Resync: true}, &frame)
	})
	return settings, v1.ObserverSource{ID: name, InstanceID: caps.InstanceID}
}

func runProductionDebugObserverBrowser(c *authorityCluster, cert, key string, developerTLS *tls.Config,
	worker, gatewayRead, otherGateway managementhttp.ClientSettings, otherSource v1.ObserverSource,
	writeToken, playerWriteToken string, scope v1.ControlScope, source string, first, second uint64, shared, player foundation.EntityID,
	observe func(context.Context) error,
) {
	t := c.t
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	read := func(path string) []byte {
		t.Helper()
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	_, _, viewerCA, viewerCert, viewerKey, viewerTLS := testtls.Issue(t)
	trust := filepath.Join(c.work, "debug-studio-trust.pem")
	_, _, operatorCA, operatorCert, operatorKey, operatorTLS := testtls.Issue(t)
	_, _, ungrantedCA, ungrantedCert, ungrantedKey, ungrantedTLS := testtls.Issue(t)
	_, _, playerCA, playerCert, playerKey, playerTLS := testtls.Issue(t)
	trusted := append(read(worker.CAFile), read(viewerCA)...)
	trusted = append(trusted, read(operatorCA)...)
	trusted = append(trusted, read(ungrantedCA)...)
	trusted = append(trusted, read(playerCA)...)
	if err := os.WriteFile(trust, trusted, 0o600); err != nil {
		t.Fatal(err)
	}
	fingerprint := func(identity *tls.Config) string {
		hash := sha256.Sum256(identity.Certificates[0].Certificate[0])
		return hex.EncodeToString(hash[:])
	}
	audit := filepath.Join(c.work, "studio-debug-observer.audit.json")
	config := studio.ProductionConfig{CertFile: cert, KeyFile: key, ClientCA: trust,
		Connections: []studio.ProductionConnection{{ID: "observers", Label: "Persistent West", ClientSettings: worker,
			ObserverGateways: []managementhttp.ClientSettings{gatewayRead, otherGateway}, AuditFile: audit,
			ObserverControls:       []studio.ProductionObserverControl{{Source: foundation.NodeID(source), Origin: gatewayRead.Origin, TokenFile: writeToken}},
			PlayerObserverControls: []studio.ProductionObserverControl{{Source: foundation.NodeID(source), Origin: gatewayRead.Origin, TokenFile: playerWriteToken}}}},
		Principals: []studio.ProductionPrincipal{
			{ID: "observer-developer", Role: "Developer", CertificateSHA256: fingerprint(developerTLS), Connections: []string{"observers"}},
			{ID: "observer-viewer", Role: "Viewer", CertificateSHA256: fingerprint(viewerTLS), Connections: []string{"observers"}},
			{ID: "observer-operator", Role: "Operator", CertificateSHA256: fingerprint(operatorTLS), Connections: []string{"observers"},
				DebugObserverConnections: []string{"observers"}},
			{ID: "observer-ungranted", Role: "Operator", CertificateSHA256: fingerprint(ungrantedTLS), Connections: []string{"observers"}},
			{ID: "player-operator", Role: "Operator", CertificateSHA256: fingerprint(playerTLS), Connections: []string{"observers"},
				PlayerObserverConnections: []string{"observers"}},
		},
	}
	production, err := studio.NewProduction(c.ctx, config, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer production.Close()
	server := httptest.NewUnstartedServer(production.Handler(http.FileServer(http.Dir(filepath.Join(root, "web/studio/dist")))))
	server.TLS = production.TLSConfig
	server.StartTLS()
	defer server.Close()
	destination := filepath.Join(c.work, "mesh-debug-browser")
	if configured := os.Getenv("WF_STUDIO_MESH_DEBUG_BROWSER_ARTIFACTS"); configured != "" {
		destination = filepath.Join(configured, filepath.Base(filepath.Dir(c.work)), filepath.Base(c.work))
	}
	livePlayer := filepath.Join(c.work, "browser-player-observation")
	browserCtx, stopBrowser := context.WithCancel(c.ctx)
	defer stopBrowser()
	browser := exec.CommandContext(browserCtx, "npm", "--prefix", "web/studio", "run", "e2e", "--", "tests/mesh-debug-observers.spec.ts", "--workers=1", "--output="+destination)
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_MESH_DEBUG_ORIGIN="+server.URL, "WF_STUDIO_MESH_DEBUG_CERT="+worker.CertFile,
		"WF_STUDIO_MESH_DEBUG_KEY="+worker.KeyFile, "WF_STUDIO_MESH_DEBUG_VIEWER_CERT="+viewerCert, "WF_STUDIO_MESH_DEBUG_VIEWER_KEY="+viewerKey,
		"WF_STUDIO_MESH_DEBUG_OPERATOR_CERT="+operatorCert, "WF_STUDIO_MESH_DEBUG_OPERATOR_KEY="+operatorKey,
		"WF_STUDIO_MESH_DEBUG_UNGRANTED_CERT="+ungrantedCert, "WF_STUDIO_MESH_DEBUG_UNGRANTED_KEY="+ungrantedKey,
		"WF_STUDIO_MESH_DEBUG_PLAYER_CERT="+playerCert, "WF_STUDIO_MESH_DEBUG_PLAYER_KEY="+playerKey,
		"WF_STUDIO_MESH_DEBUG_SOURCE="+source, "WF_STUDIO_MESH_DEBUG_SOURCE_INSTANCE="+scope.InstanceID,
		"WF_STUDIO_MESH_DEBUG_OTHER_SOURCE="+string(otherSource.ID), "WF_STUDIO_MESH_DEBUG_OTHER_INSTANCE="+otherSource.InstanceID,
		fmt.Sprintf("WF_STUDIO_MESH_DEBUG_PLAYER=%d", player), "WF_STUDIO_MESH_DEBUG_PLAYER_OBSERVATION="+livePlayer,
		fmt.Sprintf("WF_STUDIO_MESH_DEBUG_IDS=%d,%d", first, second), fmt.Sprintf("WF_STUDIO_MESH_DEBUG_MEMBER=%d", shared))
	sampled := make(chan error, 1)
	go func() {
		sampled <- captureRequestedBrowserObservations(browserCtx, livePlayer, observe)
	}()
	browserOutput, browserErr := browser.CombinedOutput()
	stopBrowser()
	sampleErr := <-sampled
	if browserErr != nil || sampleErr != nil {
		t.Fatalf("real production Chromium observers: browser=%v gameplay=%v %s", browserErr, sampleErr, browserOutput)
	}
	t.Logf("real production Chromium observers: %s", browserOutput)
	server.Close()
	production.Close()
	reopened, err := studio.NewProduction(c.ctx, config, time.Second)
	if err != nil {
		t.Fatalf("reopen durable Studio Debug Observer audit: %v", err)
	}
	reopened.Close()
	journal := string(read(audit))
	if !strings.Contains(journal, `"principal":"observer-operator"`) || !strings.Contains(journal, `"principal":"player-operator"`) ||
		!strings.Contains(journal, `"status":409`) || strings.Contains(journal, "fixture-gateway-debug-observer-operator") ||
		strings.Contains(journal, "fixture-gateway-debug-observer-player-operator") || strings.Contains(journal, "membership") {
		t.Fatalf("durable Studio audit did not retain the scoped outcomes or exposed sensitive data: %s", journal)
	}
	archives, err := filepath.Glob(filepath.Join(destination, "*", "mesh-debug.observation.json"))
	if err != nil || len(archives) != 1 {
		t.Fatalf("real Studio did not produce one observation archive: %v %v", archives, err)
	}
	inspect := exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "recordings", "inspect", "-file", archives[0])
	inspect.Dir = root
	output, err := inspect.CombinedOutput()
	var summary observationarchive.Summary
	if err != nil || json.Unmarshal(output, &summary) != nil || summary.ObserverSamples == 0 || summary.ObserverMembershipSamples == 0 ||
		summary.NativeEvents == 0 || summary.TraceRefs == 0 || summary.WorldID != scope.WorldID || summary.SpaceID != scope.SpaceID {
		t.Fatalf("wfctl did not independently verify the actual recorded samples and native telemetry: %v %s", err, output)
	}

	invalid := filepath.Join(filepath.Dir(archives[0]), "mesh-debug-mismatched-instance.json")
	reject := exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "recordings", "inspect", "-file", invalid)
	reject.Dir = root
	if output, err := reject.CombinedOutput(); err == nil || !strings.Contains(string(output), "recording mixes Debug Observer source instances or IDs") {
		t.Fatalf("wfctl did not reject the otherwise valid archive with a mismatched source instance: %v %s", err, output)
	}

	playerArchives, err := filepath.Glob(filepath.Join(destination, "*", "mesh-player.observation.json"))
	if err != nil || len(playerArchives) != 1 {
		t.Fatalf("expected one independently scoped Player recording: %v %v", playerArchives, err)
	}
	inspect = exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "recordings", "inspect", "-file", playerArchives[0])
	inspect.Dir = root
	output, err = inspect.CombinedOutput()
	var playerSummary observationarchive.Summary
	if err != nil || json.Unmarshal(output, &playerSummary) != nil || playerSummary.ObserverSamples == 0 ||
		playerSummary.ObserverMembershipSamples == 0 || playerSummary.NativeEvents == 0 ||
		playerSummary.WorldID != scope.WorldID || playerSummary.SpaceID != scope.SpaceID {
		t.Fatalf("wfctl did not independently verify the actual Player AOI archive: %v %s", err, output)
	}
	invalidPlayer := filepath.Join(filepath.Dir(playerArchives[0]), "mesh-player-mismatched-instance.json")
	reject = exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "recordings", "inspect", "-file", invalidPlayer)
	reject.Dir = root
	if output, err := reject.CombinedOutput(); err == nil || !strings.Contains(string(output), "recording mixes Player Observer source instances or IDs") {
		t.Fatalf("wfctl accepted a Player Observer trace from a former Gateway instance: %v %s", err, output)
	}

}

// The browser synchronizes real gameplay observations without receiving any
// game-session credentials or making a test endpoint available in Studio.
func captureRequestedBrowserObservations(ctx context.Context, prefix string, observe func(context.Context) error) error {
	poll := time.NewTicker(30 * time.Millisecond)
	defer poll.Stop()
	for _, phase := range []string{"shrink", "restore"} {
		path := prefix + "-" + phase
		for {
			_, err := os.Stat(path)
			if err == nil {
				break
			}
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-poll.C:
			}
		}
		if err := observe(ctx); err != nil {
			return fmt.Errorf("capture real player projection after %s: %w", phase, err)
		}
	}
	return nil
}
