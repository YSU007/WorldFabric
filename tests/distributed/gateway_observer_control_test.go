package distributed_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestGatewayControlsActualCrossWorkerPlayerObserverOverMutualTLS(t *testing.T) {
	c := startAuthorityCluster(t)
	cert, key, ca, clientCert, clientKey, _ := testtls.Issue(t)
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(c.work, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	principals := make([]map[string]any, 0, 4)
	credentials := make(map[string]string)
	for _, entry := range []struct{ name, role, world, grant string }{
		{"operator", "Operator", string(c.config.World), v1.PlayerObserverControlAction},
		{"viewer", "Viewer", string(c.config.World), ""},
		{"trace-reader", "Developer", string(c.config.World), ""},
		{"density-reader", "Developer", string(c.config.World), ""},
		{"other-world", "Operator", "unrelated", v1.PlayerObserverControlAction},
	} {
		value := []byte("fixture-gateway-player-observer-" + entry.name)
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
	address := authorityAddresses(t, 2)
	const name = "configurable-aoi-gateway"
	const token = "fixture-gateway-player-join"
	gameURL, managerURL := "http://"+address[0], "https://"+address[1]
	process := startService(t, c.work, name, buildGateway(t, c), "-listen", address[0], "-mesh", c.configPath, "-worlds", c.west,
		"-join-token", token, "-retain-remote-regions", "-management-id", name, "-management-listen", address[1], "-management-traces",
		"-management-mode", "production", "-management-cert-file", cert, "-management-key-file", key, "-management-client-ca-file", ca,
		"-management-access-file", write("gateway-policy.json", policy), "-management-control", "-management-player-observer-control",
		"-management-player-observer-max-outer-radius", "24")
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
	operator := connect("operator")
	viewer := connect("viewer")
	caps, err := operator.Capabilities(c.ctx)
	if err != nil || !slices.Equal(caps.Control, []string{v1.PlayerObserverControlAction}) || !caps.PlayerObserverRequestRetries ||
		!slices.Contains(caps.EventTypes, "observer.configuration.changed") {
		t.Fatalf("Gateway capability: %+v %v", caps, err)
	}
	scope := v1.ControlScope{InstanceID: caps.InstanceID, WorldID: c.config.World, SpaceID: c.config.Space}
	operator = operator.WithInstance(scope.InstanceID)
	limited, err := viewer.Capabilities(c.ctx)
	if err != nil || len(limited.Control) != 0 || limited.PlayerObserverRequestRetries || slices.Contains(limited.Queries, v1.PlayerObserverMembershipQuery) ||
		slices.Contains(limited.Queries, v1.PlayerObserverDensityQuery) {
		t.Fatalf("Viewer capability: %+v %v", limited, err)
	}

	npc := c.spawn(c.east, mmo.KindNPC, 2)
	var player gateway.JoinResponse
	if err := mesh.Call(c.ctx, c.client, gameURL, "/v1/join", token, profile.JoinRequest{Name: "observer", Position: foundation.Vec2{X: -1}}, &player); err != nil {
		t.Fatal(err)
	}
	inspect := func() v1.PlayerObserver {
		t.Helper()
		result, err := operator.PlayerObserver(c.ctx, scope.WorldID, scope.SpaceID, player.Entity)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	densityReader := connect("density-reader")
	density := func(open, unobserved, west, east uint64) v1.PlayerObserverDensity {
		t.Helper()
		result, err := densityReader.PlayerObserverDensity(c.ctx, scope.WorldID, scope.SpaceID)
		if err != nil || result.OpenSessions != open || result.Unobserved != unobserved ||
			!slices.Equal(result.Centers.Cells, []v1.DebugObserverCellDensity{{Cell: "east", Count: east}, {Cell: "west", Count: west}}) {
			t.Fatalf("actual Gateway density open %d unsampled %d west %d east %d: %+v (%v)", open, unobserved, west, east, result, err)
		}
		return result
	}
	density(1, 1, 0, 0)
	if _, err := viewer.PlayerObserverDensity(c.ctx, scope.WorldID, scope.SpaceID); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer density permission: %v", err)
	}
	initial := inspect()
	if initial.Configuration.Revision != 1 || initial.Configuration.Limits == nil || initial.Configuration.Limits.MaxOuterRadius != 24 {
		t.Fatalf("Profile default or configured budget was lost: %+v", initial)
	}
	if _, err := viewer.PlayerObserver(c.ctx, scope.WorldID, scope.SpaceID, player.Entity); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer read a protected player projection: %v", err)
	}
	inner, margin := 1.0, 0.0
	shrink := v1.PlayerObserverCommand{Action: v1.ObserverConfigure, Entity: player.Entity, ExpectedRevision: 1,
		Override: &profile.PlayerAOIOverride{Radius: &inner, Hysteresis: &margin}}
	for _, probe := range []struct {
		client *v1.Client
		scope  v1.ControlScope
	}{
		{viewer, scope}, {connect("other-world"), scope},
		{connect("operator"), v1.ControlScope{InstanceID: "unrelated", WorldID: scope.WorldID, SpaceID: scope.SpaceID}},
		{operator, v1.ControlScope{InstanceID: scope.InstanceID, WorldID: scope.WorldID, SpaceID: "unrelated"}},
	} {
		if _, err := probe.client.ManagePlayerObserver(c.ctx, probe.scope, shrink); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("protected Gateway mutation passed without the exact grant and scope: %v", err)
		}
	}
	bad := shrink
	outer := 25.0
	bad.Override = &profile.PlayerAOIOverride{Radius: &outer}
	if _, err := operator.ManagePlayerObserver(c.ctx, scope, bad); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("Gateway Profile accepted excessive radius: %v", err)
	}
	display := func(revision uint64, visible, resync bool) v1.PlayerObserverMembership {
		t.Helper()
		var sample *v1.PlayerObserverMembership
		waitFor(t, c.ctx, "committed real cross-Worker player projection", func(ctx context.Context) error {
			var frame gateway.ObserveResponse
			err := mesh.Call(ctx, c.client, gameURL, "/v1/observe", player.Token, gateway.ObserveRequest{Resync: resync}, &frame)
			if err != nil {
				return err
			}
			sample = inspect().Membership
			found := slices.ContainsFunc(frame.Positions, func(item gateway.PositionUpdate) bool { return item.Entity == npc.Entity })
			if sample == nil || sample.Sequence != frame.PositionSequence || sample.Revision != revision ||
				found != visible || slices.Contains(sample.Visible, fmt.Sprint(npc.Entity)) != found {
				return fmt.Errorf("Gateway sample and player stream disagree: %+v / member=%t", sample, found)
			}
			return nil
		})
		return *sample
	}
	expectGeometry := func(sample v1.PlayerObserverMembership, x, entry, exit float64) {
		t.Helper()
		want := profile.PlayerObservationGeometry{Center: foundation.Vec2{X: x}, Radius: entry, ExitRadius: exit}
		if sample.Geometry == nil || *sample.Geometry != want {
			t.Fatalf("actual Gateway sample geometry: got %+v, want %+v", sample.Geometry, want)
		}
	}
	first := display(1, true, false)
	if first.Exclusions == nil {
		t.Fatal("authorized Management response is missing the actual selection diagnostics")
	}
	for _, restricted := range []*v1.Client{viewer, connect("other-world")} {
		if _, err := restricted.PlayerObserver(c.ctx, scope.WorldID, scope.SpaceID, player.Entity); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("restricted principal could read protected projection diagnostics: %v", err)
		}
	}
	west := density(1, 0, 1, 0)
	region := foundation.Bounds{Min: foundation.Vec2{X: 0, Y: -4}, Max: foundation.Vec2{X: 8, Y: 4}}
	assertRegion := func(expected, outside uint64) {
		t.Helper()
		report, err := densityReader.PlayerObserverDensityInRegion(c.ctx, scope.WorldID, scope.SpaceID, region)
		if err != nil || report.Centers.Region == nil || report.Centers.Region.Bounds != region ||
			report.Centers.Total != expected || report.Centers.Region.Outside != outside ||
			report.Unobserved != 0 || report.OpenSessions != 1 {
			t.Fatalf("Gateway retained Player center region expected %d in and %d out: %+v (%v)", expected, outside, report, err)
		}
	}
	assertRegion(0, 1)

	if !west.Centers.OldestSampleAt.Equal(first.SampledAt) {
		t.Fatalf("density timestamp did not come from the actual projection: %+v", west)
	}
	defaults := initial.Configuration.Effective
	expectGeometry(first, -1, defaults.Radius, defaults.Radius+defaults.Hysteresis)
	taggedShrink := shrink
	taggedShrink.RequestID = "gateway-observer-shrink"
	encoded, err := json.Marshal(taggedShrink)
	if err != nil {
		t.Fatal(err)
	}
	cli := exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "observers", "configure-player",
		"-runtime", managerURL, "-ca-file", ca, "-client-cert-file", clientCert, "-client-key-file", clientKey, "-token-file", credentials["operator"],
		"-world", string(scope.WorldID), "-space", string(scope.SpaceID), "-instance", scope.InstanceID, "-request", write("shrink.json", encoded))
	cli.Dir = "../.."
	output, err := cli.CombinedOutput()
	var configured v1.PlayerObserver
	if err != nil || json.Unmarshal(output, &configured) != nil || configured.Replayed ||
		configured.Configuration.Revision != 2 || configured.Configuration.Effective.Radius != inner {
		t.Fatalf("wfctl failed to apply actual Gateway Profile override: %v %s", err, output)
	}
	if receipt, err := operator.ManagePlayerObserver(c.ctx, scope, taggedShrink); err != nil || !receipt.Replayed ||
		receipt.Configuration.Revision != 2 || receipt.Configuration.Effective.Radius != inner {
		t.Fatalf("real Gateway retry did not recover the same accepted revision: %+v %v", receipt, err)
	}
	if _, err := viewer.ManagePlayerObserver(c.ctx, scope, taggedShrink); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("key retry bypassed actual Gateway authorization: %v", err)
	}
	if current := inspect(); current.Membership == nil || current.Membership.Sequence != first.Sequence || current.Membership.Revision != 1 {
		t.Fatalf("management write modified the gameplay projection before the next observation: %+v", current)
	} else {
		expectGeometry(*current.Membership, -1, defaults.Radius, defaults.Radius+defaults.Hysteresis)
	}
	if _, err := operator.ManagePlayerObserver(c.ctx, scope, shrink); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("old revision did not conflict: %v", err)
	}
	shrunk := display(2, false, false)
	expectGeometry(shrunk, -1, inner, inner)
	if shrunk.Left != 1 || shrunk.ProjectionID != first.ProjectionID || shrunk.TransitionFrom == nil ||
		!shrunk.TransitionFrom.Equal(first.SampledAt) {
		t.Fatalf("applied configuration did not cause the real member departure: %+v", shrunk)
	}

	migrated := c.awaitCommand(c.west, moveRequest("observer-authority-migration", player.Entity, 4))
	requireAuthority(t, migrated, player.Entity, "east", 2)
	density(1, 0, 1, 0)
	eastSample := display(2, false, false)
	expectGeometry(eastSample, 4, inner, inner)
	if eastSample.WorkerRead == nil || eastSample.WorkerRead.WorkerID != "west" || migrated.Node != "east" {
		t.Fatalf("the authorized query worker was not distinguished from the authority after migration: %+v", eastSample.WorkerRead)
	}
	east := density(1, 0, 0, 1)
	assertRegion(1, 0)

	if !east.Centers.OldestSampleAt.Equal(eastSample.SampledAt) || east.Centers.TopologyVersion != west.Centers.TopologyVersion {
		t.Fatalf("density did not refresh from the new sample of the migrated player: %+v", east)
	}
	reset := v1.PlayerObserverCommand{Action: v1.ObserverReset, Entity: player.Entity, ExpectedRevision: 2}
	if restored, err := operator.ManagePlayerObserver(c.ctx, scope, reset); err != nil || restored.Configuration.Revision != 3 ||
		restored.Configuration.Effective != initial.Configuration.Defaults {
		t.Fatalf("reset after real migration did not restore defaults: %+v %v", restored, err)
	}
	resetSample := display(3, true, true)
	expectGeometry(resetSample, 4, defaults.Radius, defaults.Radius+defaults.Hysteresis)
	if !resetSample.Reset || resetSample.Entered != 0 || resetSample.Left != 0 {
		t.Fatalf("Gateway resync produced a synthetic membership delta: %+v", resetSample)
	}

	type attempt struct {
		result v1.PlayerObserver
		err    error
	}
	start := make(chan struct{})
	outcomes := make(chan attempt, 2)
	for _, radius := range []float64{4, 5} {
		go func() {
			<-start
			result, err := operator.ManagePlayerObserver(c.ctx, scope, v1.PlayerObserverCommand{
				Action: v1.ObserverConfigure, Entity: player.Entity, ExpectedRevision: 3,
				Override: &profile.PlayerAOIOverride{Radius: &radius},
			})
			outcomes <- attempt{result: result, err: err}
		}()
	}
	close(start)
	accepted, conflict := 0, 0
	for range cap(outcomes) {
		outcome := <-outcomes
		switch {
		case outcome.err == nil && outcome.result.Configuration.Revision == 4:
			accepted++
		case errors.Is(outcome.err, v1.ErrConflict):
			conflict++
		default:
			t.Fatalf("unexpected concurrent outcome: %+v", outcome)
		}
	}
	if accepted != 1 || conflict != 1 || inspect().Configuration.Revision != 4 {
		t.Fatalf("concurrent writes were not fenced: accepted=%d conflicts=%d", accepted, conflict)
	}
	historyQuery := v1.EventQuery{World: scope.WorldID, Space: scope.SpaceID, Worker: name, PlayerObserverEntity: player.Entity}
	history, err := operator.Events(c.ctx, historyQuery)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(history.Events, func(event v1.Event) bool {
		payload, ok := event.Payload.(map[string]any)
		return ok && event.Type == "aoi.enter" && event.SourceID == name && payload["observationWorkerId"] == "west"
	}) {
		t.Fatal("diagnostics-enabled principal did not receive the actual observation Worker")
	}
	for _, restricted := range []*v1.Client{viewer.WithInstance(scope.InstanceID), connect("other-world").WithInstance(scope.InstanceID)} {
		if _, err := restricted.Events(c.ctx, historyQuery); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("restricted principal attempted to read the scoped observation Worker: %v", err)
		}
	}
	historyQuery.PlayerObserverEntity = 0
	general, err := viewer.WithInstance(scope.InstanceID).Events(c.ctx, historyQuery)
	if err != nil || len(general.Events) == 0 {
		t.Fatalf("Viewer did not receive general timeline events: %v", err)
	}
	for _, event := range general.Events {
		if payload, ok := event.Payload.(map[string]any); ok && payload["observationWorkerId"] != nil {
			t.Fatalf("general timeline leaked the scoped observation Worker: %+v", event)
		}
	}
	t.Log("Production mTLS kept the Observation Worker scoped to authorized diagnostics; West answered for the East-owned player")
	changed, rejected := 0, 0
	var acceptedEvent v1.Event
	for _, event := range history.Events {
		if event.Type != "observer.configuration.changed" && event.Type != "observer.configuration.rejected" {
			continue
		}
		payload := event.Payload.(map[string]any)
		if payload["observerRef"] != first.ProjectionID || event.TraceID == "" || event.SpanID == "" {
			t.Fatalf("Profile native event did not identify the exact scope and trace: %+v", event)
		}
		switch event.Type {
		case "observer.configuration.changed":
			changed++
			acceptedEvent = event
			if payload["previousConfiguration"] == nil || payload["effectiveConfiguration"] == nil {
				t.Fatalf("native accepted event omitted the actual transition: %+v", payload)
			}
		case "observer.configuration.rejected":
			rejected++
		}
	}
	if changed != 3 || rejected != 3 {
		t.Fatalf("wrong exact Gateway configuration outcomes accepted=%d rejected=%d", changed, rejected)
	}
	traceReader := connect("trace-reader").WithInstance(scope.InstanceID)
	waitFor(t, c.ctx, "Gateway configuration event resolves to its exact original span", func(ctx context.Context) error {
		report, err := traceReader.Trace(ctx, v1.TraceQuery{World: scope.WorldID, Space: scope.SpaceID, Source: name, TraceID: acceptedEvent.TraceID})
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(report.Spans, func(span v1.TraceSpan) bool {
			return span.ID == acceptedEvent.SpanID && span.Name == "mmo.observer.configure" && span.EntityID == player.Entity
		}) {
			return fmt.Errorf("configuration event's Runtime span was absent: %+v", report)
		}
		return nil
	})
	if err := mesh.Call(c.ctx, c.client, gameURL, "/v1/leave", player.Token, mesh.Empty{}, nil); err != nil {
		t.Fatal(err)
	}
	density(0, 0, 0, 0)
	if _, err := operator.ManagePlayerObserver(c.ctx, scope, reset); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("closed session remained configurable: %v", err)
	}
	waitFor(t, c.ctx, "Gateway Management audit", func(context.Context) error {
		data, err := os.ReadFile(filepath.Join(c.work, name+".log"))
		if err != nil {
			return err
		}
		logs := string(data)
		for _, field := range []string{"player_entity=" + fmt.Sprint(player.Entity), "expected_revision=2", "applied_revision=3"} {
			if !strings.Contains(logs, field) {
				return fmt.Errorf("missing %s in actual Gateway audit", field)
			}
		}
		return nil
	})
	t.Logf("Actual dual Worker Gateway configuration and migration: revision %d → %d → 3 → 4, changed=%d rejected=%d, scope=%s", initial.Configuration.Revision, configured.Configuration.Revision, changed, rejected, scope.SpaceID)
}
