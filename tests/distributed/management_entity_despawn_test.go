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
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestProductionManagementDespawnsAnExactDurableEntity(t *testing.T) {
	c := startGeometryCluster(t)
	c.eastProcess.stop()
	cert, key, ca, clientCert, clientKey, clientTLS := testtls.Issue(t)
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(c.work, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	tokens := map[string]string{}
	principals := make([]map[string]any, 0, 3)
	for _, principal := range []struct{ id, role, action string }{
		{"entity-operator", "Operator", v1.EntityDespawnAction},
		{"topology-operator", "Operator", v1.CancelTopologyAction},
		{"inspector", "Developer", ""},
	} {
		token := []byte("isolated-native-production-entity-despawn-" + principal.id)
		digest := sha256.Sum256(token)
		entry := map[string]any{"id": principal.id, "role": principal.role, "worlds": []string{string(c.config.World)},
			"tokenSha256": hex.EncodeToString(digest[:])}
		if principal.action != "" {
			entry["control"] = []string{principal.action}
		}
		principals = append(principals, entry)
		tokens[principal.id] = write(principal.id+".token", token)
	}
	policy, err := json.Marshal(map[string]any{"principals": principals})
	if err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	origin := "https://" + address
	flags := []string{"-management-listen", address, "-management-mode", "production", "-management-control",
		"-management-access-file", write("entity-despawn-policy.json", policy), "-management-cert-file", cert,
		"-management-key-file", key, "-management-client-ca-file", ca}
	start := func(name string) *serviceProcess {
		return startGeometryWorker(c, name, "east", c.east, c.store, flags...)
	}
	process := start("entity-despawn-east")
	settings := managementhttp.ClientSettings{Origin: origin, CAFile: ca, CertFile: clientCert, KeyFile: clientKey}
	connect := func(principal string) *v1.Client {
		t.Helper()
		settings := settings
		settings.TokenFile = tokens[principal]
		client, closeClient, err := settings.Connect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeClient)
		return client
	}
	primary := connect("entity-operator")
	caps, err := primary.Capabilities(c.ctx)
	if err != nil || !slices.Equal(caps.Control, []string{v1.EntityDespawnAction}) {
		t.Fatalf("incorrect control capability: %+v %v", caps.Control, err)
	}
	scope := v1.ControlScope{WorldID: caps.WorldID, SpaceID: caps.Spaces[0].ID, InstanceID: caps.InstanceID}
	id := c.spawn(c.east, "disposable-despawn", 10).Entity
	sentinel := c.spawn(c.west, "unaffected-entity", -10).Entity
	const sameKey = "shared-request-label"
	c.awaitCommand(c.east, haCommand(id, sameKey, "proof-before-removal", "recorded"))
	timer := mesh.TimerRequest{ID: "pending-despawn-timer", At: time.Now().UTC().Add(time.Hour),
		Command: haCommand(id, "", "pending-timer", "must-not-fire").Command}
	if err := c.call(c.ctx, c.east, "/v2/timer", timer, nil); err != nil {
		t.Fatal(err)
	}
	store := geometryAuthorityStore(c)
	before, err := store.Get(c.ctx, id)
	if err != nil || len(before.Timers) != 1 {
		t.Fatalf("fixture did not persist a pending timer: %+v %v", before, err)
	}
	target := v1.EntityDespawnTarget{EntityID: id, Worker: before.Authority.Node, Cell: before.Authority.Cell,
		ExpectedEpoch: before.Authority.Epoch, ExpectedVersion: before.State.Version}
	command := v1.EntityDespawnRequest{EntityDespawnTarget: target, Confirm: target, RequestID: sameKey}
	for _, principal := range []string{"topology-operator", "inspector"} {
		if _, err := connect(principal).EntityDespawn(c.ctx, scope, command); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("%s received the wrong mutation permission: %v", principal, err)
		}
	}
	outside := scope
	outside.WorldID = "another-world"
	if _, err := primary.EntityDespawn(c.ctx, outside, command); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("another World received control: %v", err)
	}
	bad := command
	bad.Confirm.ExpectedEpoch++
	if _, err := primary.EntityDespawn(c.ctx, scope, bad); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("mismatched confirmation passed: %v", err)
	}
	for _, wrong := range []v1.EntityDespawnTarget{
		{EntityID: id, Worker: "west", Cell: "west", ExpectedEpoch: target.ExpectedEpoch, ExpectedVersion: target.ExpectedVersion},
		{EntityID: id, Worker: target.Worker, Cell: target.Cell, ExpectedEpoch: target.ExpectedEpoch + 1, ExpectedVersion: target.ExpectedVersion},
		{EntityID: id, Worker: target.Worker, Cell: target.Cell, ExpectedEpoch: target.ExpectedEpoch, ExpectedVersion: target.ExpectedVersion + 1},
	} {
		if _, err := primary.EntityDespawn(c.ctx, scope, v1.EntityDespawnRequest{EntityDespawnTarget: wrong,
			Confirm: wrong, RequestID: "invalid-target"}); !errors.Is(err, v1.ErrConflict) {
			t.Fatalf("wrong Worker, Epoch or state version passed: %+v %v", wrong, err)
		}
	}
	if current, err := store.Get(c.ctx, id); err != nil || current.Revision != before.Revision || current.Deleted {
		t.Fatalf("denied operation changed persistent state: %+v %v", current, err)
	}
	var browserReceipt *v1.EntityDespawnReceipt
	if os.Getenv("WF_STUDIO_ENTITY_DESPAWN_BROWSER") == "1" {
		actual := runStudioEntityDespawn(c, settings, clientTLS, cert, key, tokens, scope, target)
		command.RequestID = actual.RequestID
		browserReceipt = &actual
	}
	receipt := runDespawnCLI(t, c, settings, tokens["entity-operator"], scope, command)
	if receipt.EntityDespawnTarget != target || receipt.RequestID != command.RequestID || receipt.Revision <= before.Revision ||
		receipt.Outcome != "despawned" || (browserReceipt != nil && receipt != *browserReceipt) {
		t.Fatalf("invalid CLI or Browser receipt: %+v", receipt)
	}
	if again, err := primary.EntityDespawn(c.ctx, scope, command); err != nil || again != receipt {
		t.Fatalf("exact request did not replay the canonical receipt: %+v %v", again, err)
	}
	bad = command
	bad.ExpectedVersion++
	bad.Confirm = bad.EntityDespawnTarget
	if _, err := primary.EntityDespawn(c.ctx, scope, bad); !errors.Is(err, v1.ErrConflict) {
		t.Fatalf("same request with a different target digest was accepted: %v", err)
	}
	if _, err := primary.Entity(c.ctx, scope.WorldID, scope.SpaceID, id); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("despawned entity remained visible: %v", err)
	}
	if current, err := store.Get(c.ctx, sentinel); err != nil || current.Deleted {
		t.Fatalf("unrelated entity was changed: %+v %v", current, err)
	}
	index, err := store.InspectOperations(c.ctx, id, []string{authority.ClientOperationPrefix + sameKey})
	if err != nil || !index.Deleted || index.RecordRevision != receipt.Revision || !index.Receipts[0].Found ||
		index.Receipts[0].Revision == receipt.Revision {
		t.Fatalf("persistent tombstone or independent player receipt disagrees: %+v %v", index, err)
	}
	if tombstone, err := store.Get(c.ctx, id); err != nil || !tombstone.Deleted || len(tombstone.Timers) != 0 {
		t.Fatalf("despawn did not cancel pending timers: %+v %v", tombstone, err)
	}
	page, err := primary.Events(c.ctx, v1.EventQuery{World: scope.WorldID, Space: scope.SpaceID, Entity: id})
	if err != nil || !slices.ContainsFunc(page.Events, func(event v1.Event) bool { return event.Type == "entity.deleted" }) ||
		!slices.ContainsFunc(page.Events, func(event v1.Event) bool { return event.Type == "timer.cancelled" && event.TimerID == timer.ID }) {
		t.Fatalf("missing actual deletion or timer event: %+v %v", page, err)
	}
	process.stop()
	start("entity-despawn-east-restarted")
	caps, err = primary.Capabilities(c.ctx)
	if err != nil || caps.InstanceID == scope.InstanceID {
		t.Fatalf("expected real Worker generation change: %+v %v", caps, err)
	}
	if _, err := primary.EntityDespawn(c.ctx, scope, command); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("old instance scope was accepted after restart: %v", err)
	}
	scope.InstanceID = caps.InstanceID
	receipt.ControlScope = scope
	if again, err := primary.EntityDespawn(c.ctx, scope, command); err != nil || again != receipt {
		t.Fatalf("restart lost the exact durable receipt: %+v %v", again, err)
	}
	t.Logf("removed entity %d at durable revision %d, preserved the player receipt, canceled its timer, and replayed after Worker restart", id, receipt.Revision)
}

func runDespawnCLI(t *testing.T, c *authorityCluster, settings managementhttp.ClientSettings, token string,
	scope v1.ControlScope, command v1.EntityDespawnRequest,
) v1.EntityDespawnReceipt {
	t.Helper()
	cli := exec.CommandContext(c.ctx, "go", "run", "./cmd/wfctl", "admin", "despawn-entity",
		"-runtime", settings.Origin, "-token-file", token, "-ca-file", settings.CAFile, "-client-cert-file", settings.CertFile,
		"-client-key-file", settings.KeyFile, "-world", string(scope.WorldID), "-space", string(scope.SpaceID), "-instance", scope.InstanceID,
		"-request-id", command.RequestID, "-entity", strconv.FormatUint(uint64(command.EntityID), 10),
		"-worker", string(command.Worker), "-cell", string(command.Cell), "-expected-epoch", strconv.FormatUint(uint64(command.ExpectedEpoch), 10),
		"-expected-version", strconv.FormatUint(uint64(command.ExpectedVersion), 10),
		"-confirm", fmt.Sprintf("%d/%s/%s/%d/%d", command.EntityID, command.Worker, command.Cell, command.ExpectedEpoch, command.ExpectedVersion))
	cli.Dir = "../.."
	output, err := cli.CombinedOutput()
	var receipt v1.EntityDespawnReceipt
	if err != nil || json.Unmarshal(output, &receipt) != nil {
		t.Fatalf("wfctl did not read a durable receipt: %v %s", err, output)
	}
	return receipt
}

func runStudioEntityDespawn(c *authorityCluster, settings managementhttp.ClientSettings, tlsClient *tls.Config,
	serverCert, serverKey string, tokens map[string]string, scope v1.ControlScope, target v1.EntityDespawnTarget,
) v1.EntityDespawnReceipt {
	t := c.t
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	_, _, viewerCA, viewerCert, viewerKey, viewerTLS := testtls.Issue(t)
	fingerprint := func(client *tls.Config) string {
		digest := sha256.Sum256(client.Certificates[0].Certificate[0])
		return hex.EncodeToString(digest[:])
	}
	write := func(name string, data []byte) string {
		t.Helper()
		path := filepath.Join(c.work, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	read := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	settings.TokenFile = tokens["inspector"]
	trust := write("entity-studio-ca.pem", append(read(settings.CAFile), read(viewerCA)...))
	config := studio.ProductionConfig{CertFile: serverCert, KeyFile: serverKey, ClientCA: trust,
		Connections: []studio.ProductionConnection{{ID: "entities", Label: "Persistent entity authority",
			ClientSettings: settings, ControlTokenFile: tokens["entity-operator"], AuditFile: filepath.Join(c.work, "studio-entity-audit.json")}},
		Principals: []studio.ProductionPrincipal{
			{ID: "entity-browser-operator", Role: "Operator", CertificateSHA256: fingerprint(tlsClient),
				Connections: []string{"entities"}, DespawnConnections: []string{"entities"}},
			{ID: "different-browser-operator", Role: "Operator", CertificateSHA256: fingerprint(viewerTLS),
				Connections: []string{"entities"}, ControlConnections: []string{"entities"}},
		},
	}
	data, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	configPath := write("studio-entity-despawn.json", data)
	address := authorityAddresses(t, 1)[0]
	origin := "https://" + address
	start := func(name string) *serviceProcess {
		return startService(t, c.work, name, filepath.Join(root, "web/studio/.build/studiod"), "-listen", address,
			"-production-config", configPath, "-assets", filepath.Join(root, "web/studio/dist"))
	}
	process := start("studio-entity-despawn")
	transport := &http.Transport{TLSClientConfig: tlsClient}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second}
	readJSON := func(ctx context.Context, path string, value any) error {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+path, nil)
		if err != nil {
			return err
		}
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return fmt.Errorf("Studio returned HTTP %d", response.StatusCode)
		}
		return json.NewDecoder(response.Body).Decode(value)
	}
	wait := func() {
		waitFor(t, c.ctx, "explicit Studio entity control", func(ctx context.Context) error {
			var caps v1.Capabilities
			if err := readJSON(ctx, "/studio/v1/capabilities?connection=entities", &caps); err != nil {
				return err
			}
			if !slices.Equal(caps.Control, []string{v1.EntityDespawnAction}) {
				return fmt.Errorf("wrong Studio entity control capability: %+v", caps.Control)
			}
			return nil
		})
	}
	wait()
	browser := exec.CommandContext(c.ctx, "npm", "--prefix", "web/studio", "run", "e2e", "--", "--grep", "removes a confirmed entity in Production")
	browser.Dir = root
	browser.Env = append(os.Environ(), "WF_STUDIO_PRODUCTION_ORIGIN="+origin, "WF_STUDIO_PRODUCTION_CONTROL=1",
		"WF_STUDIO_CONTROL_CERT="+settings.CertFile, "WF_STUDIO_CONTROL_KEY="+settings.KeyFile,
		"WF_STUDIO_DESPAWN_OTHER_CERT="+viewerCert, "WF_STUDIO_DESPAWN_OTHER_KEY="+viewerKey,
		fmt.Sprintf("WF_STUDIO_DESPAWN_CONFIRM=%d/%s/%s/%d/%d", target.EntityID, target.Worker, target.Cell, target.ExpectedEpoch, target.ExpectedVersion))
	if output, err := browser.CombinedOutput(); err != nil {
		t.Fatalf("real Production entity despawn Chromium: %v %s", err, output)
	} else {
		t.Logf("real Production entity despawn Chromium: %s", output)
	}

	query := url.Values{"connection": {"entities"}, "world": {string(scope.WorldID)}, "space": {string(scope.SpaceID)}, "instance": {scope.InstanceID}}
	readAudit := func() (string, v1.EntityDespawnReceipt) {
		t.Helper()
		var evidence []struct {
			ID        string                 `json:"eventId"`
			Action    string                 `json:"action"`
			Principal string                 `json:"principal"`
			Outcome   string                 `json:"outcome"`
			Request   string                 `json:"changeId"`
			Revision  int64                  `json:"revision,string"`
			Target    v1.EntityDespawnTarget `json:"despawn"`
		}
		if err := readJSON(c.ctx, "/studio/v1/admin/audit?"+query.Encode(), &evidence); err != nil || len(evidence) != 1 ||
			evidence[0].ID == "" || evidence[0].Action != v1.EntityDespawnAction || evidence[0].Principal != "entity-browser-operator" ||
			evidence[0].Outcome != "despawned" || evidence[0].Target != target || evidence[0].Revision <= 0 {
			t.Fatalf("missing durable entity control audit: %+v %v", evidence, err)
		}
		record := evidence[0]
		return record.ID, v1.EntityDespawnReceipt{ControlScope: scope, EntityDespawnTarget: record.Target,
			RequestID: record.Request, Outcome: record.Outcome, Revision: record.Revision}
	}
	id, receipt := readAudit()
	process.stop()
	start("studio-entity-despawn-restarted")
	wait()
	if nextID, next := readAudit(); nextID != id || next != receipt {
		t.Fatalf("Studio restart lost the actual entity operation outcome: %+v", next)
	}
	return receipt
}
