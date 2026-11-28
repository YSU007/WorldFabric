package distributed_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
)

func TestGatewayRecoveryAcceptanceRunner(t *testing.T) {
	if testing.Short() {
		t.Skip("requires local services and the Python acceptance runner")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is required for the operator acceptance runner")
	}
	ha := startHACluster(t, configureLeaseFailover)
	ha.store = ha.endpoints()
	spare := ha.startStandby("spare-west")
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	build := exec.CommandContext(ha.ctx, "go", "build", "-o", ha.work+string(os.PathSeparator), "./cmd/gatewayd", "./cmd/worldctl")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build recovery binaries: %v\n%s", err, out)
	}
	address := authorityAddresses(t, 1)[0]
	gatewayURL := "http://" + address
	const joinToken = "isolated-gateway-recovery-token"
	gateway := startService(t, ha.work, "gateway-acceptance", filepath.Join(ha.work, "gatewayd"),
		"-listen", address, "-mesh", ha.configPath, "-worlds", ha.west+","+ha.east, "-join-token", joinToken)
	waitHealthy(t, ha.ctx, "gateway", ha.client, gatewayURL, gateway)
	tokenPath := filepath.Join(ha.work, "join-token")
	if err := os.WriteFile(tokenPath, []byte(joinToken), 0o600); err != nil {
		t.Fatal(err)
	}

	output := filepath.Join(ha.work, "operator-recovery")
	runner := startService(t, ha.work, "recovery-acceptance", python, "-B",
		filepath.Join(root, "tools", "gateway_recovery_acceptance.py"), "--local-smoke",
		"--mesh", ha.configPath, "--test-world", string(ha.config.World), "--output", output,
		"--worldctl", filepath.Join(ha.work, "worldctl"), "--store", ha.store, "--gateway", gatewayURL,
		"--join-token-file", tokenPath, "--source", "west", "--source-endpoint", ha.west, "--successor", "spare-west",
		"--successor-endpoint", spare, "--arm-timeout", "10", "--recovery-timeout", "20", "--max-recovery-ms", "20000", "--probe-ms", "100")
	readMarker := func(name string) string {
		t.Helper()
		var notice struct {
			Nonce  string `json:"nonce"`
			Source string `json:"source"`
		}
		waitFor(t, ha.ctx, name, func(context.Context) error {
			select {
			case <-runner.done:
				return fmt.Errorf("acceptance runner ended before %s: %v", name, runner.waitErr)
			default:
			}
			raw, err := os.ReadFile(filepath.Join(output, name))
			if err != nil {
				return err
			}
			if err := json.Unmarshal(raw, &notice); err != nil {
				return err
			}
			if len(notice.Nonce) != 32 || notice.Source != "west" {
				return errors.New("invalid fault handshake")
			}
			return nil
		})
		return notice.Nonce
	}
	writeMarker := func(name, nonce string) {
		t.Helper()
		path := filepath.Join(output, name)
		if err := os.WriteFile(path+".tmp", []byte(nonce+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			t.Fatal(err)
		}
	}
	nonce := readMarker("armed.json")
	writeMarker("fault-request", nonce)
	if readMarker("fault-permit.json") != nonce {
		t.Fatal("fault permit does not match the armed request")
	}
	ha.westProcess.stop()
	writeMarker("fault-applied", nonce)
	select {
	case <-runner.done:
		if runner.waitErr != nil {
			for _, name := range []string{"recovery.json", "client-probes.jsonl"} {
				raw, err := os.ReadFile(filepath.Join(output, name))
				t.Logf("failed run %s (%v):\n%s", name, err, raw)
			}
			t.Fatal(runner.waitErr)
		}
	case <-ha.ctx.Done():
		t.Fatal(ha.ctx.Err())
	}
	timings := verifyGatewayRecoveryAcceptanceOutput(t, output, joinToken, ha.config.Secret)
	audit := exec.CommandContext(ha.ctx, python, "-B", filepath.Join(root, "tools", "verify_gateway_recovery.py"), output)
	raw, err := audit.CombinedOutput()
	if err != nil {
		t.Fatalf("verify captured recovery offline: %v\n%s", err, raw)
	}
	if bytes.Contains(raw, []byte(joinToken)) || bytes.Contains(raw, []byte(ha.config.Secret)) {
		t.Fatal("offline verification output includes a credential")
	}
	var checked struct {
		Status   string           `json:"status"`
		Mode     string           `json:"mode"`
		Timings  map[string]int64 `json:"timings"`
		Receipts map[string]int   `json:"receipt_evidence"`
	}
	if err = json.Unmarshal(raw, &checked); err != nil || checked.Status != "verified" || checked.Mode != "loopback_smoke" ||
		!reflect.DeepEqual(checked.Timings, timings) ||
		!reflect.DeepEqual(checked.Receipts, map[string]int{"acknowledged_before": 2, "retained": 2, "lost": 0, "changed": 0}) {
		t.Fatalf("unexpected offline verification: %v\n%s", err, raw)
	}
	t.Logf("offline evidence: %s", raw)
}

func verifyGatewayRecoveryAcceptanceOutput(t *testing.T, output string, private ...string) map[string]int64 {
	t.Helper()
	read := func(name string) []byte {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(output, name))
		if err != nil {
			t.Fatal(err)
		}
		for _, marker := range private {
			if bytes.Contains(raw, []byte(marker)) {
				t.Fatalf("%s includes a credential", name)
			}
		}
		return raw
	}
	summary := read("recovery.json")
	type receipt map[string]json.RawMessage
	type snapshot struct {
		Node     string    `json:"node"`
		Epoch    uint64    `json:"epoch"`
		Receipts []receipt `json:"receipts"`
	}
	var report struct {
		Status      string           `json:"status"`
		Mode        string           `json:"mode"`
		Timings     map[string]int64 `json:"timings"`
		Receipts    map[string]int   `json:"receipt_evidence"`
		Replay      bool             `json:"original_input_replay_unchanged"`
		Armed       bool             `json:"armed_source_rechecked"`
		Before      snapshot         `json:"before"`
		After       snapshot         `json:"after"`
		AfterReplay json.RawMessage  `json:"after_replay"`
	}
	if err := json.Unmarshal(summary, &report); err != nil {
		t.Fatal(err)
	}
	if report.Status != "passed" || report.Mode != "loopback_smoke" || !report.Replay || !report.Armed ||
		report.Before.Node != "west" || report.After.Node != "spare-west" || report.After.Epoch != report.Before.Epoch+1 {
		t.Fatalf("incomplete durable evidence: %s", summary)
	}
	if len(report.Before.Receipts) != 3 || len(report.After.Receipts) != 3 {
		t.Fatalf("unexpected raw receipt selections: %s", summary)
	}
	acknowledged := make(map[string]receipt)
	for _, r := range report.Before.Receipts {
		if string(r["found"]) == "true" {
			acknowledged[string(r["id"])] = r
		}
	}
	verified := 0
	for _, r := range report.After.Receipts {
		if original := acknowledged[string(r["id"])]; original != nil && reflect.DeepEqual(r, original) {
			verified++
		}
	}
	var sections map[string]json.RawMessage
	if err := json.Unmarshal(summary, &sections); err != nil {
		t.Fatal(err)
	}
	if len(acknowledged) != 2 || verified != len(acknowledged) || !bytes.Equal(sections["after"], report.AfterReplay) ||
		!reflect.DeepEqual(report.Receipts, map[string]int{"acknowledged_before": len(acknowledged), "retained": verified, "lost": 0, "changed": 0}) {
		t.Fatalf("receipt counts or replay evidence do not match raw durable snapshots: %s", summary)
	}

	permit := read("fault-permit.json")
	var grant struct {
		At int64 `json:"permit_monotonic_ns"`
	}
	if err := json.Unmarshal(permit, &grant); err != nil || grant.At <= 0 {
		t.Fatalf("invalid recorded permit: %v", err)
	}
	probes := read("client-probes.jsonl")
	samples := bufio.NewScanner(bytes.NewReader(probes))
	var lastHealthy, sourceDown, input, view int64
	for samples.Scan() {
		var sample struct {
			Phase   string `json:"phase"`
			Start   int64  `json:"start_ns"`
			End     int64  `json:"end_ns"`
			Outcome string `json:"outcome"`
		}
		if err := json.Unmarshal(samples.Bytes(), &sample); err != nil || sample.Start <= 0 || sample.End < sample.Start {
			t.Fatalf("invalid raw sample: %s (%v)", samples.Bytes(), err)
		}
		switch {
		case sample.Phase == "source_health" && sample.Outcome != "ok":
			sourceDown = sample.End
		case sample.Phase == "fresh_input" && sample.Outcome == "ok":
			input = sample.End
		case (sample.Phase == "view_before_permit" || sample.Phase == "view") && sample.Outcome == "ok":
			if sourceDown == 0 {
				lastHealthy = sample.End
			} else if view == 0 {
				view = sample.End
			}
		}
	}
	if err := samples.Err(); err != nil {
		t.Fatal(err)
	}
	expected := map[string]int64{
		"client_recovery_upper_bound_ns": max(input, view) - grant.At,
		"fresh_input_from_permit_ns":     input - grant.At,
		"fresh_view_from_permit_ns":      view - grant.At,
		"observed_view_gap_ns":           view - lastHealthy,
	}
	if sourceDown < grant.At || lastHealthy == 0 || min(input, view) < sourceDown || !reflect.DeepEqual(report.Timings, expected) {
		t.Fatalf("monotonic timing report does not match raw samples:\n%s\n%s", summary, probes)
	}
	t.Logf("operator recovery evidence: %s", summary)
	t.Logf("raw probes: %s", probes)
	return expected
}
