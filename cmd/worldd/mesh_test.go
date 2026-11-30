package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"distributed_world_engine/protocol/mesh"
)

func TestLeaderPreferenceValidatesEffectiveEtcdEndpoints(t *testing.T) {
	config, err := mesh.LoadConfig("../../deployments/mesh/config.json")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "mesh.json")
	writeConfig := func() {
		t.Helper()
		raw, err := json.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig()
	base := []string{"-mesh", path, "-node", "west", "-listen", "127.0.0.1:0", "-directory", "invalid"}
	if err := run(append(base, "-etcd-leader-write-preference")); err == nil || !strings.Contains(err.Error(), "requires etcd_leader_read_preference") {
		t.Fatalf("Worker enabled leader writes without leader reads: %v", err)
	}
	if err := run(append(base, "-etcd-leader-read-preference", "-etcd-leader-write-preference")); err == nil ||
		!strings.Contains(err.Error(), "requires an authority store") {
		t.Fatalf("Worker enabled leader writes without a durable store: %v", err)
	}
	if err := run(append(base, "-etcd-leader-read-preference")); err == nil || !strings.Contains(err.Error(), "requires an authority store") {
		t.Fatalf("Worker CLI did not opt into the durable validation: %v", err)
	}
	config.EtcdLeaderReadPreference = true
	config.EtcdLeaderWritePreference = true
	config.StoreEndpoints = []string{"http://127.0.0.1:1001", "http://127.0.0.1:1002", "http://127.0.0.1:1003"}
	writeConfig()
	for _, urls := range []string{
		"http://127.0.0.1:1001,http://127.0.0.1:1002",
		"http://127.0.0.1:1001,http://127.0.0.1:1001/,http://127.0.0.1:1002",
		"http://127.0.0.1:1001,http://127.0.0.1:1002,http://127.0.0.1:1003,http://127.0.0.1:1004",
	} {
		err := run([]string{"-mesh", path, "-node", "west", "-listen", "127.0.0.1:0", "-store", urls})
		if err == nil || !strings.Contains(err.Error(), "exactly three distinct etcd voter endpoints") {
			t.Fatalf("unexpected validation for override %q: %v", urls, err)
		}
	}
	if err := run([]string{"-etcd-leader-write-preference"}); err == nil || !strings.Contains(err.Error(), "requires -mesh") {
		t.Fatalf("enabled leader write preference in in-process mode: %v", err)
	}
	if err := run([]string{"-etcd-leader-read-preference"}); err == nil || !strings.Contains(err.Error(), "requires -mesh") {
		t.Fatalf("enabled leader preference in in-process mode: %v", err)
	}
}
