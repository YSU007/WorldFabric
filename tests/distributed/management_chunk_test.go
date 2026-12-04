package distributed_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestManagementInspectsDurableChunkThroughAuthorizedWorker(t *testing.T) {
	cluster := startGeometryCluster(t)
	cluster.eastProcess.stop()
	cert, key, ca, certClient, keyClient, clientTLS := testtls.Issue(t)
	const credential = "isolated-worldfabric-viewer-for-durable-chunk"
	sum := sha256.Sum256([]byte(credential))
	policy, err := json.Marshal(map[string]any{"principals": []map[string]any{{
		"id": "chunk-viewer", "role": "Viewer", "worlds": []foundation.WorldID{cluster.config.World},
		"tokenSha256": hex.EncodeToString(sum[:]),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	policyFile, tokenFile := filepath.Join(cluster.work, "chunk-access.json"), filepath.Join(cluster.work, "chunk-viewer.token")
	if err := os.WriteFile(policyFile, policy, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokenFile, []byte(credential), 0o600); err != nil {
		t.Fatal(err)
	}
	bind := authorityAddresses(t, 1)[0]
	origin := "https://" + bind
	workerFlags := []string{"-management-listen", bind, "-management-mode", "production",
		"-management-access-file", policyFile, "-management-cert-file", cert, "-management-key-file", key, "-management-client-ca-file", ca}
	cluster.eastProcess = startGeometryWorker(cluster, "management-chunk-east", "east", cluster.east, cluster.store, workerFlags...)
	settings := managementhttp.ClientSettings{Origin: origin, CAFile: ca, CertFile: certClient, KeyFile: keyClient, TokenFile: tokenFile}
	api, closeClient, err := settings.Connect()
	if err != nil {
		t.Fatal(err)
	}
	defer closeClient()
	caps, err := api.Capabilities(cluster.ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.ChunkQuery) || len(caps.Control) != 0 {
		t.Fatalf("chunk capability missing for Viewer: %+v %v", caps, err)
	}
	grid := foundation.GridCoord{X: -2, Y: 1}
	chunkID := world.ChunkID{World: caps.WorldID, Space: caps.Spaces[0].ID, GridCoord: grid}
	write := func(version foundation.Version, data []byte) foundation.Version {
		t.Helper()
		var result mesh.ChunkWriteResponse
		if err := cluster.adminCall(cluster.ctx, cluster.west, mesh.ChunkWritePath,
			mesh.ChunkWriteRequest{ID: chunkID, Expected: version, Data: data}, &result); err != nil {
			t.Fatal(err)
		}
		return result.Version
	}
	payload := []byte("private map record used to verify metadata only")
	if got := write(0, []byte("earlier")); got != 1 {
		t.Fatalf("actual initial write returned %d", got)
	}
	inspect := func(binding string, version foundation.Version, size int) v1.ChunkMetadata {
		t.Helper()
		got, err := api.WithInstance(binding).InspectChunk(cluster.ctx, chunkID.World, chunkID.Space, grid)
		if err != nil || got.InstanceID != binding || got.Version != version || got.Bytes != size ||
			got.Source != v1.ChunkDurableState {
			t.Fatalf("expected approved metadata for real committed chunk %d, got %+v %v", version, got, err)
		}
		return got
	}
	inspect(caps.InstanceID, 1, len("earlier"))
	if got := write(1, payload); got != 2 {
		t.Fatalf("actual versioned update returned %d", got)
	}
	inspect(caps.InstanceID, 2, len(payload))
	cluster.eastProcess.stop()
	cluster.eastProcess = startGeometryWorker(cluster, "management-chunk-east-restart", "east", cluster.east, cluster.store, workerFlags...)
	current, err := api.Capabilities(cluster.ctx)
	if err != nil || current.InstanceID == caps.InstanceID {
		t.Fatalf("real Worker did not restart with a new generation: %+v %v", current, err)
	}
	expected := inspect(current.InstanceID, 2, len(payload))
	if _, err := api.WithInstance(caps.InstanceID).InspectChunk(cluster.ctx, chunkID.World, chunkID.Space, grid); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("stale authorized scope crossed the replacement: %v", err)
	}
	if _, err := api.InspectChunk(cluster.ctx, "another-world", chunkID.Space, grid); !errors.Is(err, v1.ErrForbidden) {
		t.Fatalf("Viewer read another World: %v", err)
	}
	unauthenticated, err := v1.NewClient(origin, &http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unauthenticated.InspectChunk(cluster.ctx, chunkID.World, chunkID.Space, grid); !errors.Is(err, v1.ErrUnauthenticated) {
		t.Fatalf("mTLS connection without authorized token read a chunk: %v", err)
	}
	binary := filepath.Join(cluster.work, "wfctl-chunk")
	build := exec.CommandContext(cluster.ctx, "go", "build", "-o", binary, "./cmd/wfctl")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build wfctl: %v %s", err, out)
	}
	output, err := exec.CommandContext(cluster.ctx, binary, "chunks", "inspect", "-grid", "-2,1",
		"-runtime", origin, "-world", string(chunkID.World), "-space", string(chunkID.Space),
		"-instance", current.InstanceID, "-token-file", tokenFile, "-ca-file", ca, "-client-cert-file", certClient,
		"-client-key-file", keyClient).CombinedOutput()
	var result v1.ChunkMetadata
	if err != nil || json.Unmarshal(output, &result) != nil || result.Version != expected.Version ||
		result.Bytes != expected.Bytes || result.InstanceID != expected.InstanceID {
		t.Fatalf("wfctl did not return the exact protected durable record: %v %s", err, output)
	}
	t.Logf("real West wrote chunk at (-2, 1), protected East confirmed version %d and %d bytes after restart",
		result.Version, result.Bytes)
}
