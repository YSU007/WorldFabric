package distributed_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestProductionCommittedKindTilesRequireScopedDiagnostics(t *testing.T) {
	const kind = "authorized-tile-type"
	cluster := startAuthorityCluster(t, func(config *mesh.Config) {
		config.SpatialTileDepth = 4
		config.BoundaryGhostMargin = 22
		config.CommittedSpatialTileKinds = []string{kind}
	})
	cluster.westProcess.stop()
	cert, key, ca, clientCert, clientKey, _ := testtls.Issue(t)

	write := func(name string, payload []byte) string {
		t.Helper()
		path := filepath.Join(cluster.work, name)
		if err := os.WriteFile(path, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	type principal struct {
		ID          string               `json:"id"`
		Role        string               `json:"role"`
		TokenSHA256 string               `json:"tokenSha256"`
		Worlds      []foundation.WorldID `json:"worlds"`
	}
	var principals []principal
	keys := make(map[string]string)
	for _, user := range []struct {
		id, role string
		world    foundation.WorldID
	}{
		{"developer", "Developer", cluster.config.World},
		{"viewer", "Viewer", cluster.config.World},
		{"other-world", "Developer", "isolated-world"},
	} {
		token := []byte("worldfabric-local-fixture-tile-access-" + user.id)
		digest := sha256.Sum256(token)
		principals = append(principals, principal{user.id, user.role, hex.EncodeToString(digest[:]), []foundation.WorldID{user.world}})
		keys[user.id] = write(user.id+".token", token)
	}
	policy, err := json.Marshal(map[string][]principal{"principals": principals})
	if err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	cluster.westProcess = cluster.startWorkerAtStore("west-protected-type-tiles", "west", cluster.store,
		"-management-listen", address, "-management-committed-tiles", "-management-mode", "production",
		"-management-cert-file", cert, "-management-key-file", key, "-management-client-ca-file", ca,
		"-management-access-file", write("tiles-access.json", policy))
	settings := managementhttp.ClientSettings{Origin: "https://" + address, CAFile: ca, CertFile: clientCert, KeyFile: clientKey}
	connect := func(role string) *v1.Client {
		t.Helper()
		configured := settings
		configured.TokenFile = keys[role]
		client, closeClient, err := configured.Connect()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeClient)
		return client
	}
	developer := connect("developer")
	query := v1.TileQuery{World: cluster.config.World, Space: cluster.config.Space, Committed: true, Kind: kind, Width: 1, Height: 1}
	regional := v1.TileQuery{World: query.World, Space: query.Space, Level: 1, Width: 1, Height: 2,
		Committed: true, GroupAuthority: true, RegionalAuthority: true}
	caps, err := developer.Capabilities(cluster.ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.CommittedSpatialTileKindsQuery) ||
		!slices.Contains(caps.Queries, v1.SpatialRegionAuthorityCountsQuery) || len(caps.Spaces) != 1 ||
		!slices.Equal(caps.Spaces[0].CommittedSpatialTileKinds, []string{kind}) {
		t.Fatalf("scoped Developer missed actual type discovery: %+v / %v", caps, err)
	}
	cluster.spawn(cluster.west, kind, -8)
	waitFor(t, cluster.ctx, "authorized committed type publication", func(ctx context.Context) error {
		page, err := developer.SpatialTiles(ctx, query)
		if err != nil {
			return err
		}
		if !page.Matches(query, caps.InstanceID) || page.LogicalCount != 1 || page.Tiles[0].LogicalCount != 1 {
			return fmt.Errorf("wrong typed committed population: %+v", page)
		}
		return nil
	})
	region, err := developer.SpatialTiles(cluster.ctx, regional)
	want := []v1.SpatialAuthorityCount{{NodeID: "west", Count: 1}}
	if err != nil || !region.Matches(regional, caps.InstanceID) || !slices.Equal(region.AuthorityCounts, want) ||
		region.SpatialWorkerCounts == nil || !slices.Equal(region.SpatialWorkerCounts.Workers, want) {
		t.Fatalf("scoped Developer did not receive the bounded regional distribution: %+v %v", region, err)
	}
	if !slices.Contains(caps.Queries, v1.BoundaryGhostRegionsQuery) {
		t.Fatal("authorized Developer did not discover boundary density")
	}
	cluster.spawn(cluster.east, "boundary-density-subject", 2)
	waitFor(t, cluster.ctx, "production Developer receives a real boundary corridor", func(ctx context.Context) error {
		page, err := developer.WithInstance(caps.InstanceID).BoundaryGhostRegions(ctx, query.World, query.Space)
		if err != nil {
			return err
		}
		if len(page.Regions) != 1 || page.Sources[0].Status != "complete" || page.Regions[0].ReplicaCount == nil || *page.Regions[0].ReplicaCount != 1 {
			return fmt.Errorf("wrong actual boundary density: %+v", page)
		}
		return nil
	})
	for _, role := range []string{"viewer", "other-world"} {
		client := connect(role)
		if role == "viewer" {
			visible, err := client.Capabilities(cluster.ctx)
			if err != nil || slices.Contains(visible.Queries, v1.CommittedSpatialTileKindsQuery) ||
				slices.Contains(visible.Queries, v1.SpatialRegionAuthorityCountsQuery) ||
				slices.Contains(visible.Queries, v1.CommittedSpatialTileMoversQuery) ||
				slices.Contains(visible.Queries, v1.BoundaryGhostRegionsQuery) || len(visible.Spaces) != 1 ||
				len(visible.Spaces[0].CommittedSpatialTileKinds) != 0 {
				t.Fatalf("Viewer received classification policy: %+v / %v", visible, err)
			}
		}
		if _, err := client.SpatialTiles(cluster.ctx, query); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("unscoped %s received committed types: %v", role, err)
		}
		if _, err := client.SpatialTiles(cluster.ctx, regional); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("unscoped %s received regional authority or configured Worker population: %v", role, err)
		}
		movers := v1.TileQuery{World: query.World, Space: query.Space, Committed: true, Population: v1.TileCommittedMovers, Width: 1, Height: 1}
		if _, err := client.SpatialTiles(cluster.ctx, movers); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("unscoped %s received committed mover counts: %v", role, err)
		}
		if _, err := client.BoundaryGhostRegions(cluster.ctx, query.World, query.Space); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("unscoped %s received boundary density: %v", role, err)
		}
		if err := client.WatchSpatialTiles(cluster.ctx, query, func(v1.SpatialTileFrame, v1.SpatialTilePage) error {
			t.Fatal("unscoped stream received a frame")
			return nil
		}); !errors.Is(err, v1.ErrForbidden) {
			t.Fatalf("unscoped %s opened type stream: %v", role, err)
		}
	}
	cluster.eastProcess.stop()
	waitFor(t, cluster.ctx, "supplier loss marks the known corridor unavailable", func(ctx context.Context) error {
		page, err := developer.WithInstance(caps.InstanceID).BoundaryGhostRegions(ctx, query.World, query.Space)
		if err != nil {
			return err
		}
		if len(page.Regions) != 1 || page.Sources[0].Status != "partial" || page.Regions[0].ReplicaCount != nil {
			return fmt.Errorf("missing supplier did not produce absent coverage: %+v", page)
		}
		return nil
	})
	t.Log("Actual boundary corridor changed from one public replica to unavailable when the supplier stopped")
	t.Log("Actual durable type data was readable only with the scoped Developer credential; neither unauthorized client received an observation frame")
	t.Log("Both regional population distributions required scoped diagnostics; Viewer and other-World Developer returned forbidden")
}
