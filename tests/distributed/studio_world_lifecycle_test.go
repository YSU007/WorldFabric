package distributed_test

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
)

func TestManagementWorldCreationUsesDurableTopologyReceipt(t *testing.T) {
	c := startAuthorityCluster(t)
	for _, mode := range []string{"coupled", "sticky"} {
		t.Run(mode, func(t *testing.T) {
			config := c.config
			config.World = foundation.WorldID("fresh-lifecycle-" + mode)
			config.DurableStickyOwnership = mode == "sticky"
			data, err := json.Marshal(config)
			if err != nil {
				t.Fatal(err)
			}
			work := t.TempDir()
			configPath := filepath.Join(work, "mesh.json")
			if err := os.WriteFile(configPath, data, 0o600); err != nil {
				t.Fatal(err)
			}
			addresses := authorityAddresses(t, 5)
			directory := "http://" + addresses[0]
			coordinator := startService(t, work, "lifecycle-directory", c.coordinator, "-config", configPath,
				"-listen", addresses[0], "-id-file", filepath.Join(work, "entity-id"))
			waitHealthy(t, c.ctx, "lifecycle-directory", c.client, directory, coordinator)
			start := func(name, node string, index int) *serviceProcess {
				return startService(t, work, name, c.world, "-mesh", configPath, "-node", node, "-directory", directory,
					"-store", c.store, "-listen", addresses[index], "-management-listen", addresses[index+2])
			}
			west := start("fresh-west", "west", 1)
			east := start("fresh-east", "east", 2)
			waitHealthy(t, c.ctx, "fresh-west", c.client, "http://"+addresses[1], west)
			waitHealthy(t, c.ctx, "fresh-east", c.client, "http://"+addresses[2], east)
			created := make([]v1.Event, 0, 1)
			for i, name := range []foundation.NodeID{"west", "east"} {
				api, err := v1.NewClient("http://"+addresses[i+3], c.client)
				if err != nil {
					t.Fatal(err)
				}
				cap, err := api.Capabilities(c.ctx)
				if err != nil || !slices.Contains(cap.EventTypes, runtimeevents.WorldCreated) {
					t.Fatalf("missing world lifecycle capability on %s: %v", name, err)
				}
				page, err := api.Events(c.ctx, v1.EventQuery{World: config.World, Space: config.Space, Worker: name, Type: runtimeevents.WorldCreated})
				if err != nil {
					t.Fatal(err)
				}
				created = append(created, page.Events...)
			}
			if len(created) != 1 {
				t.Fatalf("expected one acknowledged topology initialization: %+v", created)
			}
			key := base64.RawURLEncoding.EncodeToString([]byte(authority.Namespace(config.World, config.Space)))
			kv, _ := failoverStore(t, config, []string{c.store})
			row, found, err := kv.Get(c.ctx, "authority/"+key+"/topology")
			if err != nil || !found || row.Revision <= 0 {
				t.Fatalf("expected real durable topology revision: %v, %v, %v", row.Revision, found, err)
			}
			event := created[0]
			payload, ok := event.Payload.(map[string]any)
			if !ok || payload["revision"] != strconv.FormatInt(row.Revision, 10) || payload["reason"] != "durable_topology_initialized" ||
				event.EventOrigin != v1.NativeRuntimeEvent || event.WorldID != config.World || event.TopologyVersion != 1 ||
				event.Timestamp.IsZero() || event.Timestamp.After(time.Now()) || event.SourceID == "" {
				t.Fatalf("event does not prove initial topology write at revision %d: %+v", row.Revision, event)
			}
			winner, index := west, 1
			if event.SourceID == "east" {
				winner, index = east, 2
			}
			winner.stop()
			reopened := start("reopened-"+string(event.SourceID), string(event.SourceID), index)
			waitHealthy(t, c.ctx, "reopened", c.client, "http://"+addresses[index], reopened)
			api, err := v1.NewClient("http://"+addresses[index+2], c.client)
			if err != nil {
				t.Fatal(err)
			}
			page, err := api.Events(c.ctx, v1.EventQuery{
				World: config.World, Space: config.Space, Worker: foundation.NodeID(event.SourceID), Type: runtimeevents.WorldCreated,
				After: v1.EventCursor{Generation: event.SourceGeneration, Sequence: event.Sequence},
			})
			if err != nil || len(page.Events) != 0 || !slices.Contains(page.Gap, "generation_changed") {
				t.Fatalf("opening a durable namespace should publish no new creation event: %+v, %v", page, err)
			}
			t.Logf("%s World created once by %s using durable revision %d, reopened in generation %s",
				mode, event.SourceID, row.Revision, page.Next.Generation)
		})
	}
}
