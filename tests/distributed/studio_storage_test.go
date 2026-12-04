package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
)

func TestStudioObservesRealStorageEndpointOutageAndRecovery(t *testing.T) {
	cluster := startAuthorityCluster(t)
	address := authorityAddresses(t, 1)[0]
	cluster.westProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("west-storage-management", "west", cluster.store, "-management-listen", address)
	client, err := v1.NewClient("http://"+address, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(cluster.ctx)
	if err != nil {
		t.Fatal(err)
	}
	space := caps.Spaces[0].ID
	if _, err := client.Storage(cluster.ctx, "another-world", space); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("storage source crossed the requested World scope: %v", err)
	}
	healthy, err := client.Storage(cluster.ctx, caps.WorldID, space)
	if err != nil || healthy.Partial || healthy.Divergent || healthy.Configured != 1 || len(healthy.Endpoints) != 1 {
		t.Fatalf("unexpected probe of the real etcd: %+v %v", healthy, err)
	}
	member := healthy.Endpoints[0]
	request, err := http.NewRequestWithContext(cluster.ctx, http.MethodPost, cluster.store+"/v3/maintenance/status", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	raw, err := cluster.client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	var database struct {
		File  uint64 `json:"dbSize,string"`
		InUse uint64 `json:"dbSizeInUse,string"`
	}
	decodeErr := json.NewDecoder(raw.Body).Decode(&database)
	raw.Body.Close()
	if decodeErr != nil || raw.StatusCode != http.StatusOK || database.InUse == 0 || database.InUse > database.File ||
		member.DBSizeBytes != database.File || member.DBInUseBytes != database.InUse {
		t.Fatalf("reported database footprint %+v differs from etcd %+v (HTTP %d): %v", member, database, raw.StatusCode, decodeErr)
	}
	t.Logf("etcd database file=%d B, in use=%d B; Management matches independent raw status", database.File, database.InUse)
	if member.Connection != "responding" || member.ClusterID == 0 || member.MemberID == 0 ||
		member.LeaderID != member.MemberID || member.Version == "" || member.ProbeTimeNS <= 0 {
		t.Fatalf("missing real status from the configured etcd endpoint: %+v", member)
	}
	if membership := healthy.Membership; membership == nil || membership.ClusterID != member.ClusterID ||
		membership.SourceSlot != member.Slot || len(membership.Members) != 1 ||
		membership.Members[0] != (v1.StorageMember{ID: member.MemberID, Started: true}) {
		t.Fatalf("wanted true cluster membership from the same probe source: %+v", membership)
	}
	entity := cluster.spawn(cluster.west, "storage-latency", -8)
	cluster.awaitCommand(cluster.west, moveRequest("measure-runtime-storage-transaction", entity.Entity, -6))
	metrics, err := client.Diagnostics(cluster.ctx, caps.WorldID, space)
	if err != nil {
		t.Fatal(err)
	}
	timings := make(map[string]uint64)
	for _, metric := range metrics {
		if strings.HasPrefix(metric.Name, "storage.authority_txn.") {
			value, err := strconv.ParseUint(metric.Value, 10, 64)
			if err != nil || metric.Scope != "west" {
				t.Fatalf("invalid real storage transaction metric: %+v", metric)
			}
			timings[metric.Name] = value
		}
	}
	if timings["storage.authority_txn.completed"] == 0 || timings["storage.authority_txn.latest_duration"] == 0 ||
		timings["storage.authority_txn.total_duration"] < timings["storage.authority_txn.latest_duration"] {
		t.Fatalf("missing actual storage transaction measurements: %+v", timings)
	}
	handler := studio.New(cluster.ctx, client, nil, time.Second).Handler(http.NotFoundHandler())
	params := url.Values{"instance": {caps.InstanceID}, "world": {string(caps.WorldID)}, "space": {string(space)}}
	endpoint := "http://127.0.0.1/studio/v1/storage?" + params.Encode()
	params.Set("instance", "another-generation")
	wrong := httptest.NewRecorder()
	handler.ServeHTTP(wrong, httptest.NewRequest(http.MethodGet, "http://127.0.0.1/studio/v1/storage?"+params.Encode(), nil))
	if wrong.Code != http.StatusNotFound {
		t.Fatalf("storage handler did not isolate the selected instance: %d", wrong.Code)
	}
	read := func(ctx context.Context) (v1.StorageReport, error) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, endpoint, nil).WithContext(ctx)
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK || strings.Contains(recorder.Body.String(), cluster.store) {
			return v1.StorageReport{}, fmt.Errorf("storage response status %d did not preserve scope and redaction", recorder.Code)
		}
		var out v1.StorageReport
		err := json.NewDecoder(recorder.Body).Decode(&out)
		return out, err
	}
	cluster.storeProcess.stop()
	waitFor(t, cluster.ctx, "Studio reports the actual storage outage", func(ctx context.Context) error {
		out, err := read(ctx)
		if err != nil {
			return err
		}
		if len(out.Endpoints) != 1 || out.Endpoints[0].Connection != "unavailable" || !out.Partial ||
			out.Endpoints[0].MemberID != 0 || out.Endpoints[0].DBSizeBytes != 0 || out.Endpoints[0].DBInUseBytes != 0 || out.Membership != nil || !out.SampledAt.After(healthy.SampledAt) {
			return fmt.Errorf("old or unavailable storage information was presented as fresh: %+v", out)
		}
		return nil
	})
	cluster.storeProcess = cluster.startEtcd("management-storage-recovery")
	waitFor(t, cluster.ctx, "Studio rediscovers the configured storage after restart", func(ctx context.Context) error {
		out, err := read(ctx)
		if err != nil {
			return err
		}
		if len(out.Endpoints) != 1 || out.Endpoints[0].Connection != "responding" || out.Partial ||
			out.Endpoints[0].MemberID != member.MemberID || out.Endpoints[0].ClusterID != member.ClusterID ||
			out.Endpoints[0].DBInUseBytes == 0 || out.Endpoints[0].DBInUseBytes > out.Endpoints[0].DBSizeBytes ||
			out.Membership == nil || len(out.Membership.Members) != 1 || out.Membership.Members[0].ID != member.MemberID {
			return fmt.Errorf("waiting for the same storage member after recovery: %+v", out)
		}
		return nil
	})
}
