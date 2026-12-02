package meshnode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestLeaderReadPreferenceRunsWithWorkerContext(t *testing.T) {
	t.Run("read", func(t *testing.T) { testLeaderPreferenceRunsWithWorkerContext(t, false) })
	t.Run("read and write", func(t *testing.T) { testLeaderPreferenceRunsWithWorkerContext(t, true) })
}

func testLeaderPreferenceRunsWithWorkerContext(t *testing.T, writes bool) {
	t.Helper()
	client := &http.Client{Transport: readyTransport(func(request *http.Request) (*http.Response, error) {
		defer request.Body.Close()
		var body string
		switch {
		case request.URL.Path == "/v3/maintenance/status":
			body = fmt.Sprintf(`{"header":{"cluster_id":"1","member_id":%q,"raft_term":"3"},"leader":"2"}`, request.URL.Host)
		case request.URL.Path == "/v3/kv/txn" && request.URL.Host == "2" && writes:
			body = `{"header":{"revision":"9"},"succeeded":true,"responses":[{}]}`
		default:
			return nil, fmt.Errorf("unexpected store request: %s", request.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	store, err := authoritykv.NewEtcd([]string{"http://1", "http://2", "http://3"}, client)
	if err != nil {
		t.Fatal(err)
	}
	cache := meshreplica.NewCache(1, time.Minute)
	node := &Node{config: mesh.Config{TickInterval: time.Hour, EtcdLeaderWritePreference: writes},
		cache: cache, leaderReadStore: store}
	metric := func(n *Node) string {
		var out bytes.Buffer
		n.WriteMetrics(&out)
		return out.String()
	}
	const (
		active       = "dwe_world_etcd_leader_read_hint_active"
		writeActive  = "dwe_world_etcd_leader_write_hint_active"
		writeEnabled = "dwe_world_etcd_leader_write_preference_enabled"
		writeAcks    = "dwe_world_etcd_leader_preferred_write_acks_total"
	)
	if strings.Contains(metric(&Node{cache: cache}), active) || !strings.Contains(metric(node), "\n"+active+" 0\n") {
		t.Fatal("leader hint metric does not distinguish unconfigured and configured-but-inactive Workers")
	}
	if writes {
		if !strings.Contains(metric(node), "\n"+writeEnabled+" 1\n") ||
			!strings.Contains(metric(node), "\n"+writeActive+" 0\n") ||
			!strings.Contains(metric(node), "\n"+writeAcks+" 0\n") {
			t.Fatal("write opt-in must be observable before the first leader hint")
		}
	} else if strings.Contains(metric(node), writeEnabled) || strings.Contains(metric(node), writeActive) || strings.Contains(metric(node), writeAcks) {
		t.Fatal("read-only leader preference reported write metrics")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- node.Run(ctx) }()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !store.LeaderReadHintActive() {
		select {
		case <-ctx.Done():
			t.Fatal("Worker did not start its configured leader poller")
		case <-ticker.C:
		}
	}
	if !strings.Contains(metric(node), "\n"+active+" 1\n") {
		t.Fatal("metric did not report an active leader hint")
	}
	if store.LeaderWriteHintActive() != writes ||
		(writes && !strings.Contains(metric(node), "\n"+writeActive+" 1\n")) {
		t.Fatal("Worker did not apply the configured write preference to the store")
	}
	if writes {
		ok, err := store.Transact(ctx, nil, []authoritykv.Write{{Key: "k", Data: []byte("v")}})
		if err != nil || !ok || !strings.Contains(metric(node), "\n"+writeAcks+" 1\n") {
			t.Fatalf("preferred write acknowledgement not reflected in metrics, applied=%t error=%v", ok, err)
		}
	}
	cancel()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) || store.LeaderReadHintActive() || store.LeaderWriteHintActive() {
			t.Fatalf("Worker returned %v and retained the hint: %v", err, store.LeaderReadHintActive())
		}
	case <-time.After(time.Second):
		t.Fatal("Worker did not join the leader poller on cancellation")
	}
}
