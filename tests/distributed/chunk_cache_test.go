package distributed_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/protocol/mesh"
)

type chunkSnapshotKey struct{}

type chunkStorageSnapshot struct {
	hinted, unchanged bool
	bodyBytes         int
	payloadBytes      int
}

// Use a real etcd HTTP gateway and measure only the exact read for the
// designated Chunk. The relay can isolate just the reading Worker.
func TestNativeChunkCacheRequiresCurrentStoreProof(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.ChunkCacheBytes = 512 << 10
		config.AdminToken = "native-chunk-admin"
	})
	backend, err := url.Parse(c.store)
	if err != nil {
		t.Fatal(err)
	}
	snapshots := make(chan chunkStorageSnapshot, 16)
	var unavailable atomic.Bool
	proxy := httputil.NewSingleHostReverseProxy(backend)
	proxy.ModifyResponse = func(response *http.Response) error {
		hinted, measured := response.Request.Context().Value(chunkSnapshotKey{}).(bool)
		if !measured || response.StatusCode != http.StatusOK {
			return nil
		}
		raw, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
		response.Body.Close()
		if err != nil || len(raw) == 4<<20 {
			return fmt.Errorf("read bounded native chunk transaction: %w", err)
		}
		response.Body = io.NopCloser(bytes.NewReader(raw))
		var reply struct {
			Succeeded bool `json:"succeeded"`
			Responses []struct {
				Range struct {
					Rows []struct {
						Value []byte `json:"value"`
					} `json:"kvs"`
				} `json:"response_range"`
			} `json:"responses"`
		}
		if err := json.Unmarshal(raw, &reply); err != nil || len(reply.Responses) != 2 || len(reply.Responses[1].Range.Rows) > 1 {
			return fmt.Errorf("unexpected exact chunk transaction: %v", err)
		}
		sample := chunkStorageSnapshot{hinted: hinted, unchanged: hinted && reply.Succeeded, bodyBytes: len(raw)}
		if rows := reply.Responses[1].Range.Rows; len(rows) == 1 {
			sample.payloadBytes = len(rows[0].Value)
		}
		select {
		case snapshots <- sample:
			return nil
		default:
			return fmt.Errorf("too many exact chunk snapshots")
		}
	}
	readerStore := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if unavailable.Load() {
			http.Error(w, "isolated fixture store link", http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/v3/kv/txn" {
			body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
			if err != nil || len(body) == 4<<20 {
				http.Error(w, "invalid fixture transaction", http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			var txn struct {
				Compare []json.RawMessage `json:"compare"`
				Success []struct {
					Range struct {
						Key []byte `json:"key"`
					} `json:"request_range"`
				} `json:"success"`
			}
			if json.Unmarshal(body, &txn) == nil && len(txn.Success) == 2 &&
				strings.HasSuffix(string(txn.Success[0].Range.Key), "/chunks/grid") &&
				strings.HasSuffix(string(txn.Success[1].Range.Key), "/chunks/0/0") {
				r = r.WithContext(context.WithValue(r.Context(), chunkSnapshotKey{}, len(txn.Compare) > 0))
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(readerStore.Close)

	c.eastProcess.stop()
	c.eastProcess = c.startWorkerAtStore("east-with-chunk-probe", "east", readerStore.URL)
	id := world.ChunkID{World: c.config.World, Space: c.config.Space}
	previous := foundation.Version(0)
	write := func(value byte) []byte {
		t.Helper()
		data := bytes.Repeat([]byte{value}, 128<<10)
		var result mesh.ChunkWriteResponse
		err := c.adminCall(c.ctx, c.west, mesh.ChunkWritePath,
			mesh.ChunkWriteRequest{ID: id, Expected: previous, Data: data}, &result)
		if err != nil || result.Version != previous+1 {
			t.Fatalf("write version after %d: %+v, %v", previous, result, err)
		}
		previous = result.Version
		return data
	}
	read := func(want []byte, hinted, unchanged bool) chunkStorageSnapshot {
		t.Helper()
		var result mesh.ChunkReadResponse
		err := c.call(c.ctx, c.east, mesh.ChunkReadPath, mesh.ChunkReadRequest{ID: id}, &result)
		if err != nil || result.ID != id || result.Version != previous || !bytes.Equal(result.Data, want) {
			t.Fatalf("chunk read version %d: %+v, bytes=%d, %v", previous, result.ID, len(result.Data), err)
		}
		var sample chunkStorageSnapshot
		select {
		case sample = <-snapshots: // Queued before the real HTTP result returns.
		default:
			t.Fatal("expected one exact store snapshot for the chunk read")
		}
		expectedPayload := len(want) + 8
		if unchanged {
			expectedPayload = 0
		}
		if sample.hinted != hinted || sample.unchanged != unchanged || sample.payloadBytes != expectedPayload {
			t.Fatalf("unexpected native KV read for version %d: %+v", previous, sample)
		}
		return sample
	}

	first := write('a')
	cold := read(first, false, false)
	hot := read(first, true, true)
	second := write('b')
	refreshed := read(second, true, false)
	_ = read(second, true, true)
	unavailable.Store(true)
	third := write('c')
	if err := c.call(c.ctx, c.east, mesh.ChunkReadPath, mesh.ChunkReadRequest{ID: id}, nil); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("a cached old payload masked loss of its required store proof: %v", err)
	}
	unavailable.Store(false)
	_ = read(third, true, false)
	if hot.bodyBytes >= 4096 || cold.bodyBytes <= len(first) || refreshed.bodyBytes <= len(second) {
		t.Fatalf("unexpected wire sizes for current, cold and changed chunk data: %d/%d/%d", hot.bodyBytes, cold.bodyBytes, refreshed.bodyBytes)
	}
	t.Logf("real etcd exact read bytes cold=%d proved_unchanged=%d refreshed=%d; sampled cache account and fail-closed reads through remote version 3",
		cold.bodyBytes, hot.bodyBytes, refreshed.bodyBytes)
}
