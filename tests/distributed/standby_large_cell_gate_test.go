package distributed_test

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/foundation"
)

// etcdPutGate delays matching writes or discards their successful responses.
// Only the Worker under test uses its endpoint.
type etcdPutGate struct {
	endpoint    string
	reached     chan struct{}
	armed       atomic.Bool
	dropped     chan struct{}
	canceled    chan struct{}
	release     chan struct{}
	releaseOnce sync.Once
}

func startEtcdPutGate(t *testing.T, upstream, keySuffix string, skip uint64, discardACK bool) *etcdPutGate {
	t.Helper()
	return startMatchingEtcdPutGate(t, upstream, func(key string) bool {
		return strings.HasSuffix(key, keySuffix)
	}, skip, discardACK)
}

func startMatchingEtcdPutGate(t *testing.T, upstream string, match func(string) bool, skip uint64, discardACK bool) *etcdPutGate {
	t.Helper()
	target, err := url.Parse(upstream)
	if err != nil {
		t.Fatal(err)
	}
	gate := &etcdPutGate{reached: make(chan struct{}), dropped: make(chan struct{}), canceled: make(chan struct{}), release: make(chan struct{})}
	closed := make(chan struct{})
	var reached, dropped, canceled sync.Once
	var matching atomic.Uint64
	reverse := httputil.NewSingleHostReverseProxy(target)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !gate.armed.Load() || r.URL.Path != "/v3/kv/txn" {
			reverse.ServeHTTP(w, r)
			return
		}
		const requestLimit = 2 << 20
		raw, err := io.ReadAll(io.LimitReader(r.Body, requestLimit+1))
		if err != nil || len(raw) > requestLimit {
			http.Error(w, "etcd test proxy could not read the transaction", http.StatusBadRequest)
			return
		}
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(raw))
		var txn struct {
			Success []struct {
				Put struct {
					Key []byte `json:"key"`
				} `json:"request_put"`
			} `json:"success"`
		}
		if err := json.Unmarshal(raw, &txn); err != nil {
			http.Error(w, "etcd test proxy could not decode the transaction", http.StatusBadRequest)
			return
		}
		for _, operation := range txn.Success {
			if !match(string(operation.Put.Key)) {
				continue
			}
			if matching.Add(1) <= skip {
				reverse.ServeHTTP(w, r)
				return
			}
			reached.Do(func() { close(gate.reached) })
			if discardACK {
				result := httptest.NewRecorder()
				reverse.ServeHTTP(result, r)
				var txn struct {
					Succeeded bool `json:"succeeded"`
				}
				if result.Code == http.StatusOK && json.Unmarshal(result.Body.Bytes(), &txn) == nil && txn.Succeeded {
					dropped.Do(func() { close(gate.dropped) })
					http.Error(w, "test discarded a successful topology confirmation", http.StatusBadGateway)
					return
				}
				maps.Copy(w.Header(), result.Header())
				w.WriteHeader(result.Code)
				_, _ = w.Write(result.Body.Bytes())
				return
			}
			select {
			case <-r.Context().Done():
				canceled.Do(func() { close(gate.canceled) })
			case <-closed:
			case <-gate.release:
				reverse.ServeHTTP(w, r)
			}
			return
		}
		reverse.ServeHTTP(w, r)
	}))
	gate.endpoint = server.URL
	t.Cleanup(func() {
		close(closed)
		server.Close()
	})
	return gate
}

func (g *etcdPutGate) allow() {
	g.armed.Store(false)
	g.releaseOnce.Do(func() { close(g.release) })
}

func (f *largeStandbyFixture) startSpare(processName, address, storeEndpoint string) *serviceProcess {
	f.t.Helper()
	return f.startStandbyWorker(processName, "spare-west", address, storeEndpoint)
}

func (f *largeStandbyFixture) startStandbyWorker(processName string, node foundation.NodeID, address, storeEndpoint string) *serviceProcess {
	f.t.Helper()
	endpoint := "http://" + address
	process := startService(f.t, f.work, processName, f.world,
		"-mesh", f.configPath, "-node", string(node), "-listen", address, "-advertise", endpoint,
		"-directory", f.directory, "-store", storeEndpoint)
	waitHealthy(f.t, f.ctx, processName, f.client, endpoint, process)
	return process
}
