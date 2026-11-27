package distributed_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestWorkerTickTraceAcrossNativeHandoff(t *testing.T) {
	for _, tc := range []struct {
		name    string
		batch   bool
		handoff string
		ready   string
	}{
		{name: "scalar", handoff: "world.handoff", ready: "/internal/v2/ready"},
		{name: "batch", batch: true, handoff: "world.handoff.batch", ready: "/internal/v3/ready-batch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
			const (
				interval = 500 * time.Millisecond
				secret   = "worker-trace-peer-private-marker"
				payload  = "worker-trace-entity-private-marker"
			)
			c := startAuthorityCluster(t, func(config *mesh.Config) {
				config.TickInterval = interval
				config.DurableHandoffBatch = tc.batch
				config.ScopedWorkIndex = true
				config.RevisionedWorkIndex = true
				config.Secret = secret
			})
			c.westProcess.stop()
			c.eastProcess.stop()
			collector := &workerTraceCollector{
				spans:     make(map[workerTraceKey]workerTraceSpan),
				instances: make(map[string]string),
				private:   []string{secret, c.config.ClientToken, payload, base64.StdEncoding.EncodeToString([]byte(payload))},
				ready:     "POST " + tc.ready,
			}
			mux := http.NewServeMux()
			mux.HandleFunc("POST /west/v1/traces", collector.receive("west"))
			mux.HandleFunc("POST /east/v1/traces", collector.receive("east"))
			sink := httptest.NewServer(mux)
			t.Cleanup(sink.Close)
			c.startWorkerAtStore("west-otlp", "west", c.store, "-otlp-traces", sink.URL+"/west/v1/traces")
			c.startWorkerAtStore("east-otlp", "east", c.store, "-otlp-traces", sink.URL+"/east/v1/traces")

			var spawned mesh.Authority
			if err := c.call(c.ctx, c.west, "/v1/spawn", entity.Spec{
				Kind: "trace-mover", Position: foundation.Vec2{X: -.5},
				Components: map[string]entity.Component{"private": {Data: []byte(payload)}},
			}, &spawned); err != nil {
				t.Fatal(err)
			}
			requireAuthority(t, spawned, spawned.Entity, "west", 1)
			store := geometryAuthorityStore(c)
			before, err := store.GetActive(c.ctx, spawned.Entity)
			if err != nil || before.Authority != spawned || before.Fencing == "" {
				t.Fatalf("spawn did not persist an active, fenced west authority: %+v, %v", before.Authority, err)
			}
			startMotion := mesh.CommandRequest{ID: "start-traced-tick",
				Command: entity.Command{Target: spawned.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}},
			}
			if resolved := c.awaitCommand(c.west, startMotion); resolved != spawned {
				t.Fatalf("velocity command changed authority before Tick: %+v", resolved)
			}
			waitFor(t, c.ctx, "durable authority in east after Tick", func(ctx context.Context) error {
				row, err := store.GetActive(ctx, spawned.Entity)
				if err != nil {
					return err
				}
				move := row.Migration
				if row.Authority.Node != "east" || row.Authority.Cell != "east" || row.Authority.Epoch != spawned.Epoch+1 ||
					row.Fencing == "" || row.Fencing == before.Fencing || move == nil ||
					(move.Stage != authority.Committed && move.Stage != authority.Forwarding) ||
					move.Destination.Position != (foundation.Vec2{X: .5}) || move.TargetFencing != row.Fencing ||
					string(row.State.Components["private"].Data) != payload {
					return fmt.Errorf("entity %d still lacks the expected committed Tick handoff: authority=%+v", spawned.Entity, row.Authority)
				}
				return nil
			})
			var traced string
			waitFor(t, c.ctx, "causal OTLP chain from west Tick through east Ready", func(context.Context) error {
				var err error
				traced, err = collector.handoffTrace(tc.handoff)
				return err
			})
			t.Logf("verified exported Tick → entity_jobs → %s → peer client → east %s in trace %s",
				tc.handoff, tc.ready, traced)
		})
	}
}

type workerTraceAttribute struct {
	Key   string `json:"key"`
	Value struct {
		Text string `json:"stringValue"`
		Int  int    `json:"intValue,string"`
	} `json:"value"`
}

type workerTraceKey struct{ trace, span string }

type workerTraceSpan struct {
	worker     string
	Trace      string                 `json:"traceId"`
	ID         string                 `json:"spanId"`
	Parent     string                 `json:"parentSpanId"`
	Name       string                 `json:"name"`
	Kind       int                    `json:"kind"`
	Flags      uint32                 `json:"flags"`
	Attributes []workerTraceAttribute `json:"attributes"`
}

type workerTracePayload struct {
	Batches []struct {
		Resource struct {
			Attributes []workerTraceAttribute `json:"attributes"`
		} `json:"resource"`
		Scopes []struct {
			Spans []workerTraceSpan `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

type workerTraceCollector struct {
	mu        sync.Mutex
	spans     map[workerTraceKey]workerTraceSpan
	instances map[string]string
	err       error
	private   []string
	ready     string
}

func (c *workerTraceCollector) receive(worker string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		err := c.record(worker, r)
		if err != nil {
			c.mu.Lock()
			if c.err == nil {
				c.err = err
			}
			c.mu.Unlock()
			http.Error(w, "invalid OTLP test payload", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, "{}")
	}
}

func (c *workerTraceCollector) record(worker string, r *http.Request) error {
	const bodyLimit, spanLimit = 1 << 20, 4096
	raw, err := io.ReadAll(io.LimitReader(r.Body, bodyLimit+1))
	if r.Header.Get("Content-Type") != "application/json" || err != nil || len(raw) > bodyLimit {
		return errors.New("invalid or oversized OTLP body")
	}
	for _, sensitive := range c.private {
		if sensitive != "" && bytes.Contains(raw, []byte(sensitive)) {
			return errors.New("OTLP export included a private marker")
		}
	}
	var payload workerTracePayload
	if err := json.Unmarshal(raw, &payload); err != nil || len(payload.Batches) == 0 {
		return fmt.Errorf("invalid OTLP spans: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, batch := range payload.Batches {
		var service, instance string
		for _, attribute := range batch.Resource.Attributes {
			switch attribute.Key {
			case "service.name":
				service = attribute.Value.Text
			case "service.instance.id":
				instance = attribute.Value.Text
			}
		}
		if service != "worldd" || len(instance) != 36 {
			return fmt.Errorf("invalid worldd resource at %s, got service %q, instance %q", worker, service, instance)
		}
		for name, previous := range c.instances {
			if (name == worker) != (previous == instance) {
				return errors.New("OTLP instance ID changed for a live Worker or is shared by both Workers")
			}
		}
		c.instances[worker] = instance
		for _, scope := range batch.Scopes {
			for _, span := range scope.Spans {
				if len(c.spans) >= spanLimit {
					return errors.New("OTLP test collector span limit exceeded")
				}
				if len(span.Trace) != 32 || len(span.ID) != 16 {
					return fmt.Errorf("invalid OTLP trace/span ID for %q", span.Name)
				}
				span.worker = worker
				c.spans[workerTraceKey{span.Trace, span.ID}] = span
			}
		}
	}
	return nil
}

func (s workerTraceSpan) httpOK() bool {
	for _, attr := range s.Attributes {
		if attr.Key == "http.response.status_code" {
			return attr.Value.Int == http.StatusOK
		}
	}
	return false
}

func (c *workerTraceCollector) handoffTrace(handoffName string) (string, error) {
	const (
		internalSpan = 1
		serverSpan   = 2
		clientSpan   = 3
		remoteParent = (1 << 8) | (1 << 9)
	)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return "", c.err
	}
	for _, ready := range c.spans {
		if ready.worker != "east" || ready.Name != c.ready || ready.Kind != serverSpan || !ready.httpOK() ||
			ready.Flags&remoteParent != remoteParent {
			continue
		}
		client := c.spans[workerTraceKey{ready.Trace, ready.Parent}]
		handoff := c.spans[workerTraceKey{ready.Trace, client.Parent}]
		jobs := c.spans[workerTraceKey{ready.Trace, handoff.Parent}]
		tick := c.spans[workerTraceKey{ready.Trace, jobs.Parent}]
		if client.worker != "west" || client.Name != "POST" || client.Kind != clientSpan || !client.httpOK() ||
			handoff.worker != "west" || handoff.Name != handoffName || handoff.Kind != internalSpan ||
			jobs.worker != "west" || jobs.Name != "world.tick.entity_jobs" || jobs.Kind != internalSpan ||
			tick.worker != "west" || tick.Name != "world.tick" || tick.Kind != internalSpan || tick.Parent != "" {
			continue
		}
		pending := map[string]bool{"world.tick.sample": true, "world.tick.motion_batch": true, "world.tick.publish": true}
		for _, stage := range c.spans {
			if stage.worker == "west" && stage.Trace == tick.Trace && stage.Parent == tick.ID && stage.Kind == internalSpan {
				delete(pending, stage.Name)
			}
		}
		if len(pending) == 0 {
			return tick.Trace, nil
		}
	}
	return "", fmt.Errorf("no complete %s chain in %d collected spans", handoffName, len(c.spans))
}
