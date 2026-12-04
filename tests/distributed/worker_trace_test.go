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
	"slices"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/profilemesh"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/slg"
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
			management := authorityAddresses(t, 2)
			collector := startTracedWorkers(t, c, tc.ready, []string{payload, base64.StdEncoding.EncodeToString([]byte(payload))},
				[]string{"-management-listen", management[0], "-management-traces"}, []string{"-management-listen", management[1], "-management-traces"})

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
				traced, err = collector.handoffTrace("world.tick", tc.handoff)
				return err
			})
			for i, worker := range []foundation.NodeID{"west", "east"} {
				client, err := v1.NewClient("http://"+management[i], c.client)
				if err != nil {
					t.Fatal(err)
				}
				_, err = client.Trace(c.ctx, v1.TraceQuery{World: "other-world", Space: c.config.Space, Worker: worker, TraceID: traced})
				if !errors.Is(err, v1.ErrNotFound) {
					t.Fatalf("trace crossed the world boundary for %s: %v", worker, err)
				}
				waitFor(t, c.ctx, "management event/OTLP span join for "+string(worker), func(ctx context.Context) error {
					report, err := client.Trace(ctx, v1.TraceQuery{World: c.config.World, Space: c.config.Space, Worker: worker, TraceID: traced})
					if err != nil {
						return err
					}
					if len(report.Spans) == 0 || len(report.Sources) != 1 || report.Sources[0].WorkerID != worker {
						return fmt.Errorf("no retained spans for %s and trace %s", worker, traced)
					}
					analysis := report.Analysis
					if report.Sources[0].Sampling != "parent-based-all-local-roots" || analysis == nil ||
						analysis.Method != v1.CriticalPathMethod || len(analysis.Path) == 0 || analysis.RootSpanID != analysis.Path[0] ||
						analysis.CoveredDurationNS < 0 || analysis.CoveredDurationNS > analysis.RootDurationNS {
						return fmt.Errorf("invalid observed path or sampling from %s: %+v", worker, analysis)
					}
					if worker == "east" && !slices.Contains(analysis.Limitations, "missing-parent") {
						return fmt.Errorf("partial east capture did not mark its remote parent: %+v", analysis)
					}
					for _, spanID := range analysis.Path {
						if !slices.ContainsFunc(report.Spans, func(span v1.TraceSpan) bool { return span.ID == spanID }) {
							return fmt.Errorf("analysis returned a span outside the retained capture: %s", spanID)
						}
					}
					foundTransaction := false
					for _, span := range report.Spans {
						if span.Name == "authority.transaction" && span.ParentID != "" && span.EndTimeNS >= span.StartTimeNS {
							foundTransaction = true
							break
						}
					}
					if !foundTransaction {
						return fmt.Errorf("no instrumented authority transaction on %s", worker)
					}
					page, err := client.Events(ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space, Worker: worker,
						Entity: spawned.Entity, TraceID: traced})
					if err != nil {
						return err
					}
					var correlation string
					for _, event := range page.Events {
						if event.Type == "authority.handoff.stage" && event.MigrationID != "" {
							correlation = event.CorrelationID
							break
						}
					}
					if correlation == "" {
						return fmt.Errorf("no native handoff correlation on %s", worker)
					}
					related, err := client.Events(ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space,
						Worker: worker, CorrelationID: correlation})
					if err != nil || !slices.ContainsFunc(related.Events, func(event v1.Event) bool {
						return event.TraceID == traced && event.EntityID == spawned.Entity && event.CorrelationID == correlation
					}) {
						return fmt.Errorf("correlation did not resolve the retained native event on %s: %v", worker, err)
					}
					collector.mu.Lock()
					defer collector.mu.Unlock()
					for _, event := range page.Events {
						span := collector.spans[workerTraceKey{event.TraceID, event.SpanID}]
						if span.worker != string(worker) || event.MigrationID == "" || event.EventOrigin != v1.NativeRuntimeEvent {
							continue
						}
						for _, row := range report.Spans {
							if row.ID == event.SpanID && row.Name == span.Name && row.ParentID == span.Parent {
								return nil
							}
						}
					}
					return fmt.Errorf("no native event references an exported span: %+v", page)
				})
			}
			t.Logf("verified exported Tick → entity_jobs → %s → peer client → east %s in trace %s",
				tc.handoff, tc.ready, traced)
		})
	}
}

func TestNativeHybridHandoffUsesCorrectTraceRoot(t *testing.T) {
	const ready = "/internal/v2/ready"
	for _, tc := range []struct {
		name, root   string
		motion, poll time.Duration
		combined     bool
	}{
		{name: "event_only", root: "world.event_poll", motion: 4 * time.Second, poll: 125 * time.Millisecond},
		{name: "combined", root: "world.tick", motion: 2 * time.Second, poll: 2 * time.Second, combined: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
			c := startAuthorityCluster(t, func(config *mesh.Config) {
				config.SimulationMode = simulation.Hybrid
				config.TickInterval, config.HybridEventInterval = tc.motion, tc.poll
				config.HybridCoalesceDue = tc.combined
				config.ScopedWorkIndex = true
				config.RevisionedWorkIndex = true
			})
			ops := authorityAddresses(t, 1)[0]
			collector := startTracedWorkers(t, c, ready, nil, []string{"-ops-listen", ops}, nil)
			runtime, err := profilemesh.New(c.config, []string{c.west}, c.client)
			if err != nil {
				t.Fatal(err)
			}
			store := geometryAuthorityStore(c)
			mover, err := runtime.Spawn(c.ctx, entity.Spec{
				Kind: "trace-motion-witness", Position: foundation.Vec2{X: -16, Y: -2}, Velocity: foundation.Vec2{X: 1},
			})
			if err != nil {
				t.Fatal(err)
			}
			beforeMotion := failoverRecord(t, c.ctx, store, mover)
			config := slg.DefaultConfig()
			config.Bounds, config.ChunkSize = c.config.Bounds, c.config.ChunkSize
			strategy, err := slg.New(runtime, config)
			if err != nil {
				t.Fatal(err)
			}
			const alliance = "blue"
			troop, err := strategy.AddTroop(c.ctx, alliance, "traced timer", foundation.Vec2{X: -1, Y: 2}, 15)
			if err != nil {
				t.Fatal(err)
			}
			destination := foundation.Vec2{X: 1, Y: 2}
			if err := strategy.March(c.ctx, alliance, slg.MarchRequest{
				ID: "trace-hybrid-arrival", Troop: troop, Speed: 4, Waypoints: []foundation.Vec2{destination},
			}); err != nil {
				t.Fatal(err)
			}
			pendingTroop := failoverRecord(t, c.ctx, store, troop)
			if pendingTroop.Authority.Node != "west" || len(pendingTroop.Timers) != 1 {
				t.Fatalf("fixture did not persist the source arrival timer: %+v", pendingTroop)
			}
			handoff := awaitHybridHandoff(t, c, store, pendingTroop, destination)
			if len(handoff.Timers) != 0 || handoff.State.ViewVersion != pendingTroop.State.ViewVersion+1 {
				t.Fatalf("traced event did not apply one durable arrival: %+v", handoff)
			}
			var trace string
			waitFor(t, c.ctx, "exported Hybrid handoff anchored at "+tc.root, func(context.Context) error {
				var err error
				trace, err = collector.handoffTrace(tc.root, "world.handoff")
				return err
			})
			var counts hybridCadenceCounts
			waitFor(t, c.ctx, "finished Hybrid pass publishes its matching counters", func(ctx context.Context) error {
				var err error
				counts, err = scrapeHybridCadences(ctx, c.client, "http://"+ops)
				if err != nil {
					return err
				}
				if tc.combined {
					if counts.ticks > 1 || counts.events > 1 || counts.combined > 1 {
						t.Fatalf("Tick-rooted timer exceeded one combined pass: %+v", counts)
					}
					if counts != (hybridCadenceCounts{ticks: 1, events: 1, combined: 1, reportsCombined: true}) {
						return fmt.Errorf("waiting for one completed combined pass: %+v", counts)
					}
				} else {
					if counts.ticks != 0 || counts.reportsCombined {
						t.Fatalf("event-rooted handoff escaped the event-only window: %+v", counts)
					}
					if counts.events == 0 {
						return fmt.Errorf("event-only pass did not finish: %+v", counts)
					}
				}
				return nil
			})
			afterMotion := failoverRecord(t, c.ctx, store, mover)
			expectedPosition, expectedVersion := beforeMotion.State.Position, beforeMotion.State.ViewVersion
			if tc.combined {
				expectedPosition.X += tc.motion.Seconds()
				expectedVersion++
			}
			if afterMotion.State.Position != expectedPosition || afterMotion.State.ViewVersion != expectedVersion {
				t.Fatalf("traced pass did not match its expected motion effect: %+v", afterMotion)
			}
			verifyCadenceEvent(t, c.ctx, store, pendingTroop, handoff)
			t.Logf("verified %s → entity_jobs → handoff → peer client → east Ready in trace %s, source counters %+v", tc.root, trace, counts)
		})
	}
}

func startTracedWorkers(t *testing.T, c *authorityCluster, ready string, markers []string, westArgs, eastArgs []string) *workerTraceCollector {
	t.Helper()
	c.westProcess.stop()
	c.eastProcess.stop()
	collector := &workerTraceCollector{
		spans:     make(map[workerTraceKey]workerTraceSpan),
		instances: make(map[string]string),
		private:   append([]string{c.config.Secret, c.config.ClientToken}, markers...),
		ready:     "POST " + ready,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /west/v1/traces", collector.receive("west"))
	mux.HandleFunc("POST /east/v1/traces", collector.receive("east"))
	sink := httptest.NewServer(mux)
	t.Cleanup(sink.Close)
	c.westProcess = c.startWorkerAtStore("west-otlp", "west", c.store, append([]string{"-otlp-traces", sink.URL + "/west/v1/traces"}, westArgs...)...)
	c.eastProcess = c.startWorkerAtStore("east-otlp", "east", c.store, append([]string{"-otlp-traces", sink.URL + "/east/v1/traces"}, eastArgs...)...)
	return collector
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

func (c *workerTraceCollector) handoffTrace(rootName, handoffName string) (string, error) {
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
		root := c.spans[workerTraceKey{ready.Trace, jobs.Parent}]
		if client.worker != "west" || client.Name != "POST" || client.Kind != clientSpan || !client.httpOK() ||
			handoff.worker != "west" || handoff.Name != handoffName || handoff.Kind != internalSpan ||
			jobs.worker != "west" || jobs.Name != "world.tick.entity_jobs" || jobs.Kind != internalSpan ||
			root.worker != "west" || root.Name != rootName || root.Kind != internalSpan || root.Parent != "" {
			continue
		}
		pending := map[string]bool{"world.tick.sample": true, "world.tick.motion_batch": true, "world.tick.publish": true}
		for _, stage := range c.spans {
			if stage.worker == "west" && stage.Trace == root.Trace && stage.Parent == root.ID && stage.Kind == internalSpan {
				delete(pending, stage.Name)
			}
		}
		if len(pending) == 0 {
			return root.Trace, nil
		}
	}
	return "", fmt.Errorf("no complete %s → %s chain in %d collected spans", rootName, handoffName, len(c.spans))
}
