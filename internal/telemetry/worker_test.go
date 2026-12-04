package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

type capturedWorkerTraces struct {
	mu    sync.Mutex
	spans []traceSpan
}

func workerTraceCollector(t *testing.T) (*Telemetry, *capturedWorkerTraces) {
	t.Helper()
	capture := &capturedWorkerTraces{}
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if strings.Contains(string(raw), "private-fixture") {
			t.Error("OTLP payload leaked an error, route or operation value")
		}
		var payload exportRequest
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Error(err)
			return
		}
		capture.mu.Lock()
		for _, service := range payload.ResourceSpans {
			for _, group := range service.ScopeSpans {
				capture.spans = append(capture.spans, group.Spans...)
			}
		}
		capture.mu.Unlock()
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(collector.Close)
	telemetry, err := New("worldd", collector.URL+"/v1/traces")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTelemetry(t, telemetry) })
	return telemetry, capture
}

func (c *capturedWorkerTraces) byName(t *testing.T) map[string]traceSpan {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	byName := make(map[string]traceSpan, len(c.spans))
	for _, span := range c.spans {
		if _, duplicate := byName[span.Name]; duplicate {
			t.Fatalf("duplicate span %q", span.Name)
		}
		if span.StartTime <= 0 || span.EndTime < span.StartTime {
			t.Fatalf("invalid span duration: %+v", span)
		}
		byName[span.Name] = span
	}
	return byName
}

func TestWorkerTracingDisabledPreservesContextWithoutAllocation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	disabled, err := New("worldd", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, capture := range []*Telemetry{nil, disabled} {
		allocations := testing.AllocsPerRun(100, func() {
			registered := capture.WithWorkerTracing(ctx)
			next, finish := capture.StartWorkerSpan(registered, "world.tick")
			nextViaContext, finishViaContext := StartWorkerSpan(registered, "world.tick")
			if registered != ctx || next != ctx || nextViaContext != ctx {
				t.Fatal("disabled tracing replaced the original context")
			}
			finish(nil)
			finishViaContext(nil)
		})
		if allocations != 0 {
			t.Fatalf("disabled tracing allocated %g times per pair of calls", allocations)
		}
	}
}

func TestWorkerTraceContinuesThroughStageAndHTTPClient(t *testing.T) {
	telemetry, capture := workerTraceCollector(t)
	in := telemetry.WithWorkerTracing(context.Background())
	if in == context.Background() || telemetry.WithWorkerTracing(in) != in {
		t.Fatal("Worker tracing was not attached once to the run context")
	}
	tick, endTick := StartWorkerSpan(in, "world.tick")
	stage, endStage := telemetry.StartWorkerSpan(tick, "world.tick.sample")
	skipped, endSkipped := StartWorkerSpan(stage, "private-fixture")
	if skipped != stage {
		t.Fatal("unexpected operation replaced the active trace")
	}
	endSkipped(nil)

	received := make(chan spanContext, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- parseTraceparent(r.Header.Get("Traceparent"))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer backend.Close()
	request, err := http.NewRequestWithContext(stage, http.MethodGet, backend.URL+"/private-fixture", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := telemetry.Client(backend.Client()).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	wire := <-received
	var finishers sync.WaitGroup
	for range 8 {
		finishers.Add(1)
		go func() {
			defer finishers.Done()
			endStage(errors.New("private-fixture"))
		}()
	}
	finishers.Wait()
	endTick(nil)
	closeTelemetry(t, telemetry)

	spans := capture.byName(t)
	root, child, outgoing := spans["world.tick"], spans["world.tick.sample"], spans["GET"]
	if len(spans) != 3 || root.Kind != internalSpan || child.Kind != internalSpan || outgoing.Kind != clientSpan ||
		root.ParentSpanID != "" || root.TraceID == "" || root.Flags != sampledFlag || root.Status != nil ||
		child.ParentSpanID != root.SpanID || child.TraceID != root.TraceID || child.Flags != sampledFlag|hasRemoteParent ||
		outgoing.ParentSpanID != child.SpanID || outgoing.TraceID != root.TraceID ||
		child.Status == nil || child.Status.Code != spanStatusError || len(child.Attributes) != 0 ||
		outgoing.SpanID != fmt.Sprintf("%x", wire.span) || outgoing.TraceID != fmt.Sprintf("%x", wire.trace) || !wire.sampled() {
		t.Fatalf("broken Worker span chain or failed redaction: root=%+v child=%+v outgoing=%+v", root, child, outgoing)
	}
}

func TestWorkerEventPollTraceParentsStages(t *testing.T) {
	telemetry, capture := workerTraceCollector(t)
	ctx := telemetry.WithWorkerTracing(context.Background())
	poll, endPoll := StartWorkerSpan(ctx, "world.event_poll")
	stages := []string{"world.tick.sample", "world.tick.motion_batch", "world.tick.entity_jobs", "world.tick.publish"}
	for _, name := range stages {
		_, end := StartWorkerSpan(poll, name)
		end(nil)
	}
	endPoll(nil)
	closeTelemetry(t, telemetry)

	spans := capture.byName(t)
	root := spans["world.event_poll"]
	if len(spans) != len(stages)+1 || root.Kind != internalSpan || root.TraceID == "" || root.SpanID == "" ||
		root.ParentSpanID != "" || root.Flags != sampledFlag {
		t.Fatalf("missing standalone event poll root: %+v", spans)
	}
	for _, name := range stages {
		stage := spans[name]
		if stage.Kind != internalSpan || stage.TraceID != root.TraceID || stage.ParentSpanID != root.SpanID ||
			stage.SpanID == "" || stage.SpanID == root.SpanID {
			t.Fatalf("stage %q did not continue the event poll trace: %+v", name, stage)
		}
	}
}

func TestWorkerTracePreservesTrustedParentSampling(t *testing.T) {
	telemetry, capture := workerTraceCollector(t)
	trust := func(r *http.Request) bool { return r.Header.Get("Authorization") == "peer" }
	seen := make(chan spanContext, 2)
	handler := telemetry.WrapTrusted(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, end := StartWorkerSpan(r.Context(), "world.handoff")
		incoming := traceFromContext(r.Context()).span
		worker := traceFromContext(ctx).span
		if incoming.sampled() {
			if ctx == r.Context() || !worker.sampled() || incoming.span == worker.span {
				t.Error("enabled trusted parent did not start a child")
			}
		} else if ctx != r.Context() || worker != incoming {
			t.Error("unsampled parent was replaced")
		}
		seen <- worker
		end(nil)
		w.WriteHeader(http.StatusNoContent)
	}), trust)
	for _, trace := range []string{remoteParent, strings.TrimSuffix(remoteParent, "01") + "00"} {
		r := httptest.NewRequest(http.MethodPost, "/private-fixture", nil)
		r.Header.Set("Traceparent", trace)
		r.Header.Set("Authorization", "peer")
		handler.ServeHTTP(httptest.NewRecorder(), r)
	}
	sampled, unsampled := <-seen, <-seen
	expected := parseTraceparent(remoteParent)
	if sampled.trace != expected.trace || !sampled.sampled() || unsampled.trace != expected.trace ||
		unsampled.sampled() || !unsampled.valid() {
		t.Fatal("trusted trace identity or sampling was lost")
	}
	closeTelemetry(t, telemetry)
	spans := capture.byName(t)
	root, child := spans["POST"], spans["world.handoff"]
	if len(spans) != 2 || root.Kind != serverSpan || child.Kind != internalSpan ||
		root.Flags != sampledFlag|hasRemoteParent|parentIsRemote || root.ParentSpanID != fmt.Sprintf("%x", expected.span) ||
		child.Flags != sampledFlag|hasRemoteParent || child.ParentSpanID != root.SpanID ||
		root.TraceID != child.TraceID || child.TraceID != fmt.Sprintf("%x", expected.trace) {
		t.Fatalf("unexpected sampled parent/child: HTTP=%+v Worker=%+v", root, child)
	}
}

func TestOTLPLinkedSpanPreservesCurrentTraceParent(t *testing.T) {
	telemetry, capture := workerTraceCollector(t)
	telemetry.EnableManagementTraces()
	var admission SpanReference
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/join", func(w http.ResponseWriter, r *http.Request) {
		admission = ReferenceSpan(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /v1/observe", func(w http.ResponseWriter, r *http.Request) {
		_, finish := StartLinkedSpan(r.Context(), "gateway.observe.projection", admission)
		defer finish(nil)
		w.WriteHeader(http.StatusOK)
	})
	handler := telemetry.Wrap(mux)
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/join", nil))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/observe", nil))
	closeTelemetry(t, telemetry)
	spans := capture.byName(t)
	join, observe, projection := spans["POST /v1/join"], spans["POST /v1/observe"], spans["gateway.observe.projection"]
	expected := SpanLink{TraceID: join.TraceID, SpanID: join.SpanID}
	if expected.TraceID == "" || expected.TraceID == projection.TraceID || projection.TraceID != observe.TraceID ||
		projection.ParentSpanID != observe.SpanID || len(projection.Links) != 1 || projection.Links[0] != expected {
		t.Fatalf("OTLP did not preserve the observed link and synchronous parent: %+v", spans)
	}
	retained, ok := telemetry.RetainedTrace(observe.TraceID)
	if !ok {
		t.Fatal("management capture unavailable")
	}
	for _, span := range retained.Spans {
		if span.ID == projection.SpanID && len(span.Links) == 1 && span.Links[0] == expected {
			return
		}
	}
	t.Fatal("management capture omitted the exported link")
}
