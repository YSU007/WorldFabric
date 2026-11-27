package telemetry

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	traceQueueCapacity = 256
	traceBatchSize     = 32
	traceFlushInterval = 100 * time.Millisecond
	traceExportTimeout = 2 * time.Second
	maxExportResponse  = 32 * 1024
)

type exporter struct {
	resource resource
	endpoint string
	client   http.Client
	ctx      context.Context
	cancel   context.CancelFunc
	queue    chan traceSpan
	done     chan struct{}

	mu     sync.Mutex
	closed bool

	exported atomic.Uint64
	dropped  atomic.Uint64
	failures atomic.Uint64
}

func newExporter(service, endpoint string) (*exporter, error) {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || u.Path == "" {
		return nil, errors.New("expected a full http(s) OTLP trace URL without credentials, query, or fragment")
	}
	if strings.TrimSpace(service) == "" || len(service) > 128 {
		return nil, errors.New("the OTLP service name must have between 1 and 128 bytes")
	}

	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, fmt.Errorf("generate OTLP service instance ID: %w", err)
	}
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	instance := fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
	ctx, cancel := context.WithCancel(context.Background())
	e := &exporter{
		resource: resource{Attributes: []attribute{
			stringAttribute("service.name", service),
			stringAttribute("service.instance.id", instance),
		}},
		endpoint: u.String(), ctx: ctx, cancel: cancel,
		queue: make(chan traceSpan, traceQueueCapacity), done: make(chan struct{}),
		client: http.Client{
			Timeout: traceExportTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
	go e.run()
	return e, nil
}

func (e *exporter) submit(span traceSpan) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.closed {
		select {
		case e.queue <- span:
			return
		default:
		}
	}
	e.dropped.Add(1)
}

func (e *exporter) close(ctx context.Context) error {
	e.mu.Lock()
	if !e.closed {
		e.closed = true
		close(e.queue)
	}
	e.mu.Unlock()

	select {
	case <-e.done:
		return nil
	default:
	}

	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		e.cancel()
		return ctx.Err()
	}
}

func (e *exporter) run() {
	defer close(e.done)
	defer e.cancel()
	ticker := time.NewTicker(traceFlushInterval)
	defer ticker.Stop()
	batch := make([]traceSpan, 0, traceBatchSize)
	flush := func() {
		e.export(batch)
		clear(batch)
		batch = batch[:0]
	}

	for e.ctx.Err() == nil {
		select {
		case <-e.ctx.Done():
		case span, open := <-e.queue:
			if !open {
				flush()
				return
			}
			batch = append(batch, span)
			if len(batch) == cap(batch) {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
	e.dropped.Add(uint64(len(batch) + len(e.queue)))
	for len(e.queue) > 0 {
		<-e.queue
	}
}

type exportRequest struct {
	ResourceSpans []resourceSpans `json:"resourceSpans"`
}

type resourceSpans struct {
	Resource   resource     `json:"resource"`
	ScopeSpans []scopeSpans `json:"scopeSpans"`
}

type resource struct {
	Attributes []attribute `json:"attributes"`
}

type scopeSpans struct {
	Scope scope       `json:"scope"`
	Spans []traceSpan `json:"spans"`
}

type scope struct {
	Name string `json:"name"`
}

type exportResponse struct {
	PartialSuccess struct {
		Rejected json.RawMessage `json:"rejectedSpans"`
	} `json:"partialSuccess"`
}

func (e *exporter) export(spans []traceSpan) {
	if len(spans) == 0 {
		return
	}
	rejected, err := e.send(spans)
	if err != nil {
		e.failures.Add(1)
		e.dropped.Add(uint64(len(spans)))
		return
	}
	e.dropped.Add(rejected)
	e.exported.Add(uint64(len(spans)) - rejected)
}

func (e *exporter) send(spans []traceSpan) (uint64, error) {
	payload, err := json.Marshal(exportRequest{ResourceSpans: []resourceSpans{{
		Resource:   e.resource,
		ScopeSpans: []scopeSpans{{Scope: scope{Name: "distributed_world_engine/http"}, Spans: spans}},
	}}})
	if err != nil {
		return 0, err
	}

	r, err := http.NewRequestWithContext(e.ctx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json")
	resp, err := e.client.Do(r)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("OTLP trace endpoint returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxExportResponse+1))
	if err != nil || len(body) > maxExportResponse {
		return 0, errors.New("failed to read bounded OTLP trace response")
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return 0, nil
	}
	if body[0] != '{' {
		return 0, errors.New("invalid OTLP export response")
	}
	var result exportResponse
	if err := json.Unmarshal(body, &result); err != nil {
		return 0, err
	}
	if len(result.PartialSuccess.Rejected) == 0 {
		return 0, nil
	}
	rejected, err := strconv.ParseUint(strings.Trim(string(result.PartialSuccess.Rejected), "\""), 10, 64)
	if err != nil || rejected > uint64(len(spans)) {
		return 0, errors.New("OTLP response contained an invalid rejected span count")
	}
	return rejected, nil
}
