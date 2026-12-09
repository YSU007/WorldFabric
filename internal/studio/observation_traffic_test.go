package studio

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/standard"
)

type cancelledObservationFixture struct {
	v1.Backend
	tiles v1.SpatialTileReader

	detailReads, tileReads     atomic.Uint32
	detailPending, tilePending chan struct{}
}

func (f *cancelledObservationFixture) Snapshot(ctx context.Context, q v1.Query) (v1.Snapshot, error) {
	switch f.detailReads.Add(1) {
	case 1:
		return f.Backend.Snapshot(ctx, q)
	case 2:
		close(f.detailPending)
	}
	<-ctx.Done()
	return v1.Snapshot{}, ctx.Err()
}

func (f *cancelledObservationFixture) SpatialTiles(ctx context.Context, q v1.TileQuery) (v1.SpatialTilePage, error) {
	switch f.tileReads.Add(1) {
	case 1:
		return f.tiles.SpatialTiles(ctx, q)
	case 2:
		close(f.tilePending)
	}
	<-ctx.Done()
	return v1.SpatialTilePage{}, ctx.Err()
}

func TestRealObservationTrafficTracksAcceptedPayloadsAndActiveStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	game := standard.New(ctx)
	defer game.Stop()
	if _, err := game.Load(ctx, "mmo-seamless"); err != nil {
		t.Fatal(err)
	}
	_, backend := game.Active()
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	watched := &cancelledObservationFixture{Backend: backend, tiles: backend.(v1.SpatialTileReader),
		detailPending: make(chan struct{}), tilePending: make(chan struct{})}
	service := httptest.NewServer(New(ctx, watched, nil, 1500*time.Millisecond).Handler(http.NotFoundHandler()))
	defer service.Close()

	tilesCtx, stopTiles := context.WithCancel(ctx)
	defer stopTiles()
	scope := url.Values{"world": {string(caps.WorldID)}, "space": {string(caps.Spaces[0].ID)}, "instance": {caps.InstanceID}}
	tileQuery := url.Values{"world": {scope.Get("world")}, "space": {scope.Get("space")}, "instance": {scope.Get("instance")},
		"level": {"0"}, "x": {"0"}, "y": {"0"}, "width": {"1"}, "height": {"1"}}
	tileRequest, err := http.NewRequestWithContext(tilesCtx, http.MethodGet, service.URL+Prefix+"/spatial/tiles/watch?"+tileQuery.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tileResponse, err := service.Client().Do(tileRequest)
	if err != nil {
		t.Fatal(err)
	}
	defer tileResponse.Body.Close()
	tileLine, err := bufio.NewReader(tileResponse.Body).ReadBytes('\n')
	var tileFrame v1.SpatialTileFrame
	if err != nil || tileResponse.StatusCode != http.StatusOK || json.Unmarshal(tileLine, &tileFrame) != nil ||
		tileFrame.Type != "snapshot" || tileFrame.Page.LogicalCount == 0 {
		t.Fatalf("real tiles baseline unavailable: %d / %v", tileResponse.StatusCode, err)
	}

	ws, _, err := connectStream(ctx, service, caps, service.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	kind, wire, err := ws.Read(ctx)
	var frame v1.Frame
	if err != nil || kind != websocket.MessageText || json.Unmarshal(wire, &frame) != nil || frame.Snapshot == nil ||
		len(frame.Snapshot.Entities) == 0 {
		t.Fatalf("real detailed baseline unavailable: %v", err)
	}
	read := func() map[string]v1.Metric {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, service.URL+Prefix+"/diagnostics?"+scope.Encode(), nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := service.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var metrics []v1.Metric
		if err := json.NewDecoder(response.Body).Decode(&metrics); err != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("traffic diagnostics: %v / %d", err, response.StatusCode)
		}
		rows := make(map[string]v1.Metric)
		for _, metric := range metrics {
			if metric.Source == "studio.server" && metric.InstanceID == caps.InstanceID && metric.Scope == scope.Get("space") {
				rows[metric.Name] = metric
			}
		}
		return rows
	}
	returned := read()
	for name, expected := range map[string]string{
		detailTrafficBytes: strconv.Itoa(len(wire)), tileTrafficBytes: strconv.Itoa(len(tileLine)),
		detailActiveStreams: "1", tileActiveStreams: "1",
		detailCancelledReads: "0", tileCancelledReads: "0",
	} {
		if returned[name].Value != expected {
			t.Fatalf("stream measurement %s: %+v, want %s", name, returned[name], expected)
		}
	}
	t.Logf("independently counted %d detailed JSON bytes and %d tile NDJSON bytes", len(wire), len(tileLine))
	for _, pending := range []chan struct{}{watched.tilePending, watched.detailPending} {
		select {
		case <-pending:
		case <-ctx.Done():
			t.Fatal("expected both transports to have a real pending read")
		}
	}
	stopTiles()
	if err := ws.Close(websocket.StatusNormalClosure, "measurement complete"); err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		returned := read()
		if returned[detailActiveStreams].Value == "0" && returned[tileActiveStreams].Value == "0" {
			for _, name := range []string{detailCancelledReads, tileCancelledReads} {
				if metric := returned[name]; metric.Value != "1" || metric.Type != "counter" || metric.Unit != "query" {
					t.Fatalf("counted the wrong number of actively aborted reads: %+v", metric)
				}
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("closed subscriptions remained active")
		case <-ticker.C:
		}
	}
}

func TestActualSpatialQueryLatencyExcludesRejectedScopes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	game := standard.New(ctx)
	defer game.Stop()
	if _, err := game.Load(ctx, "mmo-seamless"); err != nil {
		t.Fatal(err)
	}
	_, backend := game.Active()
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	studio := New(ctx, backend, nil, time.Second)
	server := httptest.NewServer(studio.Handler(http.NotFoundHandler()))
	defer server.Close()
	space := caps.Spaces[0].ID
	query := url.Values{"world": {string(caps.WorldID)}, "space": {string(space)}, "instance": {caps.InstanceID}}
	request := func(path string, params url.Values) *http.Response {
		t.Helper()
		resp, err := server.Client().Get(server.URL + Prefix + path + "?" + params.Encode())
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	readHistogram := func() *v1.Metric {
		t.Helper()
		// Use the same collector and scope as the actual diagnostics request
		// without waiting for its shared traffic pacing interval.
		values := studio.telemetry.traffic.appendMetrics(metricScope{instance: caps.InstanceID, world: caps.WorldID, space: space}, nil)
		for _, metric := range values {
			if metric.Name == tileQueryDuration {
				return &metric
			}
		}
		return nil
	}
	if sample := readHistogram(); sample != nil {
		t.Fatalf("an unobserved query reported a measured sample: %+v", sample)
	}
	query.Set("width", "1")
	query.Set("height", "1")
	for range 2 {
		resp := request("/spatial/tiles", query)
		var page v1.SpatialTilePage
		err := json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || page.LogicalCount == 0 {
			t.Fatalf("real aggregate unavailable: %d %+v %v", resp.StatusCode, page, err)
		}
	}
	query.Set("width", "17")
	resp := request("/spatial/tiles", query)
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		t.Fatal("invalid tile width was accepted")
	}
	query.Set("width", "1")
	query.Set("instance", "expired-process")
	resp = request("/spatial/tiles", query)
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		t.Fatal("stale source instance was accepted")
	}
	sample := readHistogram()
	if sample == nil || sample.Value != "2" || sample.Type != "histogram" || sample.Unit != "millisecond" ||
		sample.InstanceID != caps.InstanceID || sample.Scope != string(space) || sample.Source != "studio.server" ||
		sample.SampledAt.IsZero() || len(sample.Buckets) != len(tileDurationBounds)+1 {
		t.Fatalf("missing real scoped query measurements: %+v", sample)
	}
	var count uint64
	for _, cell := range sample.Buckets {
		value, err := strconv.ParseUint(cell.Count, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		count += value
	}
	if count != 2 || sample.Buckets[len(sample.Buckets)-1].To != "+Inf" {
		t.Fatalf("completion timing did not reconcile across bins: %+v", sample)
	}
}
