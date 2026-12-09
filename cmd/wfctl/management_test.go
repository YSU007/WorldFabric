package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/standard"
)

func TestWfctlReadsRealManagementAndKeepsNativeCursorAcrossReconnect(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 8*time.Second)
	defer stop()
	runner := standard.New(ctx)
	defer runner.Stop()
	state, err := runner.Load(ctx, "mmo-seamless")
	if err != nil {
		t.Fatal(err)
	}
	_, source := runner.Active()
	handler := v1.Handler(source)
	var watches atomic.Int64
	watchCursor := make(chan string, 1)
	pin := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path == v1.Prefix+"/entity/"+strconv.FormatUint(uint64(state.Actor), 10) {
			pin <- request.URL.Query().Get("instance")
		}
		if request.URL.Path == v1.Prefix+"/events/watch" {
			switch watches.Add(1) {
			case 1:
				ctx, closeStream := context.WithCancel(request.Context())
				defer closeStream()
				handler.ServeHTTP(closeAfterFlush{w, closeStream}, request.WithContext(ctx))
				return
			case 2:
				watchCursor <- request.URL.Query().Get("after")
			}
		}
		handler.ServeHTTP(w, request)
	}))
	defer srv.Close()

	command := func(args ...string) []byte {
		t.Helper()
		out, stderr := new(bytes.Buffer), new(bytes.Buffer)
		args = append(args, "-runtime", srv.URL)
		if code := run(ctx, args, out, stderr); code != 0 {
			t.Fatalf("wfctl %v exited %d: %s", args, code, stderr.String())
		}
		return out.Bytes()
	}

	var capabilities v1.Capabilities
	if err := json.Unmarshal(command("capabilities"), &capabilities); err != nil || capabilities.WorldID != "mmo-seamless" {
		t.Fatalf("capability output differs from the actual World: %+v %v", capabilities, err)
	}
	var worlds []v1.Capabilities
	if err := json.Unmarshal(command("worlds", "list"), &worlds); err != nil || len(worlds) != 1 || worlds[0].InstanceID != state.InstanceID {
		t.Fatalf("world list differs from the actual Runtime: %+v %v", worlds, err)
	}
	var actor v1.Detail
	if err := json.Unmarshal(command("entities", "inspect", "-entity", strconv.FormatUint(uint64(state.Actor), 10)), &actor); err != nil ||
		actor.ID != state.Actor || actor.AuthorityCell != "west" {
		t.Fatalf("entity output differs from canonical state: %+v %v", actor, err)
	}
	if instance := <-pin; instance != state.InstanceID {
		t.Fatalf("finite read did not pin the discovered Runtime: %q", instance)
	}
	out, stderr := new(bytes.Buffer), new(bytes.Buffer)
	if code := run(ctx, []string{"capabilities", "-runtime", srv.URL, "-instance", "other-instance"}, out, stderr); code != 1 || out.Len() != 0 {
		t.Fatalf("wrong instance expectation produced output or wrong exit status: %d %s %s", code, out, stderr)
	}
	var diagnostics []v1.Metric
	if err := json.Unmarshal(command("diagnostics"), &diagnostics); err != nil || len(diagnostics) == 0 {
		t.Fatalf("missing native metrics: %+v %v", diagnostics, err)
	}
	var report diagnosticReport
	if err := json.Unmarshal(command("diagnostics", "report", "-max-age", "15s"), &report); err != nil ||
		report.SchemaVersion != v1.Version || report.InstanceID != capabilities.InstanceID ||
		report.WorldID != capabilities.WorldID || report.SpaceID != capabilities.Spaces[0].ID ||
		report.CollectedAt.IsZero() || report.MaxAgeMS != 15000 || len(report.Metrics.Samples) == 0 ||
		report.Topology.Status != "unsupported" || report.Storage.Status != "unsupported" {
		t.Fatalf("local diagnostic report disagreed with the genuine Runtime: %+v %v", report, err)
	}
	for _, metric := range report.Metrics.Samples {
		if metric.InstanceID != report.InstanceID || metric.SampledAt.IsZero() || metric.Source == "" {
			t.Fatalf("diagnostic metric lost actual provenance: %+v", metric)
		}
	}
	events := bytes.NewReader(command("events", "watch", "-type", "entity.created", "-page-size", "1", "-pages", "2"))
	decoder := json.NewDecoder(events)
	var first, resumed v1.EventPage
	if err := decoder.Decode(&first); err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&resumed); err != nil {
		t.Fatal(err)
	}
	if len(first.Events) != 1 || len(resumed.Events) != 1 || first.Events[0].ID == resumed.Events[0].ID ||
		resumed.Next.Generation != first.Next.Generation ||
		<-watchCursor != strconv.FormatUint(first.Next.Sequence, 10) {
		t.Fatalf("reconnecting watch lost its cursor: %+v => %+v", first, resumed)
	}
}

type closeAfterFlush struct {
	http.ResponseWriter
	closeStream context.CancelFunc
}

func (w closeAfterFlush) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w closeAfterFlush) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	w.closeStream()
	return err
}

func TestDiagnosticReportMarksFreshnessAndRejectsForeignMetricSamples(t *testing.T) {
	now := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	caps := v1.Capabilities{InstanceID: "real", Diagnostics: []string{"fresh", "slow", "ahead", "foreign", "unknown"}}
	m := func(name, instance string, at time.Time) v1.Metric {
		return v1.Metric{Name: name, InstanceID: instance, SampledAt: at, Scope: "worker", Value: "12"}
	}
	report := diagnosticMetricSamples([]v1.Metric{
		m("fresh", "real", now.Add(-time.Second)),
		m("slow", "real", now.Add(-time.Minute)),
		m("ahead", "real", now.Add(time.Second)),
		m("foreign", "different", now),
		m("unknown", "real", time.Time{}),
	}, nil, caps, now, 10*time.Second)
	if report.Status != "partial" || report.Unverifiable != 2 || len(report.Samples) != 3 ||
		len(report.Stale) != 1 || report.Stale[0].Name != "slow" ||
		len(report.ClockAhead) != 1 || report.ClockAhead[0].Name != "ahead" ||
		len(report.Missing) != 2 || report.Missing[0] != "foreign" || report.Missing[1] != "unknown" {
		t.Fatalf("incorrect diagnostic provenance and freshness: %+v", report)
	}
}

func TestWfctlSpatialObservationScopeAndExitStatus(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 8*time.Second)
	defer stop()
	runner := standard.New(ctx)
	defer runner.Stop()
	state, err := runner.Load(ctx, "mmo-seamless")
	if err != nil {
		t.Fatal(err)
	}
	_, source := runner.Active()
	handler := v1.Handler(source)
	completedStreams := make(chan struct{}, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		if r.URL.Path == v1.SpatialTileStreamPath && r.Context().Err() != nil {
			completedStreams <- struct{}{}
		}
	}))
	defer server.Close()

	query := []string{"-runtime", server.URL, "-instance", state.InstanceID, "-world", "mmo-seamless", "-space", "overworld"}
	t.Run("Actual Chunk population", func(t *testing.T) {
		var out, errors bytes.Buffer
		args := append(append([]string{"chunks", "population"}, query...), "-grid=-1,0")
		code := run(ctx, args, &out, &errors)
		var got v1.ChunkPopulation
		if err := json.Unmarshal(out.Bytes(), &got); err != nil || code != 0 || got.LogicalCount == 0 ||
			got.InstanceID != state.InstanceID || got.WorldID != "mmo-seamless" || got.SpaceID != "overworld" || got.X != -1 || got.Y != 0 {
			t.Fatalf("actual scoped Chunk sample: %+v, %v; exit=%d diagnostic=%q", got, err, code, errors.String())
		}
	})
	for _, test := range []struct {
		name      string
		command   []string
		code      int
		wantError string
	}{
		{"World scope", []string{"worlds", "tiles", "-world", "unrelated"}, 2, "World is outside the endpoint scope"},
		{"Space scope", []string{"worlds", "tiles", "-space", "unrelated"}, 2, "select a Space"},
		{"Tile bounds", []string{"worlds", "tiles", "-level", "0", "-tiles-wide", "2"}, 1, "invalid inspection query"},
		{"Timeout option", []string{"worlds", "observe", "-timeout", "0s"}, 2, "invalid management options"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var out, errors bytes.Buffer
			args := append(append([]string(nil), test.command[:2]...), query...)
			args = append(args, test.command[2:]...)
			if code := run(ctx, args, &out, &errors); code != test.code || out.Len() != 0 || !strings.Contains(errors.String(), test.wantError) {
				t.Fatalf("exit=%d output=%q diagnostic=%q", code, out.String(), errors.String())
			}
		})
	}

	observe := func(read context.Context, out *cancellingTileOutput, options ...string) (int, string) {
		var errors bytes.Buffer
		args := append(append([]string{"worlds", "observe"}, query...), options...)
		code := run(read, args, out, &errors)
		var got v1.SpatialTileFrame
		if err := json.NewDecoder(bytes.NewReader(out.Bytes())).Decode(&got); err != nil ||
			got.Type != "snapshot" || got.Sequence != 1 || !got.Page.Matches(v1.TileQuery{
			World: "mmo-seamless", Space: "overworld", Width: 1, Height: 1,
		}, state.InstanceID) || got.Page.LogicalCount == 0 {
			t.Fatalf("actual scoped Runtime snapshot missing: %+v (%v), code=%d diagnostic=%q", got.Page, err, code, errors.String())
		}
		return code, errors.String()
	}
	if code, diagnostic := observe(ctx, &cancellingTileOutput{}, "-frames", "1"); code != 0 || diagnostic != "" {
		t.Fatalf("success exit=%d diagnostic=%q", code, diagnostic)
	}
	if code, diagnostic := observe(ctx, &cancellingTileOutput{}, "-frames", "100", "-timeout", "750ms"); code != 1 ||
		!strings.Contains(diagnostic, "context deadline exceeded") {
		t.Fatalf("timeout exit=%d diagnostic=%q", code, diagnostic)
	}
	active, cancel := context.WithCancel(ctx)
	defer cancel()
	if code, diagnostic := observe(active, &cancellingTileOutput{cancel: cancel}, "-frames", "100"); code != 130 ||
		!strings.Contains(diagnostic, "context canceled") {
		t.Fatalf("cancel exit=%d diagnostic=%q", code, diagnostic)
	}

	for i := 0; i < 3; i++ {
		select {
		case <-completedStreams:
		case <-ctx.Done():
			t.Fatalf("server subscription %d did not cancel: %v", i+1, ctx.Err())
		}
	}
}

type cancellingTileOutput struct {
	bytes.Buffer
	cancel context.CancelFunc
}

func (out *cancellingTileOutput) Write(p []byte) (int, error) {
	n, err := out.Buffer.Write(p)
	if out.cancel != nil {
		out.cancel()
	}
	return n, err
}

func TestWfctlReadsActualSLGPlannedMoverTiles(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	runner := standard.New(ctx)
	defer runner.Stop()
	state, err := runner.Load(ctx, "slg-sticky")
	if err != nil {
		t.Fatal(err)
	}
	_, backend := runner.Active()
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	read := func(want uint64) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := run(ctx, []string{"worlds", "overview", "-runtime", server.URL, "-population", v1.TileScheduledPositionMovers}, &stdout, &stderr)
		var page v1.SpatialTilePage
		if err := json.Unmarshal(stdout.Bytes(), &page); err != nil || code != 0 || page.Population != v1.TileScheduledPositionMovers ||
			page.LogicalCount != want || len(page.Tiles) != 1 || page.Tiles[0].LogicalCount != want {
			t.Fatalf("actual planned movers want %d, exit=%d, page=%+v, err=%v %s", want, code, page, err, &stderr)
		}
	}
	send := func(action string) {
		t.Helper()
		result, err := runner.Command(ctx, standard.Command{InstanceID: state.InstanceID, ID: "planned-mover-" + action,
			Action: action, Vector: foundation.Vec2{X: 16}, Speed: 2})
		if err != nil || !result.Accepted {
			t.Fatalf("real SLG %s failed: %+v %v", action, result, err)
		}
	}
	read(0)
	send("march")
	read(1)
	send("pause")
	read(0)
}
