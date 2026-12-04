package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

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
