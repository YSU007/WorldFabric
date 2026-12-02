package workload

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	"distributed_world_engine/protocol/mesh"
)

func TestMMOOperationErrorsRemainOrderedAndBounded(t *testing.T) {
	const operations = 7
	ctx := context.Background()
	deadline, stopDeadline := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer stopDeadline()
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	first := fmt.Errorf("first in offer order: %w", &mesh.HTTPError{Status: 503, Code: "specific-service-code"})
	clientFailure := &mesh.HTTPError{Status: 429, Code: "specific-route", Message: "per-request text"}
	transport := &url.Error{Op: "Post", URL: "http://example.invalid/private", Err: &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}}
	var requests = [...]struct {
		ctx context.Context
		err error
	}{
		{ctx, first},
		{deadline, &url.Error{Err: context.DeadlineExceeded}},
		{canceled, context.Canceled},
		{ctx, transport},
		{ctx, fmt.Errorf("wrapped: %w", clientFailure)},
		{ctx, errors.New("unknown")},
		{ctx, nil},
	}
	scenario := mmoScenario{environment: &environment{
		config: runConfig{Config: Config{Parallelism: operations}},
		report: &Report{},
	}}
	finishedOthers := make(chan struct{}, operations-1)
	scenario.runOperations(ctx, "input", operations, func(i int) mmoOperation {
		if i == 0 {
			for range operations - 1 {
				<-finishedOthers
			}
		}
		run := requests[i]
		result := completeMMOOperation(run.ctx, time.Now(), run.err)
		result.elapsed = time.Duration(i+1) * time.Millisecond
		if i != 0 {
			finishedOthers <- struct{}{}
		}
		return result
	}, nil)
	scenario.runOperations(ctx, "observe", 1, func(int) mmoOperation {
		return completeMMOOperation(ctx, time.Now(), nil)
	}, nil)

	report := scenario.work.finish(time.Second)
	input := report.Operations["input"]
	want := map[string]uint64{
		"mesh_5xx": 1, "mesh_4xx": 1, "request_canceled": 1, "request_deadline": 1,
		"transport_timeout": 1, "unknown": 1,
	}
	if report.FirstError != first.Error() || scenario.work.first != first || !maps.Equal(input.ErrorClasses, want) {
		t.Fatalf("first or following outcomes changed: %+v (%v)", report, scenario.work.first)
	}
	if input.Attempts != operations || input.Errors != operations-1 || input.SuccessfulPerSecond != 1 ||
		input.LatencyNS.P50 != int64(4*time.Millisecond) || input.LatencyNS.Max != int64(7*time.Millisecond) {
		t.Fatalf("diagnostic changed operation metrics: %+v", input)
	}
	observe := report.Operations["observe"]
	if observe.Attempts != 1 || observe.Errors != 0 || observe.ErrorClasses != nil {
		t.Fatalf("successful operation gained error diagnostics: %+v", observe)
	}
	actual, err := json.Marshal(observe)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := json.Marshal(struct {
		Rate
		LatencyNS Percentiles `json:"latency_ns"`
	}{Rate: observe.Rate, LatencyNS: observe.LatencyNS})
	if err != nil || string(actual) != string(legacy) {
		t.Fatalf("success JSON changed: %s != %s (%v)", actual, legacy, err)
	}
}

func TestMMOErrorUsesContextAtOperationCompletion(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	beforeCancel := completeMMOOperation(ctx, time.Now(), context.Canceled)
	cancel()
	afterCancel := completeMMOOperation(ctx, time.Now(), context.Canceled)
	status := completeMMOOperation(ctx, time.Now(), &mesh.HTTPError{Status: 500})
	innerDeadline := completeMMOOperation(ctx, time.Now(), context.DeadlineExceeded)
	if beforeCancel.errorClass != unknownOperationError || afterCancel.errorClass != requestCanceledError ||
		status.errorClass != meshServerError || innerDeadline.errorClass != unknownOperationError {
		t.Fatalf("classification inferred a cancellation without the matching context: %+v %+v %+v %+v",
			beforeCancel, afterCancel, status, innerDeadline)
	}
}

func TestMMOHTTPClientTimeoutIsDistinctFromCallerDeadline(t *testing.T) {
	for _, name := range []string{"awaiting headers", "reading body"} {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if name == "reading body" {
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
				}
				select {
				case <-release:
				case <-r.Context().Done():
				}
			}))
			defer server.Close()
			defer close(release)

			client := server.Client()
			client.Timeout = 25 * time.Millisecond
			expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancel()
			for _, tc := range []struct {
				ctx  context.Context
				want operationErrorClass
			}{
				{ctx: context.Background(), want: transportTimeoutError},
				{ctx: expired, want: requestDeadlineError},
			} {
				start := time.Now()
				err := mesh.Call(tc.ctx, client, server.URL, "/", "", struct{}{}, nil)
				result := completeMMOOperation(tc.ctx, start, err)
				if result.err == nil || result.errorClass != tc.want {
					t.Fatalf("classification = %d, want %d, err=%v", result.errorClass, tc.want, err)
				}
			}
		})
	}
}
