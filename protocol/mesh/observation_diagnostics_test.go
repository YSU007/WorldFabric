package mesh

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestObservedDiagnosticsLeaveLegacyAndMalformedResponsesUsable(t *testing.T) {
	const body = `["one","two"]`
	for _, test := range []struct {
		name   string
		header string
		want   ObservationReadDiagnostics
	}{
		{"legacy", "", ObservationReadDiagnostics{}},
		{"measured", "1:2", ObservationReadDiagnostics{BoundaryContributions: 1, BoundaryCandidates: 2, CandidatePayloadBytes: uint32(len(body))}},
		{"measured-without-hold", "0:0", ObservationReadDiagnostics{CandidatePayloadBytes: uint32(len(body))}},
		{"attributed", "1:2:9007199254740993,18446744073709551615", ObservationReadDiagnostics{
			BoundaryContributions: 1, BoundaryCandidates: 2, CandidatePayloadBytes: uint32(len(body)),
			BoundaryMembers: []foundation.EntityID{9007199254740993, 18446744073709551615},
		}},
		{"measured-empty", "0:0:", ObservationReadDiagnostics{CandidatePayloadBytes: uint32(len(body)), BoundaryMembers: []foundation.EntityID{}}},
		{"repeated-id", "1:2:7,7", ObservationReadDiagnostics{BoundaryContributions: 1, BoundaryCandidates: 2, CandidatePayloadBytes: uint32(len(body))}},
		{"too-many-ids", "1:1:7,8", ObservationReadDiagnostics{BoundaryContributions: 1, BoundaryCandidates: 1, CandidatePayloadBytes: uint32(len(body))}},
		{"inconsistent", "0:2", ObservationReadDiagnostics{}},
		{"oversized-count", "4294967296:1", ObservationReadDiagnostics{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.URL.Path != ObservedQueryPath || request.Header.Get(ObservationDiagnosticsHeader) != "1" ||
					request.Header.Get(ObservationAttributionHeader) != "1" {
					t.Error("diagnostics did not travel on the trusted observation request")
				}
				if test.header != "" {
					w.Header().Set(ObservationDiagnosticsHeader, test.header)
				}
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			var actual []string
			got, err := CallObservedWithDiagnostics(context.Background(), server.Client(), server.URL, ObservedQueryPath, "fixture-key", Empty{}, &actual)
			if err != nil || len(actual) != 2 || actual[0] != "one" || actual[1] != "two" || !reflect.DeepEqual(got, test.want) {
				t.Fatalf("optional diagnostics interfered with observation: %+v %v %v", got, actual, err)
			}
		})
	}
}

func TestObservedWorkerIdentityIsOptionalAndBounded(t *testing.T) {
	const body = `["accepted"]`
	for _, test := range []struct {
		name         string
		workerHeader string
		want         foundation.NodeID
	}{
		{"native worker", ObservationWorkerHeaderValue("west"), "west"},
		{"valid unicode", ObservationWorkerHeaderValue("区域-17"), "区域-17"},
		{"legacy worker", "", ""},
		{"malformed header", "@!", ""},
		{"oversize header", strings.Repeat("A", 345), ""},
		{"encoded controls", "d2VzdAo", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Header.Get("Authorization") != "Bearer trusted-worker-key" {
					t.Error("expected a trusted worker request")
				}
				w.Header().Set(ObservationDiagnosticsHeader, "0:0:")
				if test.workerHeader != "" {
					w.Header().Set(ObservationWorkerHeader, test.workerHeader)
				}
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			var views []string
			read, err := CallObservedWithDiagnostics(context.Background(), server.Client(), server.URL,
				ObservedQueryPath, "trusted-worker-key", Empty{}, &views)
			if err != nil || !reflect.DeepEqual(views, []string{"accepted"}) || read.Worker != test.want ||
				read.CandidatePayloadBytes != uint32(len(body)) || read.BoundaryMembers == nil {
				t.Fatalf("invalid diagnostic result: %+v from %v, error %v", read, views, err)
			}
		})
	}
}

func TestObservationReplicaResponseBytesPreserveZeroAndAbsence(t *testing.T) {
	for _, test := range []struct {
		header   string
		want     uint64
		measured bool
	}{
		{"", 0, false},
		{"0", 0, true},
		{"537", 537, true},
		{"001", 0, false},
		{"18446744073709551616", 0, false},
	} {
		t.Run(test.header, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(ObservationDiagnosticsHeader, "0:0:")
				if test.header != "" {
					w.Header().Set(ObservationReplicaBytesHeader, test.header)
				}
				_, _ = io.WriteString(w, `[]`)
			}))
			defer server.Close()
			var views []string
			got, err := CallObservedWithDiagnostics(context.Background(), server.Client(), server.URL, ObservedQueryPath, "fixture-key", Empty{}, &views)
			if err != nil || got.ReplicaBytesMeasured != test.measured || got.ReplicaResponseBytes != test.want ||
				got.CandidatePayloadBytes != 2 || len(views) != 0 {
				t.Fatalf("unexpected body measurement: %+v %v", got, err)
			}
		})
	}
}
