package v1

import (
	"slices"
	"testing"
)

func TestTraceAnalysisUsesObservedIntervals(t *testing.T) {
	span := func(id, parent string, start, end int64) TraceSpan {
		return TraceSpan{ID: id, ParentID: parent, StartTimeNS: start, EndTimeNS: end}
	}
	for _, tc := range []struct {
		name         string
		spans        []TraceSpan
		covered      int64
		path, limits []string
	}{
		{"sequential nested work", []TraceSpan{span("b", "root", 150, 180), span("root", "", 100, 200),
			span("a", "root", 110, 140), span("nested", "b", 160, 175)}, 100, []string{"root", "a", "b", "nested"}, nil},
		{"overlap does not add wall time", []TraceSpan{span("root", "", 100, 200), span("a", "root", 110, 160),
			span("b", "root", 140, 190), span("last", "root", 190, 195)}, 70,
			[]string{"root", "a", "last"}, []string{"overlapping-children"}},
		{"detached and missing edges remain fragments", []TraceSpan{span("root", "", 100, 200), span("outside", "root", 90, 112),
			span("missing", "unavailable", 150, 190)}, 100, []string{"root"}, []string{"missing-parent", "multiple-fragments", "outside-parent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual := AnalyzeTrace(TraceReport{Spans: tc.spans})
			if actual.RootDurationNS != 100 || actual.CoveredDurationNS != tc.covered ||
				!slices.Equal(actual.Path, tc.path) || !slices.Equal(actual.Limitations, tc.limits) {
				t.Fatalf("unexpected analysis: %+v", actual)
			}
		})
	}
}

func TestTraceAnalysisMarksClockAndIncompleteCapture(t *testing.T) {
	out := AnalyzeTrace(TraceReport{
		Spans: []TraceSpan{
			{ID: "root", StartTimeNS: 100, EndTimeNS: 170, SourceID: "west"},
			{ID: "cross-node", ParentID: "root", StartTimeNS: 95, EndTimeNS: 145, SourceID: "east"},
			{ID: "cycle-a", ParentID: "cycle-b", StartTimeNS: 10, EndTimeNS: 30},
			{ID: "cycle-b", ParentID: "cycle-a", StartTimeNS: 10, EndTimeNS: 30},
		},
		Sources: []TraceSource{{Status: "collected", Truncated: true, Expired: true}, {Status: "unavailable"}},
	})
	expected := []string{"capture-limited", "clock-skew-possible", "invalid-causality", "multiple-fragments", "outside-parent", "retention-expired", "source-unavailable"}
	if !slices.Equal(out.Limitations, expected) || !slices.Equal(out.Path, []string{"root"}) {
		t.Fatalf("causal limits were masked: %+v", out)
	}
}
