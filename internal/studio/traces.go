package studio

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	v1 "distributed_world_engine/management/v1"
)

// Trace combines the configured Workers' actual captures. Missing sources or
// ancestors remain visible as gaps in the diagnostic result.
func (c *Cluster) Trace(ctx context.Context, q v1.TraceQuery) (v1.TraceReport, error) {
	roster, err := c.roster(ctx)
	if err != nil {
		return v1.TraceReport{}, err
	}
	return c.trace(ctx, roster, q)
}

func (c *Cluster) trace(ctx context.Context, roster []v1.Capabilities, q v1.TraceQuery) (v1.TraceReport, error) {
	if q.World != roster[0].WorldID || q.Space != roster[0].Spaces[0].ID {
		return v1.TraceReport{}, v1.ErrNotFound
	}
	target := cmp.Or(q.Source, q.Worker)
	reports, err := gather(ctx, c.sources, func(i int, backend v1.Backend) (v1.TraceReport, error) {
		cap := roster[i]
		if target != "" && target != cap.WorkerID {
			return v1.TraceReport{}, nil
		}
		source, ok := backend.(v1.TraceReader)
		if !ok || !slices.Contains(cap.Queries, "trace-query") {
			return v1.TraceReport{}, v1.ErrUnsupported
		}
		probe, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer cancel()
		if client, ok := source.(*v1.Client); ok {
			source = client.WithInstance(cap.InstanceID)
		}
		request := q
		request.Worker, request.Source = cap.WorkerID, ""
		report, err := source.Trace(probe, request)
		if err != nil {
			return v1.TraceReport{}, err
		}
		if report.WorldID != q.World || report.SpaceID != q.Space || report.TraceID != q.TraceID ||
			len(report.Sources) != 1 || report.Sources[0].SourceID != cap.WorkerID || report.Sources[0].Generation != cap.InstanceID {
			return v1.TraceReport{}, v1.ErrNotFound
		}
		return report, nil
	})
	if err != nil {
		return v1.TraceReport{}, err
	}
	out := v1.TraceReport{TraceID: q.TraceID, WorldID: q.World, SpaceID: q.Space,
		Sources: []v1.TraceSource{}, Spans: []v1.TraceSpan{}}
	for i, result := range reports {
		cap := roster[i]
		if target != "" && target != cap.WorkerID {
			continue
		}
		if result.err != nil {
			status := "unavailable"
			if errors.Is(result.err, v1.ErrUnsupported) {
				status = "unsupported"
			}
			out.Sources = append(out.Sources, v1.TraceSource{WorkerID: cap.WorkerID, SourceID: cap.WorkerID, Role: "worker", Status: status, CollectedAt: time.Now().UTC()})
			continue
		}
		out.Sources = append(out.Sources, result.value.Sources...)
		out.Spans = append(out.Spans, result.value.Spans...)
	}
	if len(out.Sources) == 0 {
		return v1.TraceReport{}, v1.ErrNotFound
	}
	if len(out.Spans) > v1.MaxTraceSpans {
		return v1.TraceReport{}, v1.ErrBudget
	}
	sortTraceSpans(out.Spans)
	return out, nil
}

func sortTraceSpans(spans []v1.TraceSpan) {
	slices.SortFunc(spans, func(a, b v1.TraceSpan) int {
		if byStart := cmp.Compare(a.StartTimeNS, b.StartTimeNS); byStart != 0 {
			return byStart
		}
		return cmp.Compare(a.ID, b.ID)
	})
}
