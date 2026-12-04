// Package traceread projects existing OpenTelemetry spans into Management v1.
package traceread

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/telemetry"
	v1 "distributed_world_engine/management/v1"
)

type Source struct {
	ID         foundation.NodeID
	Role       string
	Generation string
	World      foundation.WorldID
	Space      foundation.SpaceID
}

func Read(ctx context.Context, telemetry *telemetry.Telemetry, q v1.TraceQuery, node Source) (v1.TraceReport, error) {
	if err := ctx.Err(); err != nil {
		return v1.TraceReport{}, err
	}
	if q.World != node.World || q.Space != node.Space ||
		q.Source != "" && q.Source != node.ID ||
		q.Worker != "" && (node.Role != "worker" || node.ID != q.Worker) {
		return v1.TraceReport{}, v1.ErrNotFound
	}
	capture, enabled := telemetry.RetainedTrace(q.TraceID)
	if !enabled {
		return v1.TraceReport{}, v1.ErrUnsupported
	}
	source := v1.TraceSource{
		SourceID: node.ID, Role: node.Role, Generation: node.Generation, RetentionSeconds: int64(capture.Retention / time.Second),
		OldestRetained: capture.Oldest, CollectedAt: capture.CollectedAt, Overwritten: capture.Overwritten,
		Dropped: capture.Dropped, Truncated: capture.Truncated, Expired: capture.Expired, Status: "collected", Sampling: "parent-based-all-local-roots",
	}
	if node.Role == "worker" {
		source.WorkerID = node.ID
	}
	out := v1.TraceReport{TraceID: q.TraceID, WorldID: q.World, SpaceID: q.Space, Sources: []v1.TraceSource{source},
		Spans: make([]v1.TraceSpan, 0, len(capture.Spans))}
	for _, span := range capture.Spans {
		var links []v1.TraceLink
		for _, link := range span.Links {
			links = append(links, v1.TraceLink{TraceID: link.TraceID, SpanID: link.SpanID})
		}
		out.Spans = append(out.Spans, v1.TraceSpan{
			ID: span.ID, ParentID: span.ParentID, Name: span.Name, EntityID: foundation.EntityID(span.EntityID),
			SourceID: node.ID, WorkerID: source.WorkerID, Kind: span.Kind,
			StartTimeNS: span.StartTimeNS, EndTimeNS: span.EndTimeNS, Error: span.Error, HTTPStatus: span.HTTPStatus,
			TransportError: span.TransportError, Links: links,
		})
	}
	return out, nil
}
