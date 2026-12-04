package worker

import (
	"context"

	"distributed_world_engine/management/internal/traceread"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) Trace(ctx context.Context, q v1.TraceQuery) (v1.TraceReport, error) {
	return traceread.Read(ctx, b.telemetry, q, traceread.Source{
		ID: b.id.Worker, Role: "worker", World: b.id.World, Space: b.id.Space, Generation: b.id.Incarnation,
	})
}
