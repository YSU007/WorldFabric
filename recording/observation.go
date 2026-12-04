package recording

import (
	"context"
	"io"

	"distributed_world_engine/management/observationarchive"
	v1 "distributed_world_engine/management/v1"
)

type Summary = observationarchive.Summary
type CaptureOptions = observationarchive.CaptureOptions

func Inspect(input io.Reader) (Summary, error) {
	return observationarchive.Inspect(input)
}

func CaptureObservation(ctx context.Context, source v1.Backend, query v1.Query, options CaptureOptions) ([]byte, error) {
	return observationarchive.CaptureObservation(ctx, source, query, options)
}
