package workload

import (
	"context"
	"errors"
	"net"
	"net/url"
	"time"

	"distributed_world_engine/protocol/mesh"
)

type operationErrorClass uint8

const (
	unclassifiedOperationError operationErrorClass = iota
	requestCanceledError
	requestDeadlineError
	transportTimeoutError
	meshClientError
	meshServerError
	meshOtherError
	unknownOperationError
	operationErrorClassCount
)

var operationErrorNames = [operationErrorClassCount]string{
	requestCanceledError:  "request_canceled",
	requestDeadlineError:  "request_deadline",
	transportTimeoutError: "transport_timeout",
	meshClientError:       "mesh_4xx",
	meshServerError:       "mesh_5xx",
	meshOtherError:        "mesh_other",
	unknownOperationError: "unknown",
}

func completeMMOOperation(ctx context.Context, start time.Time, err error) mmoOperation {
	outcome := mmoOperation{elapsed: time.Since(start), err: err}
	if err != nil {
		// Capture this attempt's caller context before other lanes finish or
		// a subsequent retry starts. Reading it at aggregation loses that cut.
		outcome.errorClass = classifyMMOError(err, ctx.Err())
	}
	return outcome
}

func classifyMMOError(err, requestContextErr error) operationErrorClass {
	var status *mesh.HTTPError
	if errors.As(err, &status) && status != nil {
		switch status.Status / 100 {
		case 4:
			return meshClientError
		case 5:
			return meshServerError
		default:
			return meshOtherError
		}
	}

	// net/http wraps Client.Timeout and context deadlines in url.Error.
	// Inspect the underlying timeout so a caller deadline reported through
	// url.Error is not counted as a separate transport timeout.
	cause := err
	var request *url.Error
	if errors.As(err, &request) && request != nil {
		cause = request.Err
	}
	var timeout net.Error
	if errors.As(cause, &timeout) && timeout != context.DeadlineExceeded && timeout.Timeout() {
		return transportTimeoutError
	}

	switch {
	case requestContextErr == context.Canceled && errors.Is(err, context.Canceled):
		return requestCanceledError
	case requestContextErr == context.DeadlineExceeded && errors.Is(err, context.DeadlineExceeded):
		return requestDeadlineError
	default:
		return unknownOperationError
	}
}
