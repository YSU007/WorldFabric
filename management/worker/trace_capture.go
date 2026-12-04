package worker

import (
	"context"
	"maps"
	"sync"
	"time"

	v1 "distributed_world_engine/management/v1"
)

const (
	traceCaptureReceiptRetention = 5 * time.Minute
	maxTraceCaptureReceipts      = 64
)

type traceCaptureControl struct {
	mu       sync.Mutex
	receipts map[string]v1.TraceCaptureReceipt
}

func (b *Backend) TraceCaptureEnabled() bool { return b.telemetry.WindowedManagementTracesEnabled() }

func (b *Backend) TraceCapture(ctx context.Context, scope v1.ControlScope, request v1.TraceCaptureRequest) (v1.TraceCaptureReceipt, error) {
	if !b.TraceCaptureEnabled() {
		return v1.TraceCaptureReceipt{}, v1.ErrUnsupported
	}
	if err := request.Validate(); err != nil {
		return v1.TraceCaptureReceipt{}, err
	}
	if scope.InstanceID != b.id.Incarnation || scope.WorldID != b.id.World || scope.SpaceID != b.id.Space ||
		request.Worker != b.id.Worker {
		return v1.TraceCaptureReceipt{}, v1.ErrForbidden
	}
	control := &b.traceCapture
	control.mu.Lock()
	defer control.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return v1.TraceCaptureReceipt{}, err
	}
	now := time.Now()
	maps.DeleteFunc(control.receipts, func(_ string, receipt v1.TraceCaptureReceipt) bool {
		return now.Sub(receipt.EndsAt) >= traceCaptureReceiptRetention
	})
	if prior, ok := control.receipts[request.RequestID]; ok {
		if prior.TraceCaptureTarget == request.TraceCaptureTarget {
			return prior, nil
		}
		return v1.TraceCaptureReceipt{}, v1.ErrConflict
	}
	if len(control.receipts) >= maxTraceCaptureReceipts {
		return v1.TraceCaptureReceipt{}, v1.ErrUnavailable
	}
	window, opened := b.telemetry.OpenTraceCaptureWindow(now, time.Duration(request.DurationSeconds)*time.Second)
	if !opened {
		return v1.TraceCaptureReceipt{}, v1.ErrConflict
	}
	if control.receipts == nil {
		control.receipts = make(map[string]v1.TraceCaptureReceipt)
	}
	receipt := v1.TraceCaptureReceipt{ControlScope: scope, TraceCaptureTarget: request.TraceCaptureTarget,
		RequestID: request.RequestID, Outcome: "started", StartedAt: window.StartedAt.UTC(), EndsAt: window.EndsAt.UTC()}
	control.receipts[request.RequestID] = receipt
	return receipt, nil
}
