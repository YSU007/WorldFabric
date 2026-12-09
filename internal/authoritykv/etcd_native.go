package authoritykv

import (
	"context"
	"crypto/tls"
	"errors"

	"distributed_world_engine/internal/telemetry"
)

// nativeKVTransport is used only for exact linearizable reads and atomic
// writes. Snapshot pagers may also use nativeSnapshotRanges. Watch, lease
// RPCs, and other scans use the HTTP gateway.
type nativeKVTransport interface {
	txn(context.Context, string, txnRequest, bool) (nativeTxnResponse, error)
	close() error
	requests() (exactReads, writes uint64)
}

type nativeSnapshotRanges interface {
	snapshotRange(context.Context, string, rangeRequest) (rangeResponse, error)
}

func (e *Etcd) readSnapshotRange(ctx context.Context, request rangeRequest) (_ rangeResponse, readErr error) {
	transport, ok := e.native.(nativeSnapshotRanges)
	if !ok {
		return e.readRange(ctx, request)
	}
	ctx, finish := telemetry.StartWorkerSpan(ctx, "storage.etcd.grpc.snapshot_range")
	defer func() { finish(readErr) }()

	start := e.next.Add(1) - 1
	preferred := e.preferredReadIndex()
	failures := []error{ErrUnavailable}
	for i := range e.endpoints {
		if err := ctx.Err(); err != nil {
			return rangeResponse{}, err
		}
		page, err := transport.snapshotRange(ctx, e.preferredEndpoint(start, i, preferred), request)
		if err == nil {
			if validRange(page) {
				return page, nil
			}
			err = ErrUnavailable
		}
		if errors.Is(err, ErrRejected) || errors.Is(err, errResponseLimit) {
			return rangeResponse{}, err
		}
		failures = append(failures, err)
	}
	return rangeResponse{}, errors.Join(failures...)
}

type nativeTxnResponse struct {
	read       readTxnResponse
	operations int
}

// EnableNativeKV selects the optional protobuf transport before publishing
// the store. tlsConfig must be the authority client's TLS policy, if any.
func (e *Etcd) EnableNativeKV(tlsConfig *tls.Config) error {
	if e.native != nil {
		return ErrInvalid
	}
	transport, err := newNativeKV(e.endpoints, tlsConfig, e.client.Timeout)
	if err != nil {
		return err
	}
	e.native = transport
	return nil
}

func (e *Etcd) NativeKVEnabled() bool {
	return e.native != nil
}

// NativeKVRequests reports requests that reached the optional native KV stub.
func (e *Etcd) NativeKVRequests() (exactReads, writes uint64) {
	if e.native == nil {
		return 0, 0
	}
	return e.native.requests()
}

// CloseNativeKV releases the optional connections after the store stops
// accepting requests. It does not close the caller-owned HTTP transport.
func (e *Etcd) CloseNativeKV() error {
	if e.native == nil {
		return nil
	}
	return e.native.close()
}

func (e *Etcd) readExactNative(ctx context.Context, request txnRequest, keys []string, after int64, identified bool) (_ IdentifiedSnapshot, readErr error) {
	ctx, finish := telemetry.StartWorkerSpan(ctx, "storage.etcd.grpc.read_txn")
	defer func() { finish(readErr) }()
	start := e.next.Add(1) - 1
	preferred := e.preferredReadIndex()
	failures := []error{ErrUnavailable}
	for i := range e.endpoints {
		if err := ctx.Err(); err != nil {
			return IdentifiedSnapshot{}, err
		}
		reply, err := e.native.txn(ctx, e.preferredEndpoint(start, i, preferred), request, false)
		if err == nil {
			var snapshot IdentifiedSnapshot
			snapshot, err = decodeExactReadResponse(reply.read, keys, after, identified)
			if err == nil {
				return snapshot, nil
			}
		}
		if errors.Is(err, ErrReadMissing) || errors.Is(err, ErrReadLimit) || errors.Is(err, ErrRejected) {
			return IdentifiedSnapshot{}, err
		}
		failures = append(failures, err)
	}
	return IdentifiedSnapshot{}, errors.Join(failures...)
}
