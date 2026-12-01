package authoritykv

import (
	"context"
	"crypto/tls"
	"errors"
)

// nativeKVTransport is used only for exact linearizable reads and atomic
// writes. Watch, lease RPCs, status, and range/prefix scans use the gateway.
type nativeKVTransport interface {
	txn(context.Context, string, txnRequest, bool) (nativeTxnResponse, error)
	close() error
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

// CloseNativeKV releases the optional connections after the store stops
// accepting requests. It does not close the caller-owned HTTP transport.
func (e *Etcd) CloseNativeKV() error {
	if e.native == nil {
		return nil
	}
	return e.native.close()
}

func (e *Etcd) readExactNative(ctx context.Context, request txnRequest, keys []string, after int64, identified bool) (IdentifiedSnapshot, error) {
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
