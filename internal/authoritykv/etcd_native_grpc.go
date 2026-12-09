//go:build etcdgrpc

package authoritykv

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type nativeEtcdEndpoint struct {
	connection *grpc.ClientConn
	kv         pb.KVClient
}

type nativeEtcdKV struct {
	endpoints  map[string]nativeEtcdEndpoint
	timeout    time.Duration
	exactReads atomic.Uint64
	writes     atomic.Uint64
}

func newNativeKV(endpoints []string, tlsConfig *tls.Config, timeout time.Duration) (nativeKVTransport, error) {
	transport := &nativeEtcdKV{endpoints: make(map[string]nativeEtcdEndpoint, len(endpoints)), timeout: timeout}
	for _, endpoint := range endpoints {
		conn, err := nativeEtcdConnect(endpoint, tlsConfig)
		if err != nil {
			return nil, errors.Join(err, transport.close())
		}
		transport.endpoints[endpoint] = nativeEtcdEndpoint{connection: conn, kv: pb.NewKVClient(conn)}
		conn.Connect()
	}
	return transport, nil
}

func nativeEtcdConnect(endpoint string, tlsConfig *tls.Config) (*grpc.ClientConn, error) {
	origin, err := url.Parse(endpoint)
	if err != nil || origin.Hostname() == "" {
		return nil, ErrInvalid
	}
	port := origin.Port()
	var creds credentials.TransportCredentials
	switch origin.Scheme {
	case "http":
		if tlsConfig != nil {
			return nil, fmt.Errorf("%w: cannot use authority TLS credentials with %s", ErrInvalid, endpoint)
		}
		if port == "" {
			port = "80"
		}
		creds = insecure.NewCredentials()
	case "https":
		if port == "" {
			port = "443"
		}
		config := &tls.Config{MinVersion: tls.VersionTLS12}
		if tlsConfig != nil {
			config = tlsConfig.Clone()
		}
		if config.ServerName == "" {
			config.ServerName = origin.Hostname()
		}
		creds = credentials.NewTLS(config)
	default:
		return nil, ErrInvalid
	}
	address := net.JoinHostPort(origin.Hostname(), port)
	return grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(creds),
		grpc.WithNoProxy(), grpc.WithDisableServiceConfig(), grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxResponseBytes)))
}

func (e *nativeEtcdKV) requests() (exactReads, writes uint64) {
	return e.exactReads.Load(), e.writes.Load()
}

func (e *nativeEtcdKV) close() error {
	var result error
	for _, endpoint := range e.endpoints {
		result = errors.Join(result, endpoint.connection.Close())
	}
	return result
}

func (e *nativeEtcdKV) txn(ctx context.Context, endpoint string, request txnRequest, write bool) (nativeTxnResponse, error) {
	member, found := e.endpoints[endpoint]
	if !found {
		return nativeTxnResponse{}, ErrInvalid
	}
	native, err := nativeEtcdRequest(request, write)
	if err != nil {
		return nativeTxnResponse{}, errors.Join(ErrRejected, err)
	}
	if e.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.timeout)
		defer cancel()
	}
	if write {
		// Only failures observed before the stub starts may reach another
		// endpoint. An Unavailable status after Invoke cannot prove no commit.
		if err := awaitNativeEtcdConnection(ctx, endpoint, member.connection); err != nil {
			return nativeTxnResponse{}, err
		}
	}
	// Keep configured retries disabled and disable buffering the sent
	// message for retry. The library can still replace an unprocessed stream
	// before sending the body, which cannot duplicate a committed operation.
	if write {
		e.writes.Add(1)
	} else {
		e.exactReads.Add(1)
	}
	reply, err := member.kv.Txn(ctx, native, grpc.MaxRetryRPCBufferSize(0))
	if err != nil {
		return nativeTxnResponse{}, errors.Join(nativeEtcdTxnError(err, write), ctx.Err())
	}
	return nativeEtcdResponse(reply, request, write)
}

func (e *nativeEtcdKV) snapshotRange(ctx context.Context, endpoint string, request rangeRequest) (rangeResponse, error) {
	member, found := e.endpoints[endpoint]
	if !found {
		return rangeResponse{}, ErrInvalid
	}
	if e.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.timeout)
		defer cancel()
	}
	query := &pb.RangeRequest{
		Key: request.Key, RangeEnd: request.End, Limit: int64(request.Limit), Revision: request.Revision,
		Serializable: request.Revision > 0,
	}
	reply, err := member.kv.Range(ctx, query, grpc.MaxRetryRPCBufferSize(0))
	if query.Serializable && errors.Is(err, rpctypes.ErrGRPCFutureRev) {
		// A member may have yet to apply the selected revision. Use a
		// linearizable read before reporting that this revision is in the future.
		query.Serializable = false
		reply, err = member.kv.Range(ctx, query, grpc.MaxRetryRPCBufferSize(0))
	}
	if err != nil {
		if errors.Is(err, rpctypes.ErrGRPCCompacted) {
			return rangeResponse{}, errors.Join(ErrSnapshotCompacted, err)
		}
		if errors.Is(err, rpctypes.ErrGRPCFutureRev) || status.Code(err) == codes.InvalidArgument {
			return rangeResponse{}, errors.Join(ErrRejected, err)
		}
		mapped := nativeEtcdTxnError(err, false)
		if errors.Is(mapped, ErrReadLimit) {
			return rangeResponse{}, errors.Join(ErrUnavailable, errResponseLimit, mapped)
		}
		return rangeResponse{}, errors.Join(mapped, ctx.Err())
	}
	if reply == nil || reply.Header == nil || reply.Header.ClusterId == 0 || len(reply.Kvs) > request.Limit {
		return rangeResponse{}, ErrUnavailable
	}
	page := rangeResponse{Header: responseHeader{
		Revision: reply.Header.Revision, ClusterID: json.Number(strconv.FormatUint(reply.Header.ClusterId, 10)),
	}, More: reply.More, Count: reply.Count, Values: make([]wireValue, 0, len(reply.Kvs))}
	for _, kv := range reply.Kvs {
		if kv == nil {
			return rangeResponse{}, ErrUnavailable
		}
		page.Values = append(page.Values, wireValue{Key: kv.Key, Data: kv.Value, Revision: kv.ModRevision, LeaseID: kv.Lease})
	}
	return page, nil
}

func awaitNativeEtcdConnection(ctx context.Context, endpoint string, conn *grpc.ClientConn) error {
	for {
		state := conn.GetState()
		switch state {
		case connectivity.Ready:
			return nil
		case connectivity.TransientFailure, connectivity.Shutdown:
			return fmt.Errorf("%w: %s connection is %s", errUnreachable, endpoint, state)
		case connectivity.Idle:
			conn.Connect()
		}
		if !conn.WaitForStateChange(ctx, state) {
			return errors.Join(errUnreachable, ctx.Err())
		}
	}
}

func nativeEtcdTxnError(err error, write bool) error {
	switch {
	case errors.Is(err, rpctypes.ErrGRPCTooManyOps), errors.Is(err, rpctypes.ErrGRPCRequestTooLarge):
		return errors.Join(ErrTransactionLimit, err)
	case errors.Is(err, rpctypes.ErrGRPCPermissionDenied), errors.Is(err, rpctypes.ErrGRPCInvalidAuthToken),
		errors.Is(err, rpctypes.ErrGRPCLeaseNotFound):
		return errors.Join(ErrRejected, err)
	case !write && status.Code(err) == codes.ResourceExhausted &&
		strings.HasPrefix(status.Convert(err).Message(), "grpc: received message larger than max"):
		return errors.Join(ErrReadLimit, err)
	default:
		return err
	}
}

func nativeEtcdRequest(request txnRequest, write bool) (*pb.TxnRequest, error) {
	if len(request.Failure) != 0 {
		return nil, ErrInvalid
	}
	txn := &pb.TxnRequest{Compare: make([]*pb.Compare, 0, len(request.Compare)), Success: make([]*pb.RequestOp, 0, len(request.Success))}
	for _, compare := range request.Compare {
		c := &pb.Compare{Key: compare.Key}
		switch compare.Result {
		case "EQUAL":
			c.Result = pb.Compare_EQUAL
		case "GREATER":
			c.Result = pb.Compare_GREATER
		default:
			return nil, ErrInvalid
		}
		switch compare.Target {
		case "VERSION":
			if compare.Version != "0" {
				return nil, ErrInvalid
			}
			c.Target = pb.Compare_VERSION
			c.TargetUnion = &pb.Compare_Version{Version: 0}
		case "MOD":
			revision, err := strconv.ParseInt(compare.ModRevision, 10, 64)
			if err != nil || revision <= 0 {
				return nil, ErrInvalid
			}
			c.Target = pb.Compare_MOD
			c.TargetUnion = &pb.Compare_ModRevision{ModRevision: revision}
		case "VALUE":
			c.Target = pb.Compare_VALUE
			c.TargetUnion = &pb.Compare_Value{Value: compare.Value}
		default:
			return nil, ErrInvalid
		}
		txn.Compare = append(txn.Compare, c)
	}
	for _, op := range request.Success {
		entry := &pb.RequestOp{}
		switch {
		case !write && op.Range != nil && len(op.Range.End) == 0 && op.Range.Revision == 0 &&
			op.Range.Limit == 0 && op.Range.Order == "" && !op.Range.KeysOnly && !op.Range.CountOnly:
			entry.Request = &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: op.Range.Key, MinModRevision: op.Range.MinModRevision}}
		case write && op.Put != nil:
			entry.Request = &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: op.Put.Key, Value: op.Put.Data, Lease: op.Put.LeaseID}}
		case write && op.Delete != nil:
			entry.Request = &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: op.Delete.Key}}
		default:
			return nil, ErrInvalid
		}
		txn.Success = append(txn.Success, entry)
	}
	return txn, nil
}

func nativeEtcdResponse(reply *pb.TxnResponse, request txnRequest, write bool) (nativeTxnResponse, error) {
	if reply == nil || reply.Header == nil {
		return nativeTxnResponse{}, ErrUnavailable
	}
	header := responseHeader{Revision: reply.Header.Revision}
	if reply.Header.ClusterId != 0 {
		header.ClusterID = json.Number(strconv.FormatUint(reply.Header.ClusterId, 10))
	}
	result := nativeTxnResponse{
		read:       readTxnResponse{Header: header, memberID: reply.Header.MemberId, Succeeded: reply.Succeeded},
		operations: len(reply.Responses),
	}
	if write {
		if reply.Succeeded && len(reply.Responses) == len(request.Success) {
			for i, op := range reply.Responses {
				if request.Success[i].Put != nil && op.GetResponsePut() == nil ||
					request.Success[i].Delete != nil && op.GetResponseDeleteRange() == nil {
					return nativeTxnResponse{}, ErrUnavailable
				}
			}
		}
		return result, nil
	}
	result.read.Responses = make([]wireReadResult, len(reply.Responses))
	for i, op := range reply.Responses {
		r := op.GetResponseRange()
		if r == nil || len(r.Kvs) > 1 {
			return nativeTxnResponse{}, ErrUnavailable
		}
		row := &rangeResponse{More: r.More}
		if len(r.Kvs) != 0 {
			kv := r.Kvs[0]
			if kv == nil {
				return nativeTxnResponse{}, ErrUnavailable
			}
			row.Values = []wireValue{{Key: kv.Key, Data: kv.Value, Revision: kv.ModRevision, LeaseID: kv.Lease}}
		}
		result.read.Responses[i].Range = row
	}
	return result, nil
}
