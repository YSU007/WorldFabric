//go:build etcdgrpc

package authoritykv

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// In-process adapters exercise the public store with no socket listeners.
type offlineTxnTransport func(context.Context, string, txnRequest, bool) (nativeTxnResponse, error)

func (f offlineTxnTransport) txn(ctx context.Context, endpoint string, request txnRequest, write bool) (nativeTxnResponse, error) {
	return f(ctx, endpoint, request, write)
}

func (offlineTxnTransport) close() error               { return nil }
func (offlineTxnTransport) requests() (uint64, uint64) { return 0, 0 }

func TestNativeEtcdOfflineExactReadPreservesSameResponseIdentity(t *testing.T) {
	etcd, err := NewEtcd([]string{"http://offline:2379"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const cluster, member = ^uint64(0), ^uint64(0) - 1
	etcd.native = offlineTxnTransport(func(_ context.Context, endpoint string, request txnRequest, write bool) (nativeTxnResponse, error) {
		txn, err := nativeEtcdRequest(request, write)
		if err != nil || write || endpoint != "http://offline:2379" || len(txn.Success) != 2 ||
			txn.Success[0].GetRequestRange().GetSerializable() {
			t.Fatalf("unexpected native read: %v, %v", txn, err)
		}
		reply := &pb.TxnResponse{
			Header:    &pb.ResponseHeader{ClusterId: cluster, MemberId: member, Revision: 47},
			Succeeded: true,
			Responses: []*pb.ResponseOp{
				{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{
					Kvs: []*mvccpb.KeyValue{{Key: []byte("a"), Value: []byte{7}, ModRevision: 45, Lease: 6}},
				}}},
				{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{}}},
			},
		}
		return nativeEtcdResponse(reply, request, false)
	})
	got, err := etcd.GetManyWithIdentity(context.Background(), []string{"a", "b"})
	if err != nil || got.ClusterID != cluster || got.MemberID != member || got.Revision != 47 || len(got.Values) != 1 ||
		got.Values[0].Key != "a" || got.Values[0].Revision != 45 || got.Values[0].LeaseID != 6 || !slices.Equal(got.Values[0].Data, []byte{7}) {
		t.Fatalf("incorrect same-response proof: %+v err=%v", got, err)
	}
}

func TestNativeEtcdOfflineWriteFencesAndNoUnknownRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ack      uint64
		rpcErr   error
		expected error
	}{
		{name: "matching", ack: 101},
		{name: "foreign rejection", ack: 102, expected: ErrClusterChanged},
		{name: "missing identity", expected: ErrResultUnknown},
		{name: "unavailable after invoke", rpcErr: status.Error(codes.Unavailable, "unknown reply"), expected: ErrResultUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			etcd, err := NewEtcd([]string{"http://first:2379", "http://second:2379"}, nil)
			if err != nil {
				t.Fatal(err)
			}
			var attempts []string
			etcd.native = offlineTxnTransport(func(_ context.Context, endpoint string, request txnRequest, write bool) (nativeTxnResponse, error) {
				attempts = append(attempts, endpoint)
				txn, err := nativeEtcdRequest(request, write)
				if err != nil || !write || len(txn.Compare) != 2 || len(txn.Success) != 1 || len(txn.Failure) != 0 ||
					txn.Compare[0].GetModRevision() != 123 || txn.Compare[1].GetVersion() != 0 ||
					!slices.Equal(txn.Success[0].GetRequestPut().GetValue(), []byte{7}) {
					t.Fatalf("write lost its fences or payload: %v, %v", txn, err)
				}
				if tc.rpcErr != nil {
					return nativeTxnResponse{}, nativeEtcdTxnError(tc.rpcErr, true)
				}
				return nativeEtcdResponse(&pb.TxnResponse{Header: &pb.ResponseHeader{ClusterId: tc.ack, Revision: 124}}, request, true)
			})
			ok, revision, err := etcd.TransactRevisionForCluster(context.Background(), 101,
				[]Check{{Key: "page", Revision: 123}, {Key: "receipt"}}, []Write{{Key: "page", Data: []byte{7}}})
			if ok || revision != 0 || !errors.Is(err, tc.expected) ||
				(tc.expected != nil && !errors.Is(err, ErrResultUnknown)) || !slices.Equal(attempts, []string{"http://first:2379"}) {
				t.Fatalf("unexpected comparison result or replay: ok=%t revision=%d attempts=%v err=%v", ok, revision, attempts, err)
			}
		})
	}
}

type offlineTxnClient struct {
	pb.KVClient
	invoke func(context.Context) error
}

func (c offlineTxnClient) Txn(ctx context.Context, _ *pb.TxnRequest, _ ...grpc.CallOption) (*pb.TxnResponse, error) {
	return nil, c.invoke(ctx)
}

func TestNativeEtcdOfflineRPCUsesEndpointAndParentDeadline(t *testing.T) {
	const endpoint = "http://offline:2379"
	for _, tc := range []struct {
		name   string
		client time.Duration
		parent time.Duration
	}{
		{name: "client supplies deadline", client: 20 * time.Millisecond, parent: time.Minute},
		{name: "earlier parent deadline wins", client: time.Minute, parent: 20 * time.Millisecond},
		{name: "negative client timeout disables its deadline", client: -time.Second, parent: 20 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			etcd, err := NewEtcd([]string{endpoint}, &http.Client{Timeout: tc.client})
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			kv := &nativeEtcdKV{timeout: etcd.client.Timeout, endpoints: map[string]nativeEtcdEndpoint{
				endpoint: {kv: offlineTxnClient{invoke: func(ctx context.Context) error {
					deadline, ok := ctx.Deadline()
					if !ok || deadline.Sub(start) > 200*time.Millisecond {
						t.Fatalf("lost earliest client/parent deadline: %v %t", deadline, ok)
					}
					<-ctx.Done()
					return status.FromContextError(ctx.Err()).Err()
				}}},
			}}
			etcd.native = kv
			ctx, cancel := context.WithTimeout(context.Background(), tc.parent)
			defer cancel()
			_, err = etcd.GetMany(ctx, []string{"a"})
			exact, writes := etcd.NativeKVRequests()
			if !errors.Is(err, context.DeadlineExceeded) || exact != 1 || writes != 0 {
				t.Fatalf("wrong deadline or request accounting: exact=%d writes=%d err=%v", exact, writes, err)
			}
		})
	}
}
