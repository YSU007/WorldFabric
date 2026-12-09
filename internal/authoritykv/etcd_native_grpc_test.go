//go:build etcdgrpc

package authoritykv

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type nativeTxnTestServer struct {
	pb.UnimplementedKVServer
	txn func(*pb.TxnRequest) (*pb.TxnResponse, error)
}

func (s nativeTxnTestServer) Txn(_ context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	return s.txn(req)
}

func startNativeTxnTest(t *testing.T, txn func(*pb.TxnRequest) (*pb.TxnResponse, error)) string {
	t.Helper()
	addr, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterKVServer(server, nativeTxnTestServer{txn: txn})
	go func() { _ = server.Serve(addr) }()
	t.Cleanup(server.Stop)
	return "http://" + addr.Addr().String()
}

func nativeTxnTestStore(t *testing.T, endpoints []string, config *tls.Config) *Etcd {
	t.Helper()
	e, err := NewEtcd(endpoints, &http.Client{Timeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.EnableNativeKV(config); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.CloseNativeKV() })
	return e
}

func TestNativeEtcdExactReadKeepsProof(t *testing.T) {
	var calls atomic.Int64
	endpoint := startNativeTxnTest(t, func(req *pb.TxnRequest) (*pb.TxnResponse, error) {
		calls.Add(1)
		if len(req.Compare) != 0 || len(req.Failure) != 0 || len(req.Success) != 2 ||
			req.Success[0].GetRequestRange().GetSerializable() ||
			string(req.Success[0].GetRequestRange().GetKey()) != "a" ||
			string(req.Success[1].GetRequestRange().GetKey()) != "b" {
			t.Error("unexpected exact read transaction")
		}
		return &pb.TxnResponse{
			Header:    &pb.ResponseHeader{ClusterId: ^uint64(0), Revision: 72},
			Succeeded: true,
			Responses: []*pb.ResponseOp{
				{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{
					Kvs: []*mvccpb.KeyValue{{Key: []byte("a"), Value: []byte{0, 255}, ModRevision: 68, Lease: 42}},
				}}},
				{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{}}},
			},
		}, nil
	})
	e := nativeTxnTestStore(t, []string{endpoint, endpoint}, nil)
	got, err := e.GetManyWithIdentity(context.Background(), []string{"a", "b"})
	if err != nil || got.ClusterID != ^uint64(0) || got.Revision != 72 || len(got.Values) != 1 ||
		got.Values[0].Key != "a" || string(got.Values[0].Data) != "\x00\xff" ||
		got.Values[0].Revision != 68 || got.Values[0].LeaseID != 42 || calls.Load() != 1 || len(e.endpoints) != 1 {
		t.Fatalf("got %+v (calls %d), err %v", got, calls.Load(), err)
	}
}

func TestNativeEtcdWriteAcknowledgementsAreNotReplayed(t *testing.T) {
	tests := []struct {
		name       string
		cluster    uint64
		succeeded  bool
		status     error
		want       error
		wantCommit bool
	}{
		{name: "commit", cluster: 11, succeeded: true, wantCommit: true},
		{name: "comparison-rejected", cluster: 11},
		{name: "unidentified", succeeded: true, want: ErrResultUnknown},
		{name: "wrong-cluster-on-known-rejection", cluster: 12, want: ErrClusterChanged},
		{name: "timeout-after-delivery", status: status.Error(codes.DeadlineExceeded, "acknowledgement lost"), want: ErrResultUnknown},
		{name: "unavailable-after-delivery", status: status.Error(codes.Unavailable, "acknowledgement lost"), want: ErrResultUnknown},
		{name: "limit-rejected", status: rpctypes.ErrGRPCTooManyOps, want: ErrTransactionLimit},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int64
			first := startNativeTxnTest(t, func(req *pb.TxnRequest) (*pb.TxnResponse, error) {
				calls.Add(1)
				if len(req.Compare) != 2 || len(req.Success) != 2 || len(req.Failure) != 0 ||
					req.Compare[0].Target != pb.Compare_MOD || req.Compare[0].GetModRevision() != 70 ||
					req.Compare[1].Target != pb.Compare_VERSION || req.Compare[1].GetVersion() != 0 ||
					req.Success[0].GetRequestPut().GetLease() != 22 ||
					string(req.Success[0].GetRequestPut().GetValue()) != "\x00\xff" ||
					string(req.Success[1].GetRequestDeleteRange().GetKey()) != "b" {
					t.Error("unexpected write transaction")
				}
				if test.status != nil {
					return nil, test.status
				}
				reply := &pb.TxnResponse{Header: &pb.ResponseHeader{ClusterId: test.cluster, Revision: 77}, Succeeded: test.succeeded}
				if test.succeeded {
					reply.Responses = []*pb.ResponseOp{
						{Response: &pb.ResponseOp_ResponsePut{ResponsePut: &pb.PutResponse{}}},
						{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: &pb.DeleteRangeResponse{}}},
					}
				}
				return reply, nil
			})
			second := startNativeTxnTest(t, func(*pb.TxnRequest) (*pb.TxnResponse, error) {
				t.Error("write crossed to another endpoint after Invoke")
				return nil, status.Error(codes.Internal, "unintended replay")
			})
			e := nativeTxnTestStore(t, []string{first, second}, nil)
			ok, revision, err := e.TransactRevisionForCluster(context.Background(), 11,
				[]Check{{Key: "a", Revision: 70}, {Key: "b"}},
				[]Write{{Key: "a", LeaseID: 22, Data: []byte{0, 255}}, {Key: "b", Delete: true}})
			if ok != test.wantCommit || (revision == 77) != test.wantCommit || !errors.Is(err, test.want) || calls.Load() != 1 {
				t.Fatalf("commit %v, revision %d, calls %d, err %v", ok, revision, calls.Load(), err)
			}
			if errors.Is(test.want, ErrClusterChanged) && !errors.Is(err, ErrResultUnknown) {
				t.Fatalf("different cluster rejection was treated as definitive: %v", err)
			}
		})
	}
}

func TestNativeEtcdBeforeInvokeCanUseAnotherEndpoint(t *testing.T) {
	addr, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	first := "http://" + addr.Addr().String()
	if err := addr.Close(); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	second := startNativeTxnTest(t, func(*pb.TxnRequest) (*pb.TxnResponse, error) {
		calls.Add(1)
		return &pb.TxnResponse{Header: &pb.ResponseHeader{ClusterId: 11, Revision: 77}}, nil
	})
	e := nativeTxnTestStore(t, []string{first, second}, nil)
	applied, revision, err := e.TransactRevisionForCluster(context.Background(), 11, []Check{{Key: "a", Revision: 5}},
		[]Write{{Key: "a", Data: []byte{1}}})
	if err != nil || applied || revision != 0 || calls.Load() != 1 {
		t.Fatalf("commit %v, revision %d, calls %d, err %v", applied, revision, calls.Load(), err)
	}
}

func TestNativeEtcdHTTPSUsesAuthorityRootsAndServerName(t *testing.T) {
	var calls atomic.Int64
	server := grpc.NewServer()
	pb.RegisterKVServer(server, nativeTxnTestServer{txn: func(*pb.TxnRequest) (*pb.TxnResponse, error) {
		calls.Add(1)
		return &pb.TxnResponse{Header: &pb.ResponseHeader{ClusterId: 11, Revision: 7}, Succeeded: true,
			Responses: []*pb.ResponseOp{{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{}}}}}, nil
	}})
	endpoint := httptest.NewUnstartedServer(server)
	endpoint.EnableHTTP2 = true
	endpoint.StartTLS()
	t.Cleanup(endpoint.Close)
	roots := x509.NewCertPool()
	roots.AddCert(endpoint.Certificate())
	tlsConfig := &tls.Config{RootCAs: roots, ServerName: endpoint.Certificate().DNSNames[0], MinVersion: tls.VersionTLS12}
	good := nativeTxnTestStore(t, []string{endpoint.URL}, tlsConfig)
	snapshot, err := good.GetManyWithIdentity(context.Background(), []string{"a"})
	if err != nil || snapshot.ClusterID != 11 || calls.Load() != 1 {
		t.Fatalf("identified TLS request %+v, calls %d, err %v", snapshot, calls.Load(), err)
	}
	wrong := tlsConfig.Clone()
	wrong.ServerName = "wrong-etcd.example"
	bad := nativeTxnTestStore(t, []string{endpoint.URL}, wrong)
	if _, err := bad.GetManyWithIdentity(context.Background(), []string{"a"}); !errors.Is(err, ErrUnavailable) || calls.Load() != 1 {
		t.Fatalf("wrong ServerName reached the server, calls %d, err %v", calls.Load(), err)
	}
}

func TestNativeGRPCSnapshotPagesKeepPinnedRevision(t *testing.T) {
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("etcd binary is not installed")
	}
	addresses := reserveLocalAddresses(t, 2)
	endpoint, peer := "http://"+addresses[0], "http://"+addresses[1]
	startNativeEtcd(t, binary, t.TempDir(), endpoint, peer)
	client, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.EnableNativeKV(nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.CloseNativeKV() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	initial := []Write{{Key: "p/a", Data: []byte("original")}, {Key: "p/c", Data: []byte("original")}, {Key: "q/a", Data: []byte("outside")}}
	ok, firstRev, err := client.TransactRevision(ctx, nil, initial)
	if err != nil || !ok {
		t.Fatalf("write initial records: success=%t revision=%d error=%v", ok, firstRev, err)
	}
	first, err := client.ReadSnapshotPage(ctx, "p/", "", 0, 1)
	if err != nil || !first.More || first.ClusterID == 0 || first.Revision < firstRev || len(first.Values) != 1 || first.Values[0].Key != "p/a" {
		t.Fatalf("pin actual storage revision: %+v %v", first, err)
	}
	ok, nextRev, err := client.TransactRevision(ctx, nil, []Write{{Key: "p/b", Data: []byte("new")}, {Key: "p/c", Data: []byte("changed")}})
	if err != nil || !ok || nextRev <= first.Revision {
		t.Fatalf("advance storage revision: success=%t revision=%d error=%v", ok, nextRev, err)
	}
	next, err := client.ReadSnapshotPage(ctx, "p/", first.Values[0].Key, first.Revision, 1)
	if err != nil || next.More || next.Revision != first.Revision || next.ClusterID != first.ClusterID ||
		len(next.Values) != 1 || next.Values[0].Key != "p/c" || string(next.Values[0].Data) != "original" {
		t.Fatalf("pinned continuation mixed storage revisions: %+v %v", next, err)
	}
	// Adjacent windows meet at an existing key in the pinned snapshot.
	// A later inserted key must not escape the original revision.
	for _, expected := range []struct {
		start, end, key string
	}{{"p/", "p/c", "p/a"}, {"p/c", "p0", "p/c"}} {
		window, err := client.ReadSnapshotWindow(ctx, ReadWindow{Start: expected.start, End: expected.end, Limit: 1}, first.Revision)
		if err != nil || window.More || window.Revision != first.Revision || window.ClusterID != first.ClusterID ||
			len(window.Values) != 1 || window.Values[0].Key != expected.key || string(window.Values[0].Data) != "original" {
			t.Fatalf("pinned half-open window mixed revisions or bounds: %+v %v", window, err)
		}
	}
	if _, err := client.ReadSnapshotWindow(ctx, ReadWindow{Start: "p/c", End: "p/", Limit: 1}, first.Revision); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected inverted window to be rejected, got %v", err)
	}
	latest, err := client.ReadSnapshotPage(ctx, "p/", "", 0, 3)
	if err != nil || latest.More || latest.Revision < nextRev || len(latest.Values) != 3 ||
		latest.Values[1].Key != "p/b" || string(latest.Values[2].Data) != "changed" {
		t.Fatalf("latest revision missed committed changes: %+v %v", latest, err)
	}
	if _, err := client.ReadSnapshotPage(ctx, "p/", "", latest.Revision+100, 3); !errors.Is(err, ErrRejected) || errors.Is(err, ErrSnapshotCompacted) {
		t.Fatalf("expected future revision to be rejected, got %v", err)
	}

	body := fmt.Appendf(nil, "{\"revision\":\"%d\"}", nextRev)
	if _, err := client.post(ctx, endpoint, "/v3/kv/compaction", body); err != nil {
		t.Fatalf("compact historical snapshot: %v", err)
	}
	if _, err := client.ReadSnapshotPage(ctx, "p/", first.Values[0].Key, first.Revision, 1); !errors.Is(err, ErrSnapshotCompacted) {
		t.Fatalf("expected compacted revision, got %v", err)
	}
}
