package etcdtransport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"

	"distributed_world_engine/internal/authoritykv"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/stats"
)

// nativeKV is private to the benchmark. Its timed calls use the official
// client. The gateway remains available for the common untimed fixture setup.
type nativeKV struct {
	*authoritykv.Etcd
	client *clientv3.Client
}

var _ authoritykv.PrefixExactStore = (*nativeKV)(nil)
var _ authoritykv.PagedStore = (*nativeKV)(nil)
var _ authoritykv.RevisionStore = (*nativeKV)(nil)
var _ authoritykv.IdentifiedStore = (*nativeKV)(nil)
var _ authoritykv.ClusterRevisionStore = (*nativeKV)(nil)

func (n *nativeKV) ListRevision(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
	return n.ListRevisionWithPageSize(ctx, prefix, 2048)
}

func (n *nativeKV) ListRevisionWithPageSize(ctx context.Context, prefix string, limit int) ([]authoritykv.Value, int64, error) {
	reply, err := n.client.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithLimit(int64(limit)))
	if err != nil {
		return nil, 0, err
	}
	if reply.More {
		return nil, 0, authoritykv.ErrReadLimit
	}
	if reply.Header == nil || reply.Header.Revision < 1 || len(reply.Kvs) > limit {
		return nil, 0, authoritykv.ErrUnavailable
	}
	rows, err := rangeValues(reply.Kvs, prefix, reply.Header.Revision)
	return rows, reply.Header.Revision, err
}

func (n *nativeKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	_, exact, _, err := n.readTxn(ctx, "", 0, keys)
	return exact, err
}

func (n *nativeKV) ListWithExact(ctx context.Context, prefix string, limit int, keys []string) ([]authoritykv.Value, []authoritykv.Value, int64, error) {
	if prefix == "" || limit <= 0 || len(keys)+1 > authoritykv.MaxReadBatch {
		return nil, nil, 0, authoritykv.ErrInvalid
	}
	return n.readTxn(ctx, prefix, limit, keys)
}

func (n *nativeKV) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	var proof authoritykv.IdentifiedSnapshot
	_, rows, _, err := n.readTxnIdentity(ctx, "", 0, keys, &proof)
	if err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	proof.Values = rows
	return proof, nil
}

func (n *nativeKV) readTxn(ctx context.Context, prefix string, limit int, keys []string) ([]authoritykv.Value, []authoritykv.Value, int64, error) {
	return n.readTxnIdentity(ctx, prefix, limit, keys, nil)
}

func (n *nativeKV) readTxnIdentity(ctx context.Context, prefix string, limit int, keys []string,
	proof *authoritykv.IdentifiedSnapshot,
) ([]authoritykv.Value, []authoritykv.Value, int64, error) {
	if len(keys) > authoritykv.MaxReadBatch {
		return nil, nil, 0, authoritykv.ErrInvalid
	}
	ops := make([]clientv3.Op, 0, len(keys)+1)
	if prefix != "" {
		ops = append(ops, clientv3.OpGet(prefix, clientv3.WithPrefix(), clientv3.WithLimit(int64(limit))))
	}
	for _, key := range keys {
		ops = append(ops, clientv3.OpGet(key))
	}
	resp, err := n.client.Txn(ctx).Then(ops...).Commit()
	if err != nil {
		return nil, nil, 0, err
	}
	if !resp.Succeeded || resp.Header == nil || resp.Header.Revision < 1 || len(resp.Responses) != len(ops) {
		return nil, nil, 0, authoritykv.ErrUnavailable
	}
	at := resp.Header.Revision
	if proof != nil {
		if resp.Header.ClusterId == 0 || resp.Header.MemberId == 0 {
			return nil, nil, 0, authoritykv.ErrUnavailable
		}
		proof.Revision, proof.ClusterID, proof.MemberID = at, resp.Header.ClusterId, resp.Header.MemberId
	}
	results := resp.Responses
	var prefixRows []authoritykv.Value
	if prefix != "" {
		r := results[0].GetResponseRange()
		if r == nil || len(r.Kvs) > limit {
			return nil, nil, 0, authoritykv.ErrUnavailable
		}
		if r.More {
			return nil, nil, 0, authoritykv.ErrReadLimit
		}
		prefixRows, err = rangeValues(r.Kvs, prefix, at)
		if err != nil {
			return nil, nil, 0, err
		}
		results = results[1:]
	}
	exact := make([]authoritykv.Value, 0, len(keys))
	for i, op := range results {
		r := op.GetResponseRange()
		if r == nil || r.More || len(r.Kvs) > 1 {
			return nil, nil, 0, authoritykv.ErrUnavailable
		}
		if len(r.Kvs) == 0 {
			continue
		}
		if value, ok := fromNative(r.Kvs[0], at); ok && value.Key == keys[i] {
			exact = append(exact, value)
		} else {
			return nil, nil, 0, authoritykv.ErrUnavailable
		}
	}
	return prefixRows, exact, at, nil
}

func rangeValues(rows []*mvccpb.KeyValue, prefix string, at int64) ([]authoritykv.Value, error) {
	values := make([]authoritykv.Value, 0, len(rows))
	var previous string
	for _, row := range rows {
		value, ok := fromNative(row, at)
		if !ok || value.Key <= previous || !strings.HasPrefix(value.Key, prefix) {
			return nil, authoritykv.ErrUnavailable
		}
		values = append(values, value)
		previous = value.Key
	}
	return values, nil
}

func fromNative(row *mvccpb.KeyValue, at int64) (authoritykv.Value, bool) {
	if row == nil || len(row.Key) == 0 || row.ModRevision < 1 || row.ModRevision > at {
		return authoritykv.Value{}, false
	}
	return authoritykv.Value{Key: string(row.Key), Data: row.Value, Revision: row.ModRevision, LeaseID: row.Lease}, true
}

func (n *nativeKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	return n.transactRevision(ctx, 0, checks, writes)
}

func (n *nativeKV) TransactRevisionForCluster(ctx context.Context, cluster uint64, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	if cluster == 0 {
		return false, 0, authoritykv.ErrInvalid
	}
	return n.transactRevision(ctx, cluster, checks, writes)
}

func (n *nativeKV) transactRevision(ctx context.Context, cluster uint64, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	compares := make([]clientv3.Cmp, 0, len(checks))
	for _, check := range checks {
		if check.Revision == 0 {
			compares = append(compares, clientv3.Compare(clientv3.Version(check.Key), "=", 0))
		} else {
			compares = append(compares, clientv3.Compare(clientv3.ModRevision(check.Key), "=", check.Revision))
		}
	}
	ops := make([]clientv3.Op, 0, len(writes))
	for _, write := range writes {
		if write.Delete || write.LeaseID != 0 {
			return false, 0, fmt.Errorf("%w: benchmark only writes permanent canonical rows", authoritykv.ErrInvalid)
		}
		ops = append(ops, clientv3.OpPut(write.Key, string(write.Data)))
	}
	resp, err := n.client.Txn(ctx).If(compares...).Then(ops...).Commit()
	if err != nil {
		return false, 0, errors.Join(authoritykv.ErrResultUnknown, err)
	}
	expected := 0
	if resp.Succeeded {
		expected = len(writes)
	}
	if resp.Header == nil || resp.Header.Revision < 1 || len(resp.Responses) != expected {
		return false, 0, authoritykv.ErrResultUnknown
	}
	if cluster != 0 && resp.Header.ClusterId != cluster {
		return false, 0, errors.Join(authoritykv.ErrResultUnknown, authoritykv.ErrClusterChanged)
	}
	if !resp.Succeeded {
		return false, 0, nil
	}
	return true, resp.Header.Revision, nil
}

type wireCount struct {
	ranges, txns, requestBytes, responseBytes int64
}

func (c wireCount) since(prev wireCount) wireCount {
	return wireCount{c.ranges - prev.ranges, c.txns - prev.txns, c.requestBytes - prev.requestBytes, c.responseBytes - prev.responseBytes}
}

type wireMeter struct {
	ranges, txns, requestBytes, responseBytes atomic.Int64
}

func (m *wireMeter) snapshot() wireCount {
	return wireCount{m.ranges.Load(), m.txns.Load(), m.requestBytes.Load(), m.responseBytes.Load()}
}

type countedHTTP struct {
	net  http.RoundTripper
	wire *wireMeter
}

func (h countedHTTP) RoundTrip(req *http.Request) (*http.Response, error) {
	switch req.URL.Path {
	case "/v3/kv/range":
		h.wire.ranges.Add(1)
	case "/v3/kv/txn":
		h.wire.txns.Add(1)
	default:
		return h.net.RoundTrip(req)
	}
	h.wire.requestBytes.Add(req.ContentLength)
	res, err := h.net.RoundTrip(req)
	if err == nil {
		res.Body = countingBody{ReadCloser: res.Body, bytes: &h.wire.responseBytes}
	}
	return res, err
}

type countingBody struct {
	io.ReadCloser
	bytes *atomic.Int64
}

func (b countingBody) Read(dst []byte) (int, error) {
	n, err := b.ReadCloser.Read(dst)
	b.bytes.Add(int64(n))
	return n, err
}

type rpcMethod uint8

const (
	txMethod rpcMethod = iota + 1
	rangeMethod
)

type rpcMethodKey struct{}

type countedGRPC struct{ wire *wireMeter }

func (h countedGRPC) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (h countedGRPC) HandleConn(context.Context, stats.ConnStats)                       {}

func (h countedGRPC) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	switch info.FullMethodName {
	case "/etcdserverpb.KV/Txn":
		return context.WithValue(ctx, rpcMethodKey{}, txMethod)
	case "/etcdserverpb.KV/Range":
		return context.WithValue(ctx, rpcMethodKey{}, rangeMethod)
	default:
		return ctx
	}
}

func (h countedGRPC) HandleRPC(ctx context.Context, payload stats.RPCStats) {
	method, _ := ctx.Value(rpcMethodKey{}).(rpcMethod)
	if method == 0 {
		return
	}
	switch p := payload.(type) {
	case *stats.OutPayload:
		if method == txMethod {
			h.wire.txns.Add(1)
		} else {
			h.wire.ranges.Add(1)
		}
		h.wire.requestBytes.Add(int64(p.Length))
	case *stats.InPayload:
		h.wire.responseBytes.Add(int64(p.Length))
	}
}
