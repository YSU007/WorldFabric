package authoritykv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"distributed_world_engine/internal/telemetry"
)

const (
	rangePath        = "/v3/kv/range"
	txnPath          = "/v3/kv/txn"
	defaultRangeSize = 128
	maxRangePageSize = 4096
	maxResponseBytes = 32 << 20
)

var (
	errResponseLimit = errors.New("etcd response exceeds size limit")
	errUnreachable   = errors.New("unable to connect to etcd endpoint")
)

// Etcd uses the v3 JSON gateway by default. Its endpoints must belong to the
// same etcd cluster. A supplied HTTP transport must not retry transmitted POSTs.
type Etcd struct {
	endpoints                []string
	client                   *http.Client
	next                     atomic.Uint64
	readLeader               atomic.Pointer[leaderReadPreference]
	leaderPreferredWriteAcks atomic.Uint64
	watchNext                atomic.Uint64
	endpointInspection       endpointInspectionCache
	native                   nativeKVTransport
}

func NewEtcd(endpoints []string, client *http.Client) (*Etcd, error) {
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("%w: etcd endpoints are required", ErrInvalid)
	}
	normalized := make([]string, 0, len(endpoints))
	seen := make(map[string]struct{}, len(endpoints))
	for _, endpoint := range endpoints {
		u, err := url.Parse(endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
			u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
			u.RawPath != "" || (u.Path != "" && u.Path != "/") {
			return nil, fmt.Errorf("%w: invalid etcd endpoint", ErrInvalid)
		}
		endpoint = strings.TrimSuffix(endpoint, "/")
		if _, duplicate := seen[endpoint]; !duplicate {
			normalized = append(normalized, endpoint)
			seen[endpoint] = struct{}{}
		}
	}
	if client == nil {
		client = http.DefaultClient
	}
	configured := *client
	if configured.Timeout == 0 {
		configured.Timeout = 3 * time.Second
	}
	configured.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Etcd{endpoints: normalized, client: &configured}, nil
}

var _ ValueRevisionStore = (*Etcd)(nil)
var _ ChangedStore = (*Etcd)(nil)
var _ PagedStore = (*Etcd)(nil)
var _ IdentifiedStore = (*Etcd)(nil)

type responseHeader struct {
	Revision  int64       `json:"revision,string"`
	ClusterID json.Number `json:"cluster_id,omitempty"`
}

func (h responseHeader) clusterIdentity() (uint64, error) {
	if h.ClusterID == "" {
		return 0, nil
	}
	id, err := strconv.ParseUint(h.ClusterID.String(), 10, 64)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("%w: invalid etcd cluster identity", ErrUnavailable)
	}
	return id, nil
}

type rangeRequest struct {
	Key            []byte `json:"key"`
	End            []byte `json:"range_end,omitempty"`
	Limit          int    `json:"limit,string,omitempty"`
	Revision       int64  `json:"revision,string,omitempty"`
	Order          string `json:"sort_order,omitempty"`
	MinModRevision int64  `json:"min_mod_revision,string,omitempty"`
	KeysOnly       bool   `json:"keys_only,omitempty"`
	CountOnly      bool   `json:"count_only,omitempty"`
}

type wireValue struct {
	Key      []byte `json:"key"`
	Data     []byte `json:"value"`
	Revision int64  `json:"mod_revision,string"`
	LeaseID  int64  `json:"lease,string"`
}

type rangeResponse struct {
	Header responseHeader `json:"header"`
	Values []wireValue    `json:"kvs"`
	More   bool           `json:"more"`
	Count  int64          `json:"count,string"`
}

func (e *Etcd) Get(ctx context.Context, key string) (Value, bool, error) {
	if err := validateKey(key); err != nil {
		return Value{}, false, err
	}
	page, err := e.readRange(ctx, rangeRequest{Key: []byte(key)})
	if err != nil {
		return Value{}, false, err
	}
	if page.More || len(page.Values) > 1 {
		return Value{}, false, fmt.Errorf("%w: unexpected etcd key count", ErrUnavailable)
	}
	if len(page.Values) == 0 {
		return Value{}, false, nil
	}
	value := page.Values[0]
	if string(value.Key) != key {
		return Value{}, false, fmt.Errorf("%w: unexpected etcd key", ErrUnavailable)
	}
	return Value{Key: key, Data: value.Data, Revision: value.Revision, LeaseID: value.LeaseID}, true, nil
}

func (e *Etcd) List(ctx context.Context, prefix string) ([]Value, error) {
	values, _, err := e.ListRevision(ctx, prefix)
	return values, err
}

func (e *Etcd) ListRevision(ctx context.Context, prefix string) ([]Value, int64, error) {
	return e.ListRevisionWithPageSize(ctx, prefix, defaultRangeSize)
}

func (e *Etcd) ListRevisionWithPageSize(ctx context.Context, prefix string, pageSize int) ([]Value, int64, error) {
	snapshot, err := e.listRevisionWithPageSize(ctx, prefix, pageSize, false)
	return snapshot.Values, snapshot.Revision, err
}

func (e *Etcd) ListIdentifiedPrefix(ctx context.Context, prefix string, pageSize int) (IdentifiedSnapshot, error) {
	return e.listRevisionWithPageSize(ctx, prefix, pageSize, true)
}

func (e *Etcd) listRevisionWithPageSize(ctx context.Context, prefix string, pageSize int, requireIdentity bool) (IdentifiedSnapshot, error) {
	if pageSize < 1 || pageSize > maxRangePageSize {
		return IdentifiedSnapshot{}, fmt.Errorf("%w: invalid prefix page size", ErrInvalid)
	}
	start := []byte(prefix)
	if len(start) == 0 {
		start = []byte{0} // Together with an end of zero, selects all keys.
	}
	request := rangeRequest{Key: start, End: prefixEnd(prefix), Limit: pageSize, Order: "ASCEND"}
	var result []Value
	var previous string
	var floor int64
	var clusterID uint64
	restarted := false
	for {
		page, err := e.readRange(ctx, request)
		if errors.Is(err, errResponseLimit) && request.Limit > 1 {
			request.Limit /= 2
			continue
		}
		if errors.Is(err, ErrSnapshotCompacted) && request.Revision > 0 && !restarted {
			// This method chose the snapshot and has not exposed any rows.
			// Select a fresh revision and discard the entire old scan.
			restarted = true
			request.Key, request.Revision, request.Limit = start, 0, pageSize
			result, previous = nil, ""
			continue
		}
		if err != nil {
			return IdentifiedSnapshot{}, err
		}
		if requireIdentity {
			id, err := page.Header.clusterIdentity()
			if err != nil || id == 0 {
				return IdentifiedSnapshot{}, fmt.Errorf("%w: identified prefix page lacks a valid cluster identity", ErrUnavailable)
			}
			if clusterID != 0 && clusterID != id {
				return IdentifiedSnapshot{}, ErrClusterChanged
			}
			clusterID = id
		}
		if page.Header.Revision < floor || len(page.Values) > request.Limit {
			return IdentifiedSnapshot{}, fmt.Errorf("%w: invalid etcd prefix page", ErrUnavailable)
		}
		if request.Revision == 0 {
			request.Revision = page.Header.Revision
			floor = request.Revision
		}
		for _, value := range page.Values {
			key := string(value.Key)
			if key <= previous || !strings.HasPrefix(key, prefix) || value.Revision > request.Revision {
				return IdentifiedSnapshot{}, fmt.Errorf("%w: invalid etcd prefix response", ErrUnavailable)
			}
			result = append(result, Value{Key: key, Data: value.Data, Revision: value.Revision, LeaseID: value.LeaseID})
			previous = key
		}
		if !page.More {
			return IdentifiedSnapshot{Values: result, Revision: request.Revision, ClusterID: clusterID}, nil
		}
		if len(page.Values) == 0 {
			return IdentifiedSnapshot{}, fmt.Errorf("%w: empty partial etcd response", ErrUnavailable)
		}
		request.Key = append([]byte(previous), 0)
	}
}

func prefixEnd(prefix string) []byte {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 255 {
			end[i]++
			return end[:i+1]
		}
	}
	return []byte{0}
}

func (e *Etcd) readRange(ctx context.Context, request rangeRequest) (_ rangeResponse, readErr error) {
	ctx, finish := telemetry.StartWorkerSpan(ctx, "storage.etcd.http.range")
	defer func() { finish(readErr) }()
	body, err := json.Marshal(request)
	if err != nil {
		return rangeResponse{}, err
	}
	start := e.next.Add(1) - 1
	preferred := e.preferredReadIndex()
	var failures []error
	for i := range e.endpoints {
		if err := ctx.Err(); err != nil {
			return rangeResponse{}, err
		}
		endpoint := e.preferredEndpoint(start, i, preferred)
		raw, err := e.post(ctx, endpoint, rangePath, body)
		if err == nil {
			var page rangeResponse
			switch decodeErr := json.Unmarshal(raw, &page); {
			case decodeErr != nil:
				err = fmt.Errorf("decode etcd range response: %w", decodeErr)
			case !validRange(page):
				err = errors.New("invalid etcd range response")
			default:
				return page, nil
			}
		}
		if errors.Is(err, ErrRejected) {
			return rangeResponse{}, err
		}
		if errors.Is(err, errResponseLimit) {
			return rangeResponse{}, errors.Join(ErrUnavailable, err)
		}
		failures = append(failures, err)
	}
	return rangeResponse{}, errors.Join(append([]error{ErrUnavailable}, failures...)...)
}

func validRange(page rangeResponse) bool {
	if page.Header.Revision < 1 {
		return false
	}
	for _, value := range page.Values {
		if len(value.Key) == 0 || value.Revision < 1 || value.Revision > page.Header.Revision {
			return false
		}
	}
	return true
}

type wireCompare struct {
	Key         []byte `json:"key"`
	Target      string `json:"target"`
	Result      string `json:"result"`
	Version     string `json:"version,omitempty"`
	ModRevision string `json:"mod_revision,omitempty"`
	Value       []byte `json:"value,omitempty"`
}

type putRequest struct {
	Key     []byte `json:"key"`
	Data    []byte `json:"value,omitempty"`
	LeaseID int64  `json:"lease,string,omitempty"`
}

type wireOperation struct {
	Range  *rangeRequest `json:"request_range,omitempty"`
	Put    *putRequest   `json:"request_put,omitempty"`
	Delete *rangeRequest `json:"request_delete_range,omitempty"`
}

type txnRequest struct {
	Compare []wireCompare   `json:"compare,omitempty"`
	Success []wireOperation `json:"success,omitempty"`
	Failure []wireOperation `json:"failure,omitempty"`
}

type txnResponse struct {
	Header    responseHeader    `json:"header"`
	Succeeded bool              `json:"succeeded"`
	Responses []json.RawMessage `json:"responses"`
}

func (e *Etcd) Transact(ctx context.Context, checks []Check, writes []Write) (bool, error) {
	ok, _, err := e.TransactRevision(ctx, checks, writes)
	return ok, err
}

func (e *Etcd) TransactRevision(ctx context.Context, checks []Check, writes []Write) (bool, int64, error) {
	return e.TransactValueRevision(ctx, checks, nil, writes)
}

func (e *Etcd) TransactValueRevision(ctx context.Context, checks []Check, values []ValueCheck, writes []Write) (bool, int64, error) {
	return e.transactValueRevision(ctx, checks, values, writes, 0)
}

func (e *Etcd) TransactRevisionForCluster(ctx context.Context, cluster uint64, checks []Check, writes []Write) (bool, int64, error) {
	if cluster == 0 {
		return false, 0, ErrInvalid
	}
	return e.transactValueRevision(ctx, checks, nil, writes, cluster)
}

func (e *Etcd) transactValueRevision(ctx context.Context, checks []Check, values []ValueCheck, writes []Write, cluster uint64) (bool, int64, error) {
	if err := validateValueChecks(values); err != nil {
		return false, 0, err
	}
	if err := validateTransaction(checks, writes); err != nil {
		return false, 0, err
	}
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	request := txnRequest{Compare: make([]wireCompare, 0, len(checks)+len(values)), Success: make([]wireOperation, 0, len(writes))}
	for _, check := range checks {
		compare := wireCompare{Key: []byte(check.Key), Result: "EQUAL", Target: "MOD"}
		if check.Revision == 0 {
			compare.Target, compare.Version = "VERSION", "0"
		} else {
			compare.ModRevision = strconv.FormatInt(check.Revision, 10)
		}
		request.Compare = append(request.Compare, compare)
	}
	for _, check := range values {
		request.Compare = append(request.Compare, wireCompare{Key: []byte(check.Key), Result: "EQUAL", Target: "VALUE", Value: check.Data})
	}
	for _, write := range writes {
		key := []byte(write.Key)
		if write.Delete {
			request.Success = append(request.Success, wireOperation{Delete: &rangeRequest{Key: key}})
		} else {
			request.Success = append(request.Success, wireOperation{Put: &putRequest{Key: key, Data: write.Data, LeaseID: write.LeaseID}})
		}
	}
	var body []byte
	if e.native == nil {
		var err error
		body, err = json.Marshal(request)
		if err != nil {
			return false, 0, err
		}
	}
	start := e.next.Add(1) - 1
	preferred := e.preferredWriteIndex()
	var failures []error
	for i := range e.endpoints {
		if err := ctx.Err(); err != nil {
			return false, 0, err
		}
		endpoint := e.preferredEndpoint(start, i, preferred)
		header, succeeded, responses, err := e.writeTxnAttempt(ctx, endpoint, body, request)
		if err != nil {
			if errors.Is(err, ErrRejected) {
				return false, 0, err
			}
			if errors.Is(err, errUnreachable) {
				failures = append(failures, err)
				continue
			}
			return false, 0, errors.Join(ErrResultUnknown, err)
		}
		expected := 0
		if succeeded {
			expected = len(writes)
		}
		if header.Revision < 1 || responses != expected || (len(request.Compare) == 0 && !succeeded) {
			return false, 0, fmt.Errorf("%w: invalid etcd transaction acknowledgement", ErrResultUnknown)
		}
		if cluster != 0 {
			got, err := header.clusterIdentity()
			if err != nil || got == 0 {
				return false, 0, fmt.Errorf("%w: unidentified etcd transaction acknowledgement", ErrResultUnknown)
			}
			if got != cluster {
				return false, 0, errors.Join(ErrResultUnknown, ErrClusterChanged)
			}
		}
		if !succeeded {
			return false, 0, nil
		}
		if i == 0 && preferred >= 0 && len(writes) > 0 {
			e.leaderPreferredWriteAcks.Add(1)
		}
		return true, header.Revision, nil
	}
	return false, 0, errors.Join(append([]error{ErrUnavailable}, failures...)...)
}

func (e *Etcd) writeTxnAttempt(ctx context.Context, endpoint string, body []byte, request txnRequest) (_ responseHeader, _ bool, _ int, writeErr error) {
	if e.native != nil {
		ctx, finish := telemetry.StartWorkerSpan(ctx, "storage.etcd.grpc.write_txn")
		reply, err := e.native.txn(ctx, endpoint, request, true)
		finish(err)
		return reply.read.Header, reply.read.Succeeded, reply.operations, err
	}
	ctx, finish := telemetry.StartWorkerSpan(ctx, "storage.etcd.http.write_txn")
	defer func() { finish(writeErr) }()
	raw, err := e.post(ctx, endpoint, txnPath, body)
	if err != nil {
		return responseHeader{}, false, 0, err
	}
	var reply txnResponse
	if err := json.Unmarshal(raw, &reply); err != nil {
		return responseHeader{}, false, 0, err
	}
	return reply.Header, reply.Succeeded, len(reply.Responses), nil
}

// GetMany uses an unconditional, read-only transaction so the exact keys
// share one etcd revision. Retrying this operation cannot repeat a write.
func (e *Etcd) GetMany(ctx context.Context, keys []string) ([]Value, error) {
	snapshot, err := e.getMany(ctx, keys, 0, false)
	return snapshot.Values, err
}

func (e *Etcd) GetManyWithIdentity(ctx context.Context, keys []string) (IdentifiedSnapshot, error) {
	return e.getMany(ctx, keys, 0, true)
}

func (e *Etcd) GetManyAfter(ctx context.Context, keys []string, after int64) ([]Value, int64, error) {
	if after < 1 {
		return nil, 0, fmt.Errorf("%w: invalid changed read revision", ErrInvalid)
	}
	snapshot, err := e.getMany(ctx, keys, after, false)
	return snapshot.Values, snapshot.Revision, err
}

func (e *Etcd) getMany(ctx context.Context, keys []string, after int64, requireIdentity bool) (IdentifiedSnapshot, error) {
	if err := validateReadBatch(keys); err != nil {
		return IdentifiedSnapshot{}, err
	}
	request := txnRequest{Success: make([]wireOperation, len(keys))}
	if after > 0 {
		request.Compare = make([]wireCompare, len(keys))
	}
	for i, key := range keys {
		wireKey := []byte(key)
		op := &rangeRequest{Key: wireKey, MinModRevision: after}
		request.Success[i].Range = op
		if after > 0 {
			request.Compare[i] = wireCompare{Key: wireKey, Target: "VERSION", Result: "GREATER", Version: "0"}
		}
	}
	if e.native != nil {
		return e.readExactNative(ctx, request, keys, after, requireIdentity)
	}
	var snapshot IdentifiedSnapshot
	err := e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		snapshot, err = decodeExactRead(raw, keys, after, requireIdentity)
		return err
	})
	return snapshot, err
}

// Both exact and mixed reads can safely try another endpoint after a failed
// response. A bounded response or a definitive rejection leaves read policy
// to the caller rather than retrying the same request on another endpoint.
func (e *Etcd) readTxn(ctx context.Context, request txnRequest, decode func([]byte) error) (readErr error) {
	ctx, finish := telemetry.StartWorkerSpan(ctx, "storage.etcd.http.read_txn")
	defer func() { finish(readErr) }()
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	start := e.next.Add(1) - 1
	preferred := e.preferredReadIndex()
	failures := []error{ErrUnavailable}
	for i := range e.endpoints {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, err := e.post(ctx, e.preferredEndpoint(start, i, preferred), txnPath, body)
		if err == nil {
			err = decode(raw)
			if err == nil || errors.Is(err, ErrReadMissing) || errors.Is(err, ErrReadLimit) {
				return err
			}
			failures = append(failures, err)
			continue
		}
		if errors.Is(err, errResponseLimit) {
			return errors.Join(ErrReadLimit, err)
		}
		if errors.Is(err, ErrRejected) {
			return err
		}
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

type wireReadResult struct {
	Range *rangeResponse `json:"response_range"`
}

type readTxnResponse struct {
	memberID  uint64
	Header    responseHeader   `json:"header"`
	Succeeded bool             `json:"succeeded"`
	Responses []wireReadResult `json:"responses"`
}

func decodeExactRead(raw []byte, keys []string, after int64, requireIdentity bool) (IdentifiedSnapshot, error) {
	var reply readTxnResponse
	if requireIdentity {
		var identified struct {
			readTxnResponse
			Header struct {
				responseHeader
				MemberID json.RawMessage `json:"member_id"`
			} `json:"header"`
		}
		if err := json.Unmarshal(raw, &identified); err != nil {
			return IdentifiedSnapshot{}, err
		}
		reply = identified.readTxnResponse
		reply.Header = identified.Header.responseHeader
		if field := identified.Header.MemberID; field != nil {
			var number json.Number
			err := json.Unmarshal(field, &number)
			if err == nil {
				reply.memberID, err = strconv.ParseUint(number.String(), 10, 64)
			}
			if err != nil || reply.memberID == 0 {
				return IdentifiedSnapshot{}, fmt.Errorf("%w: invalid etcd member identity", ErrUnavailable)
			}
		}
	} else if err := json.Unmarshal(raw, &reply); err != nil {
		return IdentifiedSnapshot{}, err
	}
	return decodeExactReadResponse(reply, keys, after, requireIdentity)
}

func decodeExactReadResponse(reply readTxnResponse, keys []string, after int64, requireIdentity bool) (IdentifiedSnapshot, error) {
	revision := reply.Header.Revision
	if revision <= 0 || revision < after {
		return IdentifiedSnapshot{}, fmt.Errorf("%w: invalid exact read revision", ErrUnavailable)
	}
	if !reply.Succeeded && after > 0 && len(reply.Responses) == 0 {
		return IdentifiedSnapshot{}, ErrReadMissing
	}
	if !reply.Succeeded || len(reply.Responses) != len(keys) {
		return IdentifiedSnapshot{}, fmt.Errorf("%w: invalid exact read acknowledgement", ErrUnavailable)
	}
	var clusterID, memberID uint64
	if requireIdentity {
		id, err := reply.Header.clusterIdentity()
		if err != nil || id == 0 {
			return IdentifiedSnapshot{}, fmt.Errorf("%w: identified exact read lacks a valid cluster identity", ErrUnavailable)
		}
		clusterID, memberID = id, reply.memberID
	}
	rows, err := decodeExactRows(reply.Responses, keys, revision, after)
	if err != nil {
		return IdentifiedSnapshot{}, err
	}
	return IdentifiedSnapshot{Values: rows, Revision: revision, ClusterID: clusterID, MemberID: memberID}, nil
}

func decodeExactRows(responses []wireReadResult, keys []string, revision, after int64) ([]Value, error) {
	result := make([]Value, 0, len(keys))
	for i, op := range responses {
		if op.Range == nil || op.Range.More || len(op.Range.Values) > 1 {
			return nil, fmt.Errorf("%w: invalid exact read key count", ErrUnavailable)
		}
		if len(op.Range.Values) == 0 {
			continue
		}
		row := op.Range.Values[0]
		if string(row.Key) != keys[i] || row.Revision <= 0 || row.Revision < after || row.Revision > revision {
			return nil, fmt.Errorf("%w: invalid exact read row", ErrUnavailable)
		}
		if row.Revision > after {
			result = append(result, Value{Key: keys[i], Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
		}
	}
	return result, nil
}

func (e *Etcd) endpoint(start uint64, offset int) string {
	size := uint64(len(e.endpoints))
	return e.endpoints[(start%size+uint64(offset))%size]
}

func (e *Etcd) post(ctx context.Context, endpoint, path string, data []byte) ([]byte, error) {
	return e.postReading(ctx, endpoint, path, data, readFullResponse)
}

func (e *Etcd) postReading(ctx context.Context, endpoint, path string, data []byte,
	read func(io.Reader) ([]byte, error),
) ([]byte, error) {
	var connected atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	// A transaction can be absent, rejected, or committed when a response is
	// lost. Disable body replay in the default transport to preserve that signal.
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	response, err := e.client.Do(req)
	if err != nil {
		transport := e.client.Transport
		if transport == nil {
			transport = http.DefaultTransport
		}
		if _, standard := transport.(*http.Transport); standard && !connected.Load() {
			var dial *net.OpError
			if errors.As(err, &dial) && dial.Op == "dial" {
				return nil, errors.Join(errUnreachable, err)
			}
		}
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		var status struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		raw, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		decodeErr := json.Unmarshal(raw, &status)
		failure := fmt.Errorf("etcd HTTP %d: %s", response.StatusCode, status.Message)
		const outOfRange = 11 // gRPC OutOfRange in the etcd v3 gateway.
		if path == rangePath && decodeErr == nil && status.Code == outOfRange &&
			status.Message == "etcdserver: mvcc: required revision has been compacted" {
			return nil, errors.Join(ErrSnapshotCompacted, failure)
		}
		const invalidArgument = 3 // gRPC InvalidArgument in the etcd v3 gateway.
		if path == txnPath && response.StatusCode == http.StatusBadRequest && decodeErr == nil && status.Code == invalidArgument {
			switch status.Message {
			case "etcdserver: too many operations in txn request", "etcdserver: request is too large":
				return nil, errors.Join(ErrTransactionLimit, failure)
			}
		}
		if response.StatusCode >= 400 && response.StatusCode < 500 && response.StatusCode != http.StatusRequestTimeout && response.StatusCode != 499 {
			return nil, errors.Join(ErrRejected, failure)
		}
		return nil, failure
	}
	return read(response.Body)
}

func readFullResponse(body io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxResponseBytes {
		return nil, errResponseLimit
	}
	return raw, nil
}
