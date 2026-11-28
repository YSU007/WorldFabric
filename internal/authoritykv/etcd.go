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

// Etcd uses the official v3 JSON gateway. Its endpoints must belong to the
// same etcd cluster. A supplied transport must not retry transmitted POSTs.
type Etcd struct {
	endpoints       []string
	client          *http.Client
	next            atomic.Uint64
	readLeader      atomic.Pointer[leaderReadPreference]
	watchNext       atomic.Uint64
	fusedReadBudget int
}

func NewEtcd(endpoints []string, client *http.Client) (*Etcd, error) {
	return NewEtcdWithFusedReadBudget(endpoints, client, 0)
}

// NewEtcdWithFusedReadBudget selects an operation limit for mixed prefix and
// exact reads. Zero uses MaxReadBatch. An etcd server can impose a lower
// transaction limit.
func NewEtcdWithFusedReadBudget(endpoints []string, client *http.Client, maxOps int) (*Etcd, error) {
	if maxOps != 0 && (maxOps < MaxReadBatch || maxOps > MaxFusedReadBudget) {
		return nil, fmt.Errorf("%w: fused read budget must be between %d and %d or zero", ErrInvalid, MaxReadBatch, MaxFusedReadBudget)
	}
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
	return &Etcd{endpoints: normalized, client: &configured, fusedReadBudget: maxOps}, nil
}

// FusedReadBudget returns the local operation limit including the prefix range.
func (e *Etcd) FusedReadBudget() int {
	if e.fusedReadBudget == 0 {
		return MaxReadBatch
	}
	return e.fusedReadBudget
}

var _ ValueRevisionStore = (*Etcd)(nil)
var _ ChangedStore = (*Etcd)(nil)
var _ PagedStore = (*Etcd)(nil)

type responseHeader struct {
	Revision  int64       `json:"revision,string"`
	ClusterID json.Number `json:"cluster_id,omitempty"`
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
	if pageSize < 1 || pageSize > maxRangePageSize {
		return nil, 0, fmt.Errorf("%w: invalid prefix page size", ErrInvalid)
	}
	start := []byte(prefix)
	if len(start) == 0 {
		start = []byte{0} // Together with an end of zero, selects all keys.
	}
	request := rangeRequest{Key: start, End: prefixEnd(prefix), Limit: pageSize, Order: "ASCEND"}
	var result []Value
	var previous string
	var floor int64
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
			return nil, 0, err
		}
		if page.Header.Revision < floor || len(page.Values) > request.Limit {
			return nil, 0, fmt.Errorf("%w: invalid etcd prefix page", ErrUnavailable)
		}
		if request.Revision == 0 {
			request.Revision = page.Header.Revision
			floor = request.Revision
		}
		for _, value := range page.Values {
			key := string(value.Key)
			if key <= previous || !strings.HasPrefix(key, prefix) || value.Revision > request.Revision {
				return nil, 0, fmt.Errorf("%w: invalid etcd prefix response", ErrUnavailable)
			}
			result = append(result, Value{Key: key, Data: value.Data, Revision: value.Revision, LeaseID: value.LeaseID})
			previous = key
		}
		if !page.More {
			return result, request.Revision, nil
		}
		if len(page.Values) == 0 {
			return nil, 0, fmt.Errorf("%w: empty partial etcd response", ErrUnavailable)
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

func (e *Etcd) readRange(ctx context.Context, request rangeRequest) (rangeResponse, error) {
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
		endpoint := e.readEndpoint(start, i, preferred)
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
	body, err := json.Marshal(request)
	if err != nil {
		return false, 0, err
	}
	start := e.next.Add(1) - 1
	var failures []error
	for i := range e.endpoints {
		if err := ctx.Err(); err != nil {
			return false, 0, err
		}
		raw, err := e.post(ctx, e.endpoint(start, i), txnPath, body)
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
		var reply txnResponse
		if err := json.Unmarshal(raw, &reply); err != nil {
			return false, 0, errors.Join(ErrResultUnknown, err)
		}
		expected := 0
		if reply.Succeeded {
			expected = len(writes)
		}
		if reply.Header.Revision < 1 || len(reply.Responses) != expected || (len(request.Compare) == 0 && !reply.Succeeded) {
			return false, 0, fmt.Errorf("%w: invalid etcd transaction acknowledgement", ErrResultUnknown)
		}
		if !reply.Succeeded {
			return false, 0, nil
		}
		return true, reply.Header.Revision, nil
	}
	return false, 0, errors.Join(append([]error{ErrUnavailable}, failures...)...)
}

// GetMany uses an unconditional, read-only transaction so the exact keys
// share one etcd revision. Retrying this operation cannot repeat a write.
func (e *Etcd) GetMany(ctx context.Context, keys []string) ([]Value, error) {
	rows, _, err := e.getMany(ctx, keys, 0)
	return rows, err
}

func (e *Etcd) GetManyAfter(ctx context.Context, keys []string, after int64) ([]Value, int64, error) {
	if after < 1 {
		return nil, 0, fmt.Errorf("%w: invalid changed read revision", ErrInvalid)
	}
	return e.getMany(ctx, keys, after)
}

func (e *Etcd) getMany(ctx context.Context, keys []string, after int64) ([]Value, int64, error) {
	if err := validateReadBatch(keys); err != nil {
		return nil, 0, err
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
	var rows []Value
	var revision int64
	err := e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		rows, revision, err = decodeExactRead(raw, keys, after)
		return err
	})
	return rows, revision, err
}

// Both exact and mixed reads can safely try another endpoint after a failed
// response. A bounded response or a definitive rejection leaves read policy
// to the caller rather than retrying the same request on another endpoint.
func (e *Etcd) readTxn(ctx context.Context, request txnRequest, decode func([]byte) error) error {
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
		raw, err := e.post(ctx, e.readEndpoint(start, i, preferred), txnPath, body)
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
	Header    responseHeader   `json:"header"`
	Succeeded bool             `json:"succeeded"`
	Responses []wireReadResult `json:"responses"`
}

func decodeExactRead(raw []byte, keys []string, after int64) ([]Value, int64, error) {
	var reply readTxnResponse
	if err := json.Unmarshal(raw, &reply); err != nil {
		return nil, 0, err
	}
	revision := reply.Header.Revision
	if revision <= 0 || revision < after {
		return nil, 0, fmt.Errorf("%w: invalid exact read revision", ErrUnavailable)
	}
	if !reply.Succeeded && after > 0 && len(reply.Responses) == 0 {
		return nil, 0, ErrReadMissing
	}
	if !reply.Succeeded || len(reply.Responses) != len(keys) {
		return nil, 0, fmt.Errorf("%w: invalid exact read acknowledgement", ErrUnavailable)
	}
	rows, err := decodeExactRows(reply.Responses, keys, revision, after)
	if err != nil {
		return nil, 0, err
	}
	return rows, revision, nil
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
