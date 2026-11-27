package authoritykv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

// MaxRowCAS bounds the number of conditional children in a single request.
const MaxRowCAS = 94

const (
	maxRowCASBytes     = 768 << 10
	maxRowCASJSONBytes = 1152 << 10
)

// RowCAS describes a permanent exact-key put conditional on its previous
// modification revision. Revision must be positive. Data must be nonempty
// and remains owned by the caller through the call.
type RowCAS struct {
	Key      string
	Revision int64
	Data     []byte
}

// RowCASResult distinguishes shared fence failure from independent row
// conflicts. When FencesMatched is true, Applied follows request order,
// including conflicts. Revision is the common commit revision of all applied
// rows, or zero when nothing was written.
type RowCASResult struct {
	FencesMatched bool
	Applied       []bool
	Revision      int64
}

// RowCASStore is an optional facility for independent permanent rows. Both
// shared exact modification-revision fences must match before any row can
// apply. Rows and fences must have disjoint keys. Passing rows commit together
// at one storage revision. ErrResultUnknown conveys no row outcome.
type RowCASStore interface {
	CompareAndPutRows(ctx context.Context, fences [2]Check, rows []RowCAS) (RowCASResult, error)
}

var _ RowCASStore = (*Etcd)(nil)

type rowCASRequest struct {
	Compare [2]wireCompare    `json:"compare"`
	Success []rowCASOperation `json:"success"`
}

type rowCASOperation struct {
	Txn rowCASChild `json:"request_txn"`
}

type rowCASChild struct {
	Compare [1]wireCompare   `json:"compare"`
	Success [1]wireOperation `json:"success"`
	Failure [1]rowCASProbeOp `json:"failure"`
}

type rowCASProbeOp struct {
	Range rowCASProbe `json:"request_range"`
}

type rowCASProbe struct {
	Key      []byte `json:"key"`
	KeysOnly bool   `json:"keys_only"`
}

func (e *Etcd) CompareAndPutRows(ctx context.Context, fences [2]Check, rows []RowCAS) (RowCASResult, error) {
	if err := ctx.Err(); err != nil {
		return RowCASResult{}, err
	}
	request, err := encodeRowCAS(fences, rows)
	if err != nil {
		return RowCASResult{}, err
	}
	start := e.next.Add(1) - 1
	failures := []error{ErrUnavailable}
	for i := range e.endpoints {
		if err := ctx.Err(); err != nil {
			return RowCASResult{}, err
		}
		raw, err := e.post(ctx, e.endpoint(start, i), txnPath, request)
		if err == nil {
			return decodeRowCAS(raw, fences, rows)
		}
		if errors.Is(err, ErrTransactionLimit) {
			return RowCASResult{}, err
		}
		if !errors.Is(err, errUnreachable) {
			// A transport error, or a generic HTTP rejection after a
			// request was dispatched, proves no per-row outcome.
			return RowCASResult{}, errors.Join(ErrResultUnknown, err)
		}
		failures = append(failures, err)
	}
	return RowCASResult{}, errors.Join(failures...)
}

func encodeRowCAS(fences [2]Check, rows []RowCAS) ([]byte, error) {
	if len(rows) == 0 {
		return nil, ErrInvalid
	}
	if len(rows) > MaxRowCAS {
		return nil, ErrTransactionLimit
	}
	seen := make(map[string]struct{}, len(fences)+len(rows))
	addKey := func(key string, revision int64) bool {
		if _, exists := seen[key]; exists || key == "" || revision < 1 {
			return false
		}
		seen[key] = struct{}{}
		return true
	}
	request := rowCASRequest{Success: make([]rowCASOperation, len(rows))}
	rawBytes := 0
	for i, fence := range fences {
		if !addKey(fence.Key, fence.Revision) {
			return nil, ErrInvalid
		}
		if len(fence.Key) > maxRowCASBytes-rawBytes {
			return nil, ErrTransactionLimit
		}
		rawBytes += len(fence.Key)
		request.Compare[i] = rowCASCompare(fence.Key, fence.Revision)
	}
	for i, row := range rows {
		if !addKey(row.Key, row.Revision) || len(row.Data) == 0 {
			return nil, ErrInvalid
		}
		if len(row.Key) > (maxRowCASBytes-rawBytes)/2 {
			return nil, ErrTransactionLimit
		}
		rawBytes += 2 * len(row.Key)
		if len(row.Data) > maxRowCASBytes-rawBytes {
			return nil, ErrTransactionLimit
		}
		rawBytes += len(row.Data)
		compare := rowCASCompare(row.Key, row.Revision)
		request.Success[i].Txn = rowCASChild{
			Compare: [1]wireCompare{compare},
			Success: [1]wireOperation{{Put: &putRequest{Key: compare.Key, Data: row.Data}}},
			// One selected operation in either branch. The keys-only
			// failure witness distinguishes a known miss from an ACK
			// missing both the success flag and the put acknowledgement.
			Failure: [1]rowCASProbeOp{{Range: rowCASProbe{Key: compare.Key, KeysOnly: true}}},
		}
	}
	body, err := json.Marshal(request)
	if err == nil && len(body) > maxRowCASJSONBytes {
		err = ErrTransactionLimit
	}
	return body, err
}

func rowCASCompare(key string, revision int64) wireCompare {
	return wireCompare{Key: []byte(key), Target: "MOD", Result: "EQUAL", ModRevision: strconv.FormatInt(revision, 10)}
}

type rowCASTxnAck struct {
	Header    *responseHeader   `json:"header"`
	Succeeded json.RawMessage   `json:"succeeded"`
	Responses []json.RawMessage `json:"responses"`
}

func (a rowCASTxnAck) branch() (succeeded, valid bool) {
	if a.Header == nil {
		return false, false
	}
	switch string(a.Succeeded) {
	case "true":
		return true, true
	case "", "false":
		// ProtoJSON omits the false zero value.
		return false, true
	default:
		return false, false
	}
}

func decodeRowCAS(raw []byte, fences [2]Check, rows []RowCAS) (RowCASResult, error) {
	invalid := func(reason string) (RowCASResult, error) {
		return RowCASResult{}, fmt.Errorf("%w: invalid row CAS acknowledgement: %s", ErrResultUnknown, reason)
	}
	var reply rowCASTxnAck
	if err := json.Unmarshal(raw, &reply); err != nil {
		return invalid("malformed response")
	}
	matched, valid := reply.branch()
	if !valid || reply.Header.Revision < 1 {
		return invalid("outer header or branch")
	}
	if !matched {
		if len(reply.Responses) != 0 {
			return invalid("outer failure has responses")
		}
		return RowCASResult{}, nil
	}
	rev := reply.Header.Revision
	fenceRev := max(fences[0].Revision, fences[1].Revision)
	if len(reply.Responses) != len(rows) || rev < fenceRev {
		return invalid("outer response count or revision")
	}
	results := RowCASResult{FencesMatched: true, Applied: make([]bool, len(rows))}
	for i, rawChild := range reply.Responses {
		var child rowCASTxnAck
		if !decodeOnlyResponseOp(rawChild, "response_txn", &child) {
			return invalid("child response operation")
		}
		applied, valid := child.branch()
		if !valid || len(child.Responses) != 1 {
			return invalid("child branch")
		}
		if !applied {
			if !decodeRowCASMiss(child.Responses[0], rows[i], rev) {
				return invalid("child revision mismatch witness")
			}
			continue
		}
		var put struct {
			Header *responseHeader `json:"header"`
		}
		if !decodeOnlyResponseOp(child.Responses[0], "response_put", &put) || put.Header == nil ||
			rev <= fenceRev || rev <= rows[i].Revision {
			return invalid("child put acknowledgement or commit revision")
		}
		// Only the outer response proves a storage revision. Child
		// headers may be empty even when their writes succeeded.
		results.Applied[i] = true
		results.Revision = rev
	}
	return results, nil
}

func decodeRowCASMiss(raw []byte, row RowCAS, revision int64) bool {
	var proof struct {
		Header *responseHeader `json:"header"`
		Values []wireValue     `json:"kvs"`
		More   bool            `json:"more"`
	}
	if !decodeOnlyResponseOp(raw, "response_range", &proof) || proof.Header == nil || proof.More || len(proof.Values) > 1 {
		return false
	}
	if len(proof.Values) == 0 {
		return true // The expected revision was positive, so a missing row is stale.
	}
	value := proof.Values[0]
	return string(value.Key) == row.Key && len(value.Data) == 0 &&
		value.Revision > 0 && value.Revision <= revision && value.Revision != row.Revision
}

func decodeOnlyResponseOp(raw []byte, name string, out any) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	start, err := decoder.Token()
	if err != nil || start != json.Delim('{') || !decoder.More() {
		return false
	}
	key, err := decoder.Token()
	if err != nil || key != name || decoder.Decode(out) != nil || decoder.More() {
		return false
	}
	end, err := decoder.Token()
	return err == nil && end == json.Delim('}')
}
