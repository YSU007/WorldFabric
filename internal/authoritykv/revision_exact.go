package authoritykv

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// ExactRevisionHint names an exact key and optionally a previously captured
// revision. A zero revision requests the complete value.
type ExactRevisionHint struct {
	Key      string
	Revision int64
}

// RevisionExactSnapshot separates present exact rows from proven unchanged
// revisions. Missing exact rows are omitted from both groups. A proof applies
// only to the supplied key and revision in the same store namespace.
type RevisionExactSnapshot struct {
	Prefix    []Value
	Rows      []Value
	Unchanged []Check
	Revision  int64
	ClusterID uint64 // Set by GetManyWithRevisionHints.
	UsedHints bool
}

// ListWithRevisionHints reads a bounded prefix and the exact keys in one
// linearizable transaction. Each hinted key must exist at least at the hinted
// revision, or an unfiltered branch reads all keys. No new write is issued.
func (e *Etcd) ListWithRevisionHints(ctx context.Context, prefix string, limit int, hints []ExactRevisionHint) (RevisionExactSnapshot, error) {
	keys, hinted, err := revisionHintKeys(hints)
	if err != nil {
		return RevisionExactSnapshot{}, err
	}
	if !hinted {
		markers, rows, revision, err := e.ListWithExact(ctx, prefix, limit, keys)
		if err != nil {
			return RevisionExactSnapshot{}, err
		}
		return RevisionExactSnapshot{Prefix: markers, Rows: rows, Revision: revision}, nil
	}
	if err := validatePrefixExact(limit, keys); err != nil {
		return RevisionExactSnapshot{}, err
	}

	start := []byte(prefix)
	if len(start) == 0 {
		start = []byte{0}
	}
	scope := wireOperation{Range: &rangeRequest{Key: start, End: prefixEnd(prefix), Limit: limit}}
	request := txnRequest{
		Compare: make([]wireCompare, 0, len(hints)),
		Success: []wireOperation{scope},
		Failure: []wireOperation{scope},
	}
	request = appendRevisionHintOps(request, hints)
	var sample RevisionExactSnapshot
	err = e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		sample, err = decodeRevisionExactSnapshot(raw, prefix, limit, hints)
		return err
	})
	return sample, err
}

// GetManyWithRevisionHints applies the same revision proofs to an exact
// batch. The header identifies the cluster of both the proofs and values.
func (e *Etcd) GetManyWithRevisionHints(ctx context.Context, hints []ExactRevisionHint) (RevisionExactSnapshot, error) {
	keys, hinted, err := revisionHintKeys(hints)
	if err != nil {
		return RevisionExactSnapshot{}, err
	}
	if !hinted {
		full, err := e.GetManyWithIdentity(ctx, keys)
		return RevisionExactSnapshot{Rows: full.Values, Revision: full.Revision, ClusterID: full.ClusterID}, err
	}
	if err := validateReadBatch(keys); err != nil {
		return RevisionExactSnapshot{}, err
	}
	request := appendRevisionHintOps(txnRequest{
		Compare: make([]wireCompare, 0, len(hints)),
		Success: make([]wireOperation, 0, len(hints)),
		Failure: make([]wireOperation, 0, len(hints)),
	}, hints)
	var sample RevisionExactSnapshot
	err = e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		sample, err = decodeRevisionExactSnapshot(raw, "", 0, hints)
		return err
	})
	return sample, err
}

func revisionHintKeys(hints []ExactRevisionHint) ([]string, bool, error) {
	keys := make([]string, len(hints))
	hinted := false
	for i, hint := range hints {
		if hint.Revision < 0 || hint.Revision == math.MaxInt64 {
			return nil, false, fmt.Errorf("%w: invalid exact revision hint", ErrInvalid)
		}
		keys[i] = hint.Key
		hinted = hinted || hint.Revision > 0
	}
	return keys, hinted, nil
}

func appendRevisionHintOps(request txnRequest, hints []ExactRevisionHint) txnRequest {
	for _, hint := range hints {
		key := []byte(hint.Key)
		whole := wireOperation{Range: &rangeRequest{Key: key}}
		request.Failure = append(request.Failure, whole)
		if hint.Revision == 0 {
			request.Success = append(request.Success, whole)
			continue
		}
		// MOD > old-1 proves existence at no older than the hint. The
		// inclusive filter returns every newer row, so an empty result
		// with one live KV proves exactly the hinted revision.
		request.Compare = append(request.Compare, wireCompare{
			Key: key, Target: "MOD", Result: "GREATER", ModRevision: strconv.FormatInt(hint.Revision-1, 10),
		})
		request.Success = append(request.Success, wireOperation{
			Range: &rangeRequest{Key: key, MinModRevision: hint.Revision + 1},
		})
	}
	return request
}

type revisionExactOperation struct {
	Range       *rangeResponse  `json:"response_range"`
	Put         json.RawMessage `json:"response_put,omitempty"`
	DeleteRange json.RawMessage `json:"response_delete_range,omitempty"`
	Txn         json.RawMessage `json:"response_txn,omitempty"`
}

type revisionExactReply struct {
	Header    responseHeader           `json:"header"`
	Succeeded bool                     `json:"succeeded"`
	Responses []revisionExactOperation `json:"responses"`
}

func decodeRevisionExactSnapshot(raw []byte, prefix string, limit int, hints []ExactRevisionHint) (RevisionExactSnapshot, error) {
	var reply revisionExactReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		return RevisionExactSnapshot{}, err
	}
	revision := reply.Header.Revision
	var clusterID uint64
	offset := 1
	if limit == 0 {
		offset = 0
		var err error
		clusterID, err = reply.Header.clusterIdentity()
		if err != nil || clusterID == 0 {
			return RevisionExactSnapshot{}, fmt.Errorf("%w: revision-hinted exact read lacks a valid cluster identity", ErrUnavailable)
		}
	}
	if revision <= 0 || len(reply.Responses) != len(hints)+offset {
		return RevisionExactSnapshot{}, fmt.Errorf("%w: incomplete revision-hinted read", ErrUnavailable)
	}
	if err := validateRevisionHintOperations(reply.Responses, revision); err != nil {
		return RevisionExactSnapshot{}, err
	}
	snapshot := RevisionExactSnapshot{Revision: revision, ClusterID: clusterID, UsedHints: reply.Succeeded}
	if offset != 0 {
		page := reply.Responses[0].Range
		size := len(page.Values)
		if size > limit || (page.More && (size != limit || page.Count <= int64(size))) ||
			(!page.More && page.Count != int64(size)) {
			return RevisionExactSnapshot{}, fmt.Errorf("%w: invalid revision-hinted prefix count", ErrUnavailable)
		}
		if page.More {
			return RevisionExactSnapshot{}, ErrReadLimit
		}
		snapshot.Prefix = make([]Value, 0, size)
		previous := ""
		for _, row := range page.Values {
			key := string(row.Key)
			if key <= previous || !strings.HasPrefix(key, prefix) || row.Revision <= 0 || row.Revision > revision {
				return RevisionExactSnapshot{}, fmt.Errorf("%w: invalid revision-hinted prefix key", ErrUnavailable)
			}
			snapshot.Prefix = append(snapshot.Prefix, Value{Key: key, Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
			previous = key
		}
	}
	return decodeRevisionHintRows(snapshot, reply.Responses[offset:], hints)
}

func validateRevisionHintOperations(operations []revisionExactOperation, revision int64) error {
	for _, response := range operations {
		if response.Range == nil || len(response.Put)+len(response.DeleteRange)+len(response.Txn) != 0 ||
			(response.Range.Header.Revision != 0 && response.Range.Header.Revision != revision) {
			return fmt.Errorf("%w: invalid revision-hinted range operation", ErrUnavailable)
		}
	}
	return nil
}

func decodeRevisionHintRows(snapshot RevisionExactSnapshot, operations []revisionExactOperation,
	hints []ExactRevisionHint,
) (RevisionExactSnapshot, error) {
	revision := snapshot.Revision
	for i, hint := range hints {
		page := operations[i].Range
		rows := len(page.Values)
		filtered := snapshot.UsedHints && hint.Revision > 0
		if page.More || rows > 1 || (!filtered && page.Count != int64(rows)) ||
			(filtered && (page.Count != 1 || hint.Revision > revision)) {
			return RevisionExactSnapshot{}, fmt.Errorf("%w: invalid revision-hinted exact count", ErrUnavailable)
		}
		if rows == 0 {
			if filtered {
				snapshot.Unchanged = append(snapshot.Unchanged, Check{Key: hint.Key, Revision: hint.Revision})
			}
			continue
		}
		row := page.Values[0]
		if string(row.Key) != hint.Key || row.Revision <= 0 || row.Revision > revision ||
			(filtered && row.Revision <= hint.Revision) {
			return RevisionExactSnapshot{}, fmt.Errorf("%w: invalid revision-hinted exact key", ErrUnavailable)
		}
		snapshot.Rows = append(snapshot.Rows, Value{Key: hint.Key, Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
	}
	return snapshot, nil
}
