package authoritykv

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
)

// ReadProof identifies the cluster and key revisions of a previously read
// value set. Keep it with the values for the same exact ordered keys. Each
// zero revision represents an absent key. The zero proof requests full values.
type ReadProof struct {
	ClusterID uint64
	Revisions []int64
}

// ProvenRead is one linearizable snapshot. Values contain present keys in
// request order and are omitted when Unchanged proves the supplied set.
type ProvenRead struct {
	Proof     ReadProof
	Values    []Value
	Unchanged bool
	Revision  int64
}

// ProvenReadStore is an optional exact read that proves cached values remain
// current. It bounds keys by MaxReadBatch and 64 KiB of total raw key bytes.
type ProvenReadStore interface {
	ReadProven(context.Context, []string, ReadProof) (ProvenRead, error)
}

var _ ProvenReadStore = (*Etcd)(nil)

const maxProvenReadKeyBytes = 64 << 10

// ReadProven reads exact keys from the current quorum snapshot. Comparisons
// and their range witnesses are part of a single read-only transaction.
func (e *Etcd) ReadProven(ctx context.Context, keys []string, previous ReadProof) (ProvenRead, error) {
	if err := validateReadBatch(keys); err != nil {
		return ProvenRead{}, err
	}
	keyBudget := maxProvenReadKeyBytes
	for _, key := range keys {
		if len(key) > keyBudget {
			return ProvenRead{}, ErrReadLimit
		}
		keyBudget -= len(key)
	}
	if (previous.ClusterID == 0 && len(previous.Revisions) != 0) ||
		(previous.ClusterID != 0 && len(previous.Revisions) != len(keys)) {
		return ProvenRead{}, fmt.Errorf("%w: invalid cached read proof", ErrInvalid)
	}
	for _, revision := range previous.Revisions {
		if revision < 0 {
			return ProvenRead{}, fmt.Errorf("%w: invalid cached read revision", ErrInvalid)
		}
	}
	result, err := e.readProvenOnce(ctx, keys, previous, 0)
	if err != nil {
		return ProvenRead{}, err
	}
	if result.Unchanged && result.Proof.ClusterID != previous.ClusterID {
		// A restored cluster can have the same key revisions but different
		// contents. Re-read all keys from the newly observed cluster.
		return e.readProvenOnce(ctx, keys, ReadProof{}, result.Proof.ClusterID)
	}
	return result, nil
}

func (e *Etcd) readProvenOnce(ctx context.Context, keys []string, previous ReadProof, requiredCluster uint64) (ProvenRead, error) {
	request := txnRequest{Success: make([]wireOperation, len(keys))}
	hinted := previous.ClusterID != 0
	if hinted {
		request.Compare = make([]wireCompare, len(keys))
		request.Failure = make([]wireOperation, len(keys))
	}
	for i, key := range keys {
		wireKey := []byte(key)
		whole := wireOperation{Range: &rangeRequest{Key: wireKey}}
		if !hinted {
			request.Success[i] = whole
			continue
		}
		revision := previous.Revisions[i]
		comparison := wireCompare{Key: wireKey, Result: "EQUAL"}
		if revision == 0 {
			comparison.Target, comparison.Version = "VERSION", "0"
		} else {
			comparison.Target, comparison.ModRevision = "MOD", strconv.FormatInt(revision, 10)
		}
		request.Compare[i] = comparison
		request.Success[i] = wireOperation{Range: &rangeRequest{Key: wireKey, KeysOnly: true}}
		request.Failure[i] = whole
	}
	var result ProvenRead
	err := e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		result, err = decodeProvenRead(raw, keys, previous, requiredCluster)
		return err
	})
	if err != nil {
		return ProvenRead{}, err
	}
	return result, nil
}

func decodeProvenRead(raw []byte, keys []string, previous ReadProof, requiredCluster uint64) (ProvenRead, error) {
	var reply struct {
		Header struct {
			responseHeader
			ClusterID json.Number `json:"cluster_id"`
		} `json:"header"`
		Succeeded json.RawMessage          `json:"succeeded"`
		Responses []revisionExactOperation `json:"responses"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		return ProvenRead{}, err
	}
	clusterID, clusterErr := strconv.ParseUint(string(reply.Header.ClusterID), 10, 64)
	revision := reply.Header.Revision
	if clusterErr != nil || clusterID == 0 || (requiredCluster != 0 && requiredCluster != clusterID) || revision <= 0 ||
		len(reply.Responses) != len(keys) {
		return ProvenRead{}, fmt.Errorf("%w: invalid proven read cluster, revision or response count", ErrUnavailable)
	}
	hinted := previous.ClusterID != 0
	unchanged := false
	switch string(reply.Succeeded) {
	case "true":
		unchanged = hinted
	case "false", "":
		// The gateway may omit a false comparison flag. An unconditional
		// read must still have matched its empty compare list.
		if !hinted {
			return ProvenRead{}, fmt.Errorf("%w: unconditional proven read did not succeed", ErrUnavailable)
		}
	default:
		return ProvenRead{}, fmt.Errorf("%w: invalid proven read comparison", ErrUnavailable)
	}
	read := ProvenRead{Proof: ReadProof{ClusterID: clusterID, Revisions: make([]int64, len(keys))}, Unchanged: unchanged, Revision: revision}
	for i, response := range reply.Responses {
		page := response.Range
		if page == nil || len(response.Put)+len(response.DeleteRange)+len(response.Txn) != 0 ||
			(page.Header.Revision != 0 && page.Header.Revision != revision) || page.More || len(page.Values) > 1 ||
			page.Count != int64(len(page.Values)) {
			return ProvenRead{}, fmt.Errorf("%w: invalid proven read range operation", ErrUnavailable)
		}
		if len(page.Values) == 0 {
			continue
		}
		row := page.Values[0]
		if string(row.Key) != keys[i] || row.Revision <= 0 || row.Revision > revision || (unchanged && len(row.Data) != 0) {
			return ProvenRead{}, fmt.Errorf("%w: invalid proven read row", ErrUnavailable)
		}
		read.Proof.Revisions[i] = row.Revision
		if !unchanged {
			read.Values = append(read.Values, Value{Key: keys[i], Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
		}
	}
	if hinted && unchanged != slices.Equal(read.Proof.Revisions, previous.Revisions) {
		return ProvenRead{}, fmt.Errorf("%w: proven read comparison does not match range revisions", ErrUnavailable)
	}
	return read, nil
}
