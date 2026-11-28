package authoritykv

import (
	"context"
	"encoding/json"
	"fmt"
)

var _ RevisionExactReader = (*Etcd)(nil)

// GetManyAtRevision pins every exact range in one read-only transaction.
// The acknowledgement can report a later store head, but only rows at or
// before the requested snapshot may be used.
func (e *Etcd) GetManyAtRevision(ctx context.Context, keys []string, revision int64) ([]Value, error) {
	if revision < 1 {
		return nil, fmt.Errorf("%w: invalid pinned read revision", ErrInvalid)
	}
	if err := validateBoundedReadBatch(keys); err != nil {
		return nil, err
	}
	request := txnRequest{Success: make([]wireOperation, len(keys))}
	for i, key := range keys {
		request.Success[i].Range = &rangeRequest{Key: []byte(key), Revision: revision}
	}
	var rows []Value
	err := e.readTxn(ctx, request, func(raw []byte) error {
		var err error
		rows, err = decodePinnedExactRead(raw, keys, revision)
		return err
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func decodePinnedExactRead(raw []byte, keys []string, revision int64) ([]Value, error) {
	var reply struct {
		Header    responseHeader           `json:"header"`
		Succeeded bool                     `json:"succeeded"`
		Responses []revisionExactOperation `json:"responses"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		return nil, err
	}
	head := reply.Header.Revision
	if !reply.Succeeded || head < revision || len(reply.Responses) != len(keys) {
		return nil, fmt.Errorf("%w: invalid pinned read acknowledgement", ErrUnavailable)
	}
	rows := make([]Value, 0, len(keys))
	for i, response := range reply.Responses {
		page := response.Range
		if page == nil || len(response.Put)+len(response.DeleteRange)+len(response.Txn) != 0 ||
			page.More || len(page.Values) > 1 || page.Count != int64(len(page.Values)) ||
			(page.Header.Revision != 0 && (page.Header.Revision < revision || page.Header.Revision > head)) {
			return nil, fmt.Errorf("%w: invalid pinned read range operation", ErrUnavailable)
		}
		if len(page.Values) == 0 {
			continue
		}
		row := page.Values[0]
		if string(row.Key) != keys[i] || row.Revision <= 0 || row.Revision > revision {
			return nil, fmt.Errorf("%w: invalid pinned read row", ErrUnavailable)
		}
		rows = append(rows, Value{Key: keys[i], Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID})
	}
	return rows, nil
}
