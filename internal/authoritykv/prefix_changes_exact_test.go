package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
)

func TestEtcdListChangesWithExactUsesCurrentSnapshot(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		rows  []wireValue
		total int64
		more  bool
		err   error
	}{
		{name: "unchanged markers omitted", total: 5},
		{
			name: "only current change returned", total: 5,
			rows: []wireValue{{Key: []byte("p/a"), Revision: 7}},
		},
		{
			name: "limited", total: 5, more: true, err: ErrReadLimit,
			rows: []wireValue{{Key: []byte("p/a"), Revision: 7}},
		},
		{
			name: "malformed total", total: 0, err: ErrUnavailable,
			rows: []wireValue{{Key: []byte("p/a"), Revision: 7}},
		},
		{
			name: "old marker", total: 5, err: ErrUnavailable,
			rows: []wireValue{{Key: []byte("p/a"), Revision: 6}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
				calls++
				var request txnRequest
				if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
					t.Fatal(err)
				}
				if req.URL.Path != txnPath || len(request.Compare) != 0 || len(request.Success) != 3 {
					t.Fatalf("not one current read transaction: %+v", request)
				}
				markers, record, absent := request.Success[0].Range, request.Success[1].Range, request.Success[2].Range
				if markers == nil || markers.MinModRevision != 7 || markers.Revision != 0 || markers.Limit != 1 ||
					string(markers.Key) != "p/" || string(markers.End) != "p0" ||
					record == nil || string(record.Key) != "record" || record.MinModRevision != 0 || record.Revision != 0 ||
					absent == nil || string(absent.Key) != "absent" ||
					absent.MinModRevision != 0 || absent.Revision != 0 {
					t.Fatalf("filter was applied beyond the marker prefix or used a historical snapshot: %+v", request)
				}
				reply := readTxnResponse{
					Header: responseHeader{Revision: 7}, Succeeded: true,
					Responses: []wireReadResult{
						{Range: &rangeResponse{Values: tc.rows, Count: tc.total, More: tc.more}},
						{Range: &rangeResponse{Values: []wireValue{{Key: []byte("record"), Revision: 2, Data: []byte("state")}}}},
						{Range: &rangeResponse{}},
					},
				}
				raw, err := json.Marshal(reply)
				if err != nil {
					t.Fatal(err)
				}
				return mixedHTTPReply(http.StatusOK, string(raw)), nil
			})
			kv, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
			if err != nil {
				t.Fatal(err)
			}
			changes, exact, revision, total, err := kv.ListChangesWithExact(ctx, "p/", 6, 1, []string{"record", "absent"})
			if calls != 1 || !errors.Is(err, tc.err) {
				t.Fatalf("calls=%d err=%v want %v", calls, err, tc.err)
			}
			if tc.err != nil {
				if changes != nil || exact != nil || revision != 0 || total != 0 {
					t.Fatal("returned a partial mixed result")
				}
			} else if len(changes) != len(tc.rows) || len(exact) != 1 || exact[0].Revision != 2 ||
				exact[0].Key != "record" || revision != 7 || total != tc.total {
				t.Fatalf("changes=%+v exact=%+v revision=%d total=%d", changes, exact, revision, total)
			}
		})
	}
}

func TestMemoryListChangesWithExactCountsAllLiveMarkers(t *testing.T) {
	ctx := context.Background()
	kv := NewMemory()
	ok, revision, err := kv.TransactRevision(ctx, nil, []Write{
		{Key: "p/a", Data: []byte("a")}, {Key: "p/b", Data: []byte("b")}, {Key: "record", Data: []byte("record")},
	})
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	ok, latest, err := kv.TransactRevision(ctx, nil, []Write{
		{Key: "p/a", Delete: true}, {Key: "p/c", Data: []byte("c")},
	})
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	changes, exact, observed, total, err := kv.ListChangesWithExact(ctx, "p/", revision, 1, []string{"record"})
	if err != nil || observed != latest || total != 2 || len(changes) != 1 || changes[0].Key != "p/c" ||
		len(exact) != 1 || exact[0].Revision != revision {
		t.Fatalf("incorrect deleted/inserted result: %+v %+v %d %d %v", changes, exact, observed, total, err)
	}
	changes[0].Data[0] = 'x'
	stored, _, err := kv.Get(ctx, "p/c")
	if err != nil || string(stored.Data) != "c" {
		t.Fatal("filtered result shares storage's mutable bytes", err)
	}
}
