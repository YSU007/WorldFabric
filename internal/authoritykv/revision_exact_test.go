package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"testing"
)

func hintedRangeFixture(total int64, rows ...wireValue) revisionExactOperation {
	return revisionExactOperation{Range: &revisionExactRange{rangeResponse: rangeResponse{Values: rows}, Count: total}}
}

func TestRevisionHintedExactReadUsesOneCurrentTransaction(t *testing.T) {
	for _, tc := range []struct {
		name, stage string
		succeeded   bool
		ops         []revisionExactOperation
		wantErr     error
	}{
		{
			name: "one unchanged and one changed", stage: "hinted", succeeded: true,
			ops: []revisionExactOperation{
				hintedRangeFixture(1, wireValue{Key: []byte("work/0"), Revision: 3}),
				hintedRangeFixture(1),
				hintedRangeFixture(1, wireValue{Key: []byte("records/2"), Revision: 9, Data: []byte("new")}),
				hintedRangeFixture(1, wireValue{Key: []byte("topology"), Revision: 1, Data: []byte("layout")}),
			},
		},
		{
			name: "missing or regressed key uses unfiltered branch", stage: "fallback",
			ops: []revisionExactOperation{
				hintedRangeFixture(1, wireValue{Key: []byte("work/0"), Revision: 3}),
				hintedRangeFixture(0),
				hintedRangeFixture(1, wireValue{Key: []byte("records/2"), Revision: 4, Data: []byte("older")}),
				hintedRangeFixture(1, wireValue{Key: []byte("topology"), Revision: 1, Data: []byte("layout")}),
			},
		},
		{
			name: "ordinary cold start", stage: "cold", succeeded: true,
			ops: []revisionExactOperation{
				hintedRangeFixture(1, wireValue{Key: []byte("work/0"), Revision: 3}),
				hintedRangeFixture(0),
				hintedRangeFixture(1, wireValue{Key: []byte("records/2"), Revision: 5, Data: []byte("cold read")}),
				hintedRangeFixture(1, wireValue{Key: []byte("topology"), Revision: 1, Data: []byte("layout")}),
			},
		},
		{
			name: "malformed omission without live count", stage: "hinted", succeeded: true, wantErr: ErrUnavailable,
			ops: []revisionExactOperation{
				hintedRangeFixture(1, wireValue{Key: []byte("work/0"), Revision: 3}),
				hintedRangeFixture(0),
				hintedRangeFixture(1, wireValue{Key: []byte("records/2"), Revision: 9}),
				hintedRangeFixture(0),
			},
		},
		{
			name: "successful branch with omitted exact operation", stage: "hinted", succeeded: true, wantErr: ErrUnavailable,
			ops: []revisionExactOperation{hintedRangeFixture(0), hintedRangeFixture(1)},
		},
		{
			name: "malformed old filtered row", stage: "hinted", succeeded: true, wantErr: ErrUnavailable,
			ops: []revisionExactOperation{
				hintedRangeFixture(0), hintedRangeFixture(1, wireValue{Key: []byte("records/1"), Revision: 5}),
				hintedRangeFixture(1, wireValue{Key: []byte("records/2"), Revision: 9}), hintedRangeFixture(0),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hints := []ExactRevisionHint{{Key: "records/1", Revision: 5}, {Key: "records/2", Revision: 8}, {Key: "topology"}}
			calls := 0
			if tc.stage == "cold" {
				hints[0].Revision, hints[1].Revision = 0, 0
			}
			transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
				calls++
				var request txnRequest
				if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
					t.Fatal(err)
				}
				if req.URL.Path != txnPath || len(request.Success) != 4 || req.GetBody != nil {
					t.Fatalf("not one non-replaying read transaction: %+v", request)
				}
				wantCompare := []wireCompare{
					{Key: []byte("records/1"), Target: "MOD", Result: "GREATER", ModRevision: "4"},
					{Key: []byte("records/2"), Target: "MOD", Result: "GREATER", ModRevision: "7"},
				}
				if tc.stage == "cold" {
					wantCompare = nil
				}
				if !reflect.DeepEqual(request.Compare, wantCompare) {
					t.Fatalf("bad revision comparisons: %+v", request.Compare)
				}
				for i, op := range request.Success {
					minRev := int64(0)
					if i > 0 && hints[i-1].Revision > 0 {
						minRev = hints[i-1].Revision + 1
					}
					wantKey := "work/"
					if i > 0 {
						wantKey = hints[i-1].Key
					}
					if op.Range == nil || op.Put != nil || op.Delete != nil || op.Range.Revision != 0 ||
						op.Range.MinModRevision != minRev || string(op.Range.Key) != wantKey {
						t.Fatalf("bad successful operation %d: %+v", i, op)
					}
				}
				if tc.stage == "cold" {
					if len(request.Failure) != 0 {
						t.Fatal("unhinted read requested a fallback")
					}
				} else {
					if len(request.Failure) != len(request.Success) {
						t.Fatal("missing unfiltered branch")
					}
					for i, op := range request.Failure {
						want := *request.Success[i].Range
						want.MinModRevision = 0
						if op.Range == nil || op.Put != nil || op.Delete != nil || !reflect.DeepEqual(*op.Range, want) {
							t.Fatalf("bad unconditional operation %d: %+v", i, op)
						}
					}
				}
				raw, err := json.Marshal(map[string]any{
					"header": responseHeader{Revision: 12}, "succeeded": tc.succeeded, "responses": tc.ops,
				})
				if err != nil {
					t.Fatal(err)
				}
				return mixedHTTPReply(http.StatusOK, string(raw)), nil
			})
			kv, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
			if err != nil {
				t.Fatal(err)
			}
			got, err := kv.ListWithRevisionHints(context.Background(), "work/", 8, hints)
			if !errors.Is(err, tc.wantErr) || calls != 1 {
				t.Fatalf("read calls=%d, err=%v want %v", calls, err, tc.wantErr)
			}
			if tc.wantErr != nil {
				if !reflect.DeepEqual(got, RevisionExactSnapshot{}) {
					t.Fatalf("malformed response left partial evidence: %+v", got)
				}
				return
			}
			if got.Revision != 12 || len(got.Prefix) != 1 || len(got.Rows) != 2 {
				t.Fatalf("unexpected read result: %+v", got)
			}
			if tc.stage == "hinted" {
				if !got.UsedHints || !reflect.DeepEqual(got.Unchanged, []Check{{Key: "records/1", Revision: 5}}) ||
					got.Rows[0].Revision != 9 || string(got.Rows[0].Data) != "new" {
					t.Fatalf("unchanged row proof or changed row lost: %+v", got)
				}
			} else if got.UsedHints || len(got.Unchanged) != 0 {
				t.Fatalf("unfiltered ordinary reads invented proof: %+v", got)
			}
		})
	}
}
