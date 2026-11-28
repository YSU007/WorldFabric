package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"reflect"
	"slices"
	"testing"
	"time"
)

func TestEtcdFusedReadBudgetConfiguration(t *testing.T) {
	endpoints := []string{"http://127.0.0.1:1"}
	defaultClient, err := NewEtcd(endpoints, nil)
	if err != nil || defaultClient.FusedReadBudget() != MaxReadBatch {
		t.Fatalf("default client = %+v, %v", defaultClient, err)
	}
	for _, tc := range []struct{ requested, effective int }{
		{-1, 0}, {0, MaxReadBatch}, {MaxReadBatch - 1, 0}, {MaxReadBatch, MaxReadBatch},
		{128, 128}, {MaxFusedReadBudget, MaxFusedReadBudget}, {MaxFusedReadBudget + 1, 0},
	} {
		client, err := NewEtcdWithFusedReadBudget(endpoints, nil, tc.requested)
		if tc.effective == 0 {
			if client != nil || !errors.Is(err, ErrInvalid) {
				t.Fatalf("invalid limit %d returned %+v, %v", tc.requested, client, err)
			}
		} else if err != nil || client.FusedReadBudget() != tc.effective {
			t.Fatalf("limit %d returned %+v, %v, want %d", tc.requested, client, err, tc.effective)
		}
	}
}

func TestEtcdFusedReadBudgetDoesNotWidenOrdinaryReads(t *testing.T) {
	ctx := context.Background()
	keys := make([]string, MaxFusedReadBudget)
	for i := range keys {
		keys[i] = fmt.Sprintf("record/%03d", i)
	}
	calls := 0
	transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
		calls++
		var request txnRequest
		if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
			t.Fatal(err)
		}
		if req.URL.Path != txnPath || len(request.Success) != MaxFusedReadBudget ||
			len(request.Compare) != 0 || len(request.Failure) != 0 {
			t.Fatalf("expected one wide read-only mixed transaction, got %d operations", len(request.Success))
		}
		if first := request.Success[0].Range; first == nil || string(first.Key) != "work/" ||
			!slices.Equal(first.End, prefixEnd("work/")) || first.Limit != 1 {
			t.Fatalf("first operation is not the prefix range: %+v", first)
		}
		reply := readTxnResponse{
			Header: responseHeader{Revision: 3}, Succeeded: true,
			Responses: make([]wireReadResult, len(request.Success)),
		}
		for i, operation := range request.Success[1:] {
			if operation.Range == nil || string(operation.Range.Key) != keys[i] || len(operation.Range.End) != 0 {
				t.Fatalf("operation %d does not match exact key %q: %+v", i+1, keys[i], operation)
			}
			reply.Responses[i+1].Range = &rangeResponse{}
		}
		reply.Responses[0].Range = &rangeResponse{}
		raw, err := json.Marshal(reply)
		if err != nil {
			t.Fatal(err)
		}
		return mixedHTTPReply(http.StatusOK, string(raw)), nil
	})
	kv, err := NewEtcdWithFusedReadBudget([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport}, MaxFusedReadBudget)
	if err != nil {
		t.Fatal(err)
	}
	fusedKeys := keys[:MaxFusedReadBudget-1]
	if _, _, rev, err := kv.ListWithExact(ctx, "work/", 1, fusedKeys); err != nil || rev != 3 {
		t.Fatalf("wide fused read = revision %d, %v", rev, err)
	}
	hints := make([]ExactRevisionHint, len(keys))
	for i, key := range keys {
		hints[i].Key = key
	}
	if cold, err := kv.ListWithRevisionHints(ctx, "work/", 1, hints[:len(fusedKeys)]); err != nil || cold.UsedHints || cold.Revision != 3 {
		t.Fatalf("wide cold hinted read = %+v, %v", cold, err)
	}
	if _, _, rev, err := kv.ListWithExact(ctx, "work/", 1, keys); !errors.Is(err, ErrInvalid) || rev != 0 {
		t.Fatalf("wide read failed to count the prefix operation: %d, %v", rev, err)
	}
	hints[0].Revision = 2
	if got, err := kv.ListWithRevisionHints(ctx, "work/", 1, hints); !errors.Is(err, ErrInvalid) ||
		!reflect.DeepEqual(got, RevisionExactSnapshot{}) {
		t.Fatalf("hinted fusion exceeded the local limit: %+v, %v", got, err)
	}
	if _, _, _, err := NewMemory().ListWithExact(ctx, "work/", 1, fusedKeys); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Memory mixed read exceeded its legacy limit: %v", err)
	}
	ordinaryKeys := keys[:MaxReadBatch+1]
	if _, err := kv.GetMany(ctx, ordinaryKeys); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ordinary exact read exceeded its limit: %v", err)
	}
	if _, _, err := kv.GetManyAfter(ctx, ordinaryKeys, 1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ordinary changed read exceeded its limit: %v", err)
	}
	if _, err := kv.ReadProven(ctx, ordinaryKeys, ReadProof{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("ordinary proven read exceeded its limit: %v", err)
	}
	if calls != 2 {
		t.Fatalf("invalid inputs issued network calls, total=%d", calls)
	}
}

func TestNativeEtcdFusedReadBudgetRequiresServerWidth(t *testing.T) {
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "default"},
		{name: "wide", args: []string{"--max-txn-ops=256"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addrs := reserveLocalAddresses(t, 2)
			endpoint, peer := "http://"+addrs[0], "http://"+addrs[1]
			startNativeEtcd(t, binary, t.TempDir(), endpoint, peer, tc.args...)
			kv, err := NewEtcdWithFusedReadBudget([]string{endpoint}, nil, MaxFusedReadBudget)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			keys := make([]string, MaxFusedReadBudget-1)
			writes := make([]Write, len(keys))
			for i := range keys {
				keys[i] = fmt.Sprintf("record/%03d", i)
				writes[i] = Write{Key: keys[i], Data: []byte("before")}
			}
			if ok, _, err := kv.TransactRevision(ctx, nil, []Write{{Key: "work/mark", Data: []byte("mark")}}); err != nil || !ok {
				t.Fatalf("seed prefix: %t, %v", ok, err)
			}
			hints := make([]ExactRevisionHint, 0, len(keys))
			for batch := range slices.Chunk(writes, MaxReadBatch) {
				ok, rev, err := kv.TransactRevision(ctx, nil, batch)
				if err != nil || !ok || rev <= 0 {
					t.Fatalf("seed exact keys: %t, %d, %v", ok, rev, err)
				}
				for _, write := range batch {
					hints = append(hints, ExactRevisionHint{Key: write.Key, Revision: rev})
				}
			}
			ok, latest, err := kv.TransactRevision(ctx, nil, []Write{{Key: keys[0], Data: []byte("after")}})
			if err != nil || !ok || latest <= hints[0].Revision {
				t.Fatalf("advance one row: %t, %d, %v", ok, latest, err)
			}
			markers, exact, revision, exactErr := kv.ListWithExact(ctx, "work/", 1, keys)
			hinted, hintErr := kv.ListWithRevisionHints(ctx, "work/", 1, hints)
			if len(tc.args) == 0 {
				if !errors.Is(exactErr, ErrTransactionLimit) || markers != nil || exact != nil || revision != 0 {
					t.Fatalf("default server returned partial proof after exact limit: revision %d, %v", revision, exactErr)
				}
				if !errors.Is(hintErr, ErrTransactionLimit) || !reflect.DeepEqual(hinted, RevisionExactSnapshot{}) {
					t.Fatalf("default server returned partial proof after hinted limit: %+v, %v", hinted, hintErr)
				}
				const defaultServerOperations = 128
				_, rows, rev, err := kv.ListWithExact(ctx, "work/", 1, keys[:defaultServerOperations-1])
				if err != nil || len(rows) != defaultServerOperations-1 || rev != latest {
					t.Fatalf("default server did not accept its boundary: revision %d, rows %d, %v", rev, len(rows), err)
				}
				if markers, rows, rev, err := kv.ListWithExact(ctx, "work/", 1, keys[:defaultServerOperations]); !errors.Is(err, ErrTransactionLimit) ||
					markers != nil || rows != nil || rev != 0 {
					t.Fatalf("default server accepted more than its boundary: revision %d, %v", rev, err)
				}
				return
			}
			if exactErr != nil || revision != latest || len(markers) != 1 || markers[0].Key != "work/mark" ||
				len(exact) != len(keys) || exact[0].Revision != latest || string(exact[0].Data) != "after" {
				t.Fatalf("wide exact proof: revision=%d marks=%d rows=%d err=%v", revision, len(markers), len(exact), exactErr)
			}
			for i, row := range exact {
				if row.Key != keys[i] || (i != 0 && (row.Revision != hints[i].Revision || string(row.Data) != "before")) {
					t.Fatalf("invalid exact row %d: %+v", i, row)
				}
			}
			if hintErr != nil || !hinted.UsedHints || hinted.Revision != revision ||
				!reflect.DeepEqual(hinted.Prefix, markers) || !reflect.DeepEqual(hinted.Rows, exact[:1]) ||
				len(hinted.Unchanged) != len(keys)-1 {
				t.Fatalf("wide hinted proof: rev=%d unchanged=%d rows=%d err=%v",
					hinted.Revision, len(hinted.Unchanged), len(hinted.Rows), hintErr)
			}
			for i, proof := range hinted.Unchanged {
				if proof != (Check{Key: keys[i+1], Revision: hints[i+1].Revision}) {
					t.Fatalf("invalid unchanged row %d: %+v", i, proof)
				}
			}
		})
	}
}
