package authoritykv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestEtcdReadProvenNative(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a native etcd member")
	}
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	addrs := reserveLocalAddresses(t, 2)
	clientURL := "http://" + addrs[0]
	startNativeEtcd(t, binary, t.TempDir(), clientURL, "http://"+addrs[1])
	backend, err := NewEtcd([]string{clientURL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	keys := []string{"chunk/blob", "chunk/topology"}
	read := func(proof ReadProof, unchanged bool, revs []int64, data ...string) ProvenRead {
		t.Helper()
		got, err := backend.ReadProven(ctx, keys, proof)
		if err != nil || got.Unchanged != unchanged || got.Revision <= 0 || got.Proof.ClusterID == 0 ||
			(proof.ClusterID != 0 && proof.ClusterID != got.Proof.ClusterID) || !slices.Equal(got.Proof.Revisions, revs) ||
			len(got.Values) != len(data) {
			t.Fatalf("proof %+v mismatch: %+v %v", proof, got, err)
		}
		if !unchanged {
			index := 0
			for i, revision := range revs {
				if revision == 0 {
					continue
				}
				row := got.Values[index]
				if row.Key != keys[i] || row.Revision != revision || string(row.Data) != data[index] {
					t.Fatalf("full proof values are unordered or wrong: %+v", got.Values)
				}
				index++
			}
		}
		return got
	}
	write := func(writes ...Write) int64 {
		t.Helper()
		committed, revision, err := backend.TransactRevision(ctx, nil, writes)
		if err != nil || !committed || revision <= 0 {
			t.Fatalf("write fixture: %t at %d, %v", committed, revision, err)
		}
		return revision
	}
	empty := read(ReadProof{}, false, []int64{0, 0})
	read(empty.Proof, true, []int64{0, 0})
	topology := write(Write{Key: keys[1], Data: []byte("layout")})
	onlyTopology := read(empty.Proof, false, []int64{0, topology}, "layout")
	unrelated := write(Write{Key: "separate-chunk", Data: []byte("unrelated")})
	if fresh := read(onlyTopology.Proof, true, []int64{0, topology}); fresh.Revision < unrelated {
		t.Fatalf("unchanged proof horizon %d precedes known revision %d", fresh.Revision, unrelated)
	}
	chunk := write(Write{Key: keys[0], Data: []byte("blob")})
	present := read(onlyTopology.Proof, false, []int64{chunk, topology}, "blob", "layout")
	read(present.Proof, true, []int64{chunk, topology})
	updated := write(Write{Key: keys[0], Data: []byte("blob")}, Write{Key: keys[1], Delete: true})
	removed := read(present.Proof, false, []int64{updated, 0}, "blob")
	read(removed.Proof, true, []int64{updated, 0})
	rebuilt := write(Write{Key: keys[1], Data: []byte("layout")})
	read(removed.Proof, false, []int64{updated, rebuilt}, "blob", "layout")
}

func TestEtcdReadProvenRevalidatesAfterClusterReplacement(t *testing.T) {
	const (
		oldID = uint64(9007199254740993)
		newID = uint64(18446744073709551614)
	)
	keys := []string{"chunk/blob", "chunk/topology"}
	calls := []string{}
	transport := scriptedEtcdRange(func(r *http.Request) (*http.Response, error) {
		var txn txnRequest
		if r.Method != http.MethodPost || r.URL.Path != txnPath || json.NewDecoder(r.Body).Decode(&txn) != nil {
			return nil, errors.New("wanted a read-only transaction")
		}
		claimed := r.URL.Host
		hinted := len(calls) == 1
		calls = append(calls, claimed)
		if len(txn.Success) != 2 || (!hinted && (len(txn.Compare) != 0 || len(txn.Failure) != 0)) {
			return nil, fmt.Errorf("unexpected full request: %+v", txn)
		}
		for i, key := range keys {
			want := &rangeRequest{Key: []byte(key), KeysOnly: hinted}
			if !reflect.DeepEqual(txn.Success[i], wireOperation{Range: want}) {
				return nil, fmt.Errorf("unexpected success operation for %q: %+v", key, txn.Success[i])
			}
		}
		if hinted {
			want := []wireCompare{{Key: []byte(keys[0]), Target: "MOD", Result: "EQUAL", ModRevision: "5"},
				{Key: []byte(keys[1]), Target: "VERSION", Result: "EQUAL", Version: "0"}}
			if !reflect.DeepEqual(txn.Compare, want) || len(txn.Failure) != 2 {
				return nil, fmt.Errorf("unexpected requested revisions: %+v", txn)
			}
			for i, key := range keys {
				if !reflect.DeepEqual(txn.Failure[i], wireOperation{Range: &rangeRequest{Key: []byte(key)}}) {
					return nil, fmt.Errorf("missing full fallback range: %+v", txn.Failure[i])
				}
			}
		}
		cluster, blob := fmt.Sprintf("%q", fmt.Sprint(oldID)), []byte("old cluster payload")
		if claimed == "replacement.example" {
			cluster, blob = fmt.Sprint(newID), []byte("replacement payload")
		}
		if hinted {
			blob = nil
		}
		// The same member identifier and MVCC mod revision occur in both
		// responses. Only the cluster ID distinguishes the cached bytes.
		ranges := []revisionExactOperation{
			{Range: &revisionExactRange{rangeResponse: rangeResponse{Header: responseHeader{Revision: 7},
				Values: []wireValue{{Key: []byte(keys[0]), Data: blob, Revision: 5}}}, Count: 1}},
			{Range: &revisionExactRange{}},
		}
		return proveTestHTTPResponse(cluster, "true", ranges), nil
	})
	backend, err := NewEtcd([]string{"http://old.example", "http://replacement.example"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cached, err := backend.ReadProven(ctx, keys, ReadProof{})
	if err != nil || cached.Proof.ClusterID != oldID || cached.Unchanged || len(cached.Values) != 1 || string(cached.Values[0].Data) != "old cluster payload" {
		t.Fatalf("initial cache evidence: %+v %v", cached, err)
	}
	result, err := backend.ReadProven(ctx, keys, cached.Proof)
	wantCalls := []string{"old.example", "replacement.example", "old.example", "replacement.example"}
	if err != nil || result.Proof.ClusterID != newID || result.Unchanged || !slices.Equal(result.Proof.Revisions, cached.Proof.Revisions) ||
		len(result.Values) != 1 || string(result.Values[0].Data) != "replacement payload" || !slices.Equal(calls, wantCalls) {
		t.Fatalf("restored cluster reused stale bytes: %+v %v; calls %v", result, err, calls)
	}
}

func proveTestHTTPResponse(cluster, branch string, ranges []revisionExactOperation) *http.Response {
	raw, err := json.Marshal(ranges)
	if err != nil {
		panic(err)
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(fmt.Sprintf(
		`{"header":{"cluster_id":%s,"member_id":"10","revision":"7"},"succeeded":%s,"responses":%s}`, cluster, branch, raw,
	)))}
}

func TestDecodeProvenReadRejectsMalformedProofWitness(t *testing.T) {
	keys := []string{"chunk/blob", "chunk/topology"}
	previous := ReadProof{ClusterID: 7, Revisions: []int64{5, 0}}
	for _, test := range []struct {
		name, cluster, branch string
		change                func(*[]revisionExactOperation)
	}{
		{name: "unknown cluster", cluster: "0", branch: "true"},
		{name: "overflow cluster", cluster: `"18446744073709551616"`, branch: "true"},
		{name: "invalid cluster type", cluster: "true", branch: "true"},
		{name: "missing success witness", cluster: "7", branch: "null"},
		{name: "claimed miss at the same revisions", cluster: "7", branch: "false"},
		{name: "short response", cluster: "7", branch: "true", change: func(r *[]revisionExactOperation) { *r = (*r)[:1] }},
		{name: "wrong key", cluster: "7", branch: "true", change: func(r *[]revisionExactOperation) { (*r)[0].Range.Values[0].Key = []byte("chunk/other") }},
		{name: "wrong count", cluster: "7", branch: "true", change: func(r *[]revisionExactOperation) { (*r)[0].Range.Count = 2 }},
		{name: "unbounded range", cluster: "7", branch: "true", change: func(r *[]revisionExactOperation) { (*r)[0].Range.More = true }},
		{name: "wrong revision horizon", cluster: "7", branch: "true", change: func(r *[]revisionExactOperation) { (*r)[0].Range.Header.Revision = 6 }},
		{name: "row past horizon", cluster: "7", branch: "false", change: func(r *[]revisionExactOperation) { (*r)[0].Range.Values[0].Revision = 8 }},
		{name: "claimed hit at other revision", cluster: "7", branch: "true", change: func(r *[]revisionExactOperation) { (*r)[0].Range.Values[0].Revision = 6 }},
		{name: "keys-only range carried a value", cluster: "7", branch: "true", change: func(r *[]revisionExactOperation) { (*r)[0].Range.Values[0].Data = []byte("payload") }},
		{name: "unrelated put response", cluster: "7", branch: "true", change: func(r *[]revisionExactOperation) { (*r)[1].Put = []byte("{}") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			ranges := []revisionExactOperation{
				{Range: &revisionExactRange{rangeResponse: rangeResponse{Header: responseHeader{Revision: 7},
					Values: []wireValue{{Key: []byte(keys[0]), Revision: 5}}}, Count: 1}},
				{Range: &revisionExactRange{}},
			}
			if test.change != nil {
				test.change(&ranges)
			}
			reply := proveTestHTTPResponse(test.cluster, test.branch, ranges)
			defer reply.Body.Close()
			var data bytes.Buffer
			if _, err := data.ReadFrom(reply.Body); err != nil {
				t.Fatal(err)
			}
			if got, err := decodeProvenRead(data.Bytes(), keys, previous, 0); err == nil ||
				got.Unchanged || got.Proof.ClusterID != 0 || got.Values != nil {
				t.Fatalf("invalid proof or partial result: %+v %v", got, err)
			}
		})
	}
}

func TestEtcdReadProvenBoundsAndCancellation(t *testing.T) {
	requests := 0
	transport := scriptedEtcdRange(func(*http.Request) (*http.Response, error) {
		requests++
		return &http.Response{StatusCode: http.StatusOK, Body: rangeOverLimitBody{}}, nil
	})
	backend, err := NewEtcd([]string{"http://store.example"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, test := range []struct {
		keys  []string
		proof ReadProof
		want  error
	}{
		{nil, ReadProof{}, ErrInvalid},
		{[]string{"a", "a"}, ReadProof{}, ErrInvalid},
		{make([]string, MaxReadBatch+1), ReadProof{}, ErrInvalid},
		{[]string{"a", strings.Repeat("b", maxBoundedReadKeyBytes)}, ReadProof{}, ErrReadLimit},
		{[]string{"a"}, ReadProof{Revisions: []int64{0}}, ErrInvalid},
		{[]string{"a"}, ReadProof{ClusterID: 1}, ErrInvalid},
		{[]string{"a"}, ReadProof{ClusterID: 1, Revisions: []int64{-1}}, ErrInvalid},
	} {
		if _, err := backend.ReadProven(ctx, test.keys, test.proof); !errors.Is(err, test.want) {
			t.Fatalf("input should fail with %v: %v", test.want, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := backend.ReadProven(canceled, []string{"a"}, ReadProof{}); !errors.Is(err, context.Canceled) || requests != 0 {
		t.Fatalf("invalid/canceled inputs reached backend: %v, requests=%d", err, requests)
	}
	if got, err := backend.ReadProven(ctx, []string{"a"}, ReadProof{}); !errors.Is(err, ErrReadLimit) ||
		requests != 1 || got.Revision != 0 || got.Unchanged || got.Values != nil {
		t.Fatalf("overlong response = %+v, %v, requests=%d", got, err, requests)
	}
}
