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

func TestEtcdPrefixChangesUsesAtomicUnfilteredCountAndControls(t *testing.T) {
	transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
		var request txnRequest
		if req.URL.Path != txnPath || json.NewDecoder(req.Body).Decode(&request) != nil ||
			len(request.Compare) != 0 || len(request.Success) != 4 {
			t.Fatal("expected one unconditional read transaction")
		}
		want := []*rangeRequest{
			{Key: []byte("p/"), End: []byte("p0"), CountOnly: true},
			{Key: []byte("p/"), End: []byte("p0"), Limit: 2, MinModRevision: 7},
			{Key: []byte("member")},
			{Key: []byte("topology")},
		}
		for i, operation := range request.Success {
			if !reflect.DeepEqual(operation.Range, want[i]) {
				t.Fatalf("range %d = %+v, want %+v", i, operation.Range, want[i])
			}
		}
		reply := readTxnResponse{Header: responseHeader{Revision: 8, ClusterID: "222"}, Succeeded: true, Responses: []wireReadResult{
			{Range: &rangeResponse{Count: 4097}},
			{Range: &rangeResponse{Count: 1, Values: []wireValue{{Key: []byte("p/b"), Revision: 7}}}},
			{Range: &rangeResponse{Values: []wireValue{{Key: []byte("member"), Revision: 8, Data: []byte("replacement")}}}},
			{Range: &rangeResponse{}},
		}}
		raw, err := json.Marshal(reply)
		if err != nil {
			t.Fatal(err)
		}
		return mixedHTTPReply(http.StatusOK, string(raw)), nil
	})
	backend, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	got, err := backend.ListPrefixChanges(context.Background(), "p/", 6, 2, []string{"member", "topology"})
	if err != nil || got.Revision != 8 || got.ClusterID != 222 || got.Total != 4097 || len(got.Changes) != 1 || len(got.Exact) != 1 ||
		got.Changes[0].Key != "p/b" || string(got.Exact[0].Data) != "replacement" {
		t.Fatalf("mixed prefix change snapshot = %+v, %v", got, err)
	}
}

func TestEtcdPrefixChangesNativeWideStableAndLimited(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a native etcd member")
	}
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	addrs := reserveLocalAddresses(t, 2)
	endpoint := "http://" + addrs[0]
	startNativeEtcd(t, binary, t.TempDir(), endpoint, "http://"+addrs[1])
	backend, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	write := func(writes ...Write) int64 {
		t.Helper()
		applied, revision, err := backend.TransactRevision(ctx, nil, writes)
		if !applied || err != nil || revision <= 0 {
			t.Fatalf("native setup write = %t, %d, %v", applied, revision, err)
		}
		return revision
	}

	const markerCount = 2049
	writes := make([]Write, markerCount)
	for i := range writes {
		writes[i] = Write{Key: fmt.Sprintf("work/%x", i+1), Data: []byte{1}}
	}
	for chunk := range slices.Chunk(writes, 64) {
		write(chunk...)
	}
	base := write(Write{Key: "member", Data: []byte("old boot")}, Write{Key: "topology", Data: []byte("old layout")})
	keys := []string{"member", "topology"}
	stable, err := backend.ListPrefixChanges(ctx, "work/", base, 2, keys)
	if err != nil || stable.Revision != base || stable.ClusterID == 0 || stable.Total != markerCount || len(stable.Changes) != 0 ||
		len(stable.Exact) != 2 || string(stable.Exact[0].Data) != "old boot" {
		t.Fatalf("native stable proof = %+v, %v", stable, err)
	}
	head := write(Write{Key: "work/9000", Data: []byte{1}},
		Write{Key: "work/2a", Delete: true}, Write{Key: "work/f", Data: []byte{1}},
		Write{Key: "work/10", Data: []byte{1}}, Write{Key: "member", Data: []byte("new boot")},
		Write{Key: "topology", Data: []byte("new layout")})
	limited, err := backend.ListPrefixChanges(ctx, "work/", base, 2, keys)
	if !errors.Is(err, ErrReadLimit) || limited.Revision != head || limited.ClusterID != stable.ClusterID ||
		limited.Total != 0 || len(limited.Changes) != 0 || len(limited.Exact) != 0 {
		t.Fatalf("native truncated proof exposed partial data: %+v, %v", limited, err)
	}
	current, err := backend.ListPrefixChanges(ctx, "work/", base, 3, keys)
	if err != nil || current.Total != markerCount || current.Revision != head || len(current.Changes) != 3 || len(current.Exact) != 2 {
		t.Fatalf("native changed proof = %+v, %v", current, err)
	}
	for i, key := range []string{"work/10", "work/9000", "work/f"} {
		if current.Changes[i].Key != key || current.Changes[i].Revision != head {
			t.Fatalf("native modified keys are misordered or stale: %+v", current.Changes)
		}
	}
	for i, value := range []string{"new boot", "new layout"} {
		if current.Exact[i].Key != keys[i] || string(current.Exact[i].Data) != value || current.Exact[i].Revision != head {
			t.Fatalf("exact controls did not share the marker snapshot: %+v", current.Exact)
		}
	}
}

func TestEtcdHintedPrefixChangesNativeAtomicFallback(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a native etcd member")
	}
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	addrs := reserveLocalAddresses(t, 2)
	endpoint := "http://" + addrs[0]
	startNativeEtcd(t, binary, t.TempDir(), endpoint, "http://"+addrs[1])
	backend, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	write := func(writes ...Write) int64 {
		t.Helper()
		applied, revision, err := backend.TransactRevision(ctx, nil, writes)
		if !applied || err != nil || revision <= 0 {
			t.Fatalf("native setup write = %t, %d, %v", applied, revision, err)
		}
		return revision
	}

	cursor := write(Write{Key: "work/1", Data: []byte{1}}, Write{Key: "physical/base/1", Data: []byte("base")},
		Write{Key: "topology", Data: []byte("previous control")})
	hints := []ExactRevisionHint{{Key: "physical/base/1", Revision: cursor}, {Key: "topology"}}
	delta, exact, err := backend.ListPrefixChangesWithRevisionHints(ctx, "work/", cursor, 1, hints)
	if err != nil || delta.Revision != cursor || delta.ClusterID == 0 || delta.Total != 1 ||
		exact.ClusterID != delta.ClusterID || exact.Revision != delta.Revision || !exact.UsedHints ||
		!slices.Equal(exact.Unchanged, []Check{{Key: hints[0].Key, Revision: cursor}}) ||
		len(exact.Rows) != 1 || exact.Rows[0].Key != "topology" {
		t.Fatalf("atomic stable proof: delta=%+v exact=%+v err=%v", delta, exact, err)
	}
	head := write(Write{Key: hints[0].Key, Delete: true}, Write{Key: "work/2", Data: []byte{1}},
		Write{Key: "work/3", Data: []byte{1}}, Write{Key: "topology", Data: []byte("next control")})
	limited, discarded, err := backend.ListPrefixChangesWithRevisionHints(ctx, "work/", cursor, 1, hints)
	if !errors.Is(err, ErrReadLimit) || limited.Revision != head || limited.ClusterID != delta.ClusterID ||
		limited.Total != 0 || len(limited.Changes)+len(limited.Exact)+len(discarded.Rows)+len(discarded.Unchanged) != 0 {
		t.Fatalf("truncated proof exposed partial data: delta=%+v exact=%+v err=%v", limited, discarded, err)
	}
	delta, exact, err = backend.ListPrefixChangesWithRevisionHints(ctx, "work/", cursor, 2, hints)
	if err != nil || delta.Revision != head || delta.Total != 3 || len(delta.Changes) != 2 ||
		exact.UsedHints || exact.Revision != head || delta.ClusterID == 0 || exact.ClusterID != delta.ClusterID ||
		len(exact.Unchanged) != 0 || len(exact.Rows) != 1 || exact.Rows[0].Key != "topology" ||
		exact.Rows[0].Revision != head || string(exact.Rows[0].Data) != "next control" {
		t.Fatalf("hint comparison fallback did not retain the common snapshot: delta=%+v exact=%+v err=%v", delta, exact, err)
	}
}
