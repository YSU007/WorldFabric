package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestEtcdSnapshotPageKeepsPinAcrossNewerHeaders(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var query rangeRequest
		if r.URL.Path != rangePath || json.NewDecoder(r.Body).Decode(&query) != nil ||
			query.Order != "" || query.MinModRevision != 0 || query.Limit != 1 || string(query.End) != "p0" {
			t.Errorf("unexpected request: %s %+v", r.URL.Path, query)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch calls.Add(1) {
		case 1:
			if string(query.Key) != "p/" || query.Revision != 0 {
				t.Errorf("first range query = %+v", query)
			}
			fmt.Fprint(w, "{\"header\":{\"revision\":\"7\"},\"more\":true,\"kvs\":[{\"key\":\"cC9h\",\"mod_revision\":\"7\"}]}")
		case 2:
			if string(query.Key) != "p/a\x00" || query.Revision != 7 {
				t.Errorf("continuation range query = %+v", query)
			}
			fmt.Fprint(w, "{\"header\":{\"revision\":\"9\"},\"more\":true,\"kvs\":[{\"key\":\"cC9i\",\"mod_revision\":\"3\"}]}")
		case 3:
			if string(query.Key) != "p/b\x00" || query.Revision != 7 {
				t.Errorf("follow-up range query = %+v", query)
			}
			fmt.Fprint(w, "{\"header\":{\"revision\":\"9\"},\"kvs\":[{\"key\":\"cC9j\",\"mod_revision\":\"8\"}]}")
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	kv, err := NewEtcd([]string{server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	page, err := kv.ReadSnapshotPage(ctx, "p/", "", 0, 1)
	if err != nil || page.Revision != 7 || !page.More || len(page.Values) != 1 || page.Values[0].Revision != 7 {
		t.Fatalf("first page = %+v, %v", page, err)
	}
	page, err = kv.ReadSnapshotPage(ctx, "p/", page.Values[0].Key, page.Revision, 1)
	if err != nil || page.Revision != 7 || !page.More || len(page.Values) != 1 || page.Values[0].Revision != 3 {
		t.Fatalf("pinned page = %+v, %v", page, err)
	}
	if _, err := kv.ReadSnapshotPage(ctx, "p/", page.Values[0].Key, page.Revision, 1); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("value newer than snapshot was accepted: %v", err)
	}
}

func TestEtcdSnapshotPageDistinguishesCompaction(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		compacted     bool
	}{
		{"old", "etcdserver: mvcc: required revision has been compacted", true},
		{"future", "etcdserver: mvcc: required revision is a future revision", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprintf(w, "{\"code\":11,\"message\":%q}", tc.message)
			}))
			defer server.Close()
			kv, err := NewEtcd([]string{server.URL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = kv.ReadSnapshotPage(context.Background(), "p/", "p/a", 7, 1)
			if !errors.Is(err, ErrRejected) || errors.Is(err, ErrSnapshotCompacted) != tc.compacted {
				t.Fatalf("range error = %v, compacted=%v", err, tc.compacted)
			}
		})
	}
}

func TestNativeEtcdSnapshotPageReportsCompaction(t *testing.T) {
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	addrs := reserveLocalAddresses(t, 2)
	endpoint, peer := "http://"+addrs[0], "http://"+addrs[1]
	startNativeEtcd(t, binary, t.TempDir(), endpoint, peer)
	client, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	writes := []Write{{Key: "p/a"}, {Key: "p/b"}}
	if ok, err := client.Transact(ctx, nil, writes); !ok || err != nil {
		t.Fatalf("initial native write = %v, %v", ok, err)
	}
	page, err := client.ReadSnapshotPage(ctx, "p/", "", 0, 1)
	if err != nil || !page.More || len(page.Values) != 1 {
		t.Fatalf("pin native snapshot = %+v, %v", page, err)
	}
	ok, later, err := client.TransactRevision(ctx, nil, []Write{{Key: "p/b", Data: []byte("changed")}, {Key: "p/c"}})
	if !ok || later <= page.Revision || err != nil {
		t.Fatalf("advance native revision = %v, %d, %v", ok, later, err)
	}
	body := fmt.Appendf(nil, "{\"revision\":\"%d\"}", later)
	if _, err := client.post(ctx, endpoint, "/v3/kv/compaction", body); err != nil {
		t.Fatalf("compact native snapshot: %v", err)
	}
	if _, err := client.ReadSnapshotPage(ctx, "p/", page.Values[0].Key, page.Revision, 1); !errors.Is(err, ErrSnapshotCompacted) {
		t.Fatalf("compacted revision %d returned %v", page.Revision, err)
	}
	values, revision, err := client.GetManyFiltered(ctx, []string{"p/c", "p/a", "p/b", "p/optional"},
		map[string]int64{"p/a": page.Revision, "p/b": page.Revision})
	if err != nil || revision < later || !slices.Equal(keys(values), []string{"p/c", "p/b"}) || string(values[1].Data) != "changed" {
		t.Fatalf("latest mixed read after compaction = %+v at %d, %v", values, revision, err)
	}
}
