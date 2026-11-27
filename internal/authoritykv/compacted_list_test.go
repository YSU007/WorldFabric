package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"slices"
	"testing"
	"time"
)

func TestEtcdListRestartsOnlyCompactedContinuation(t *testing.T) {
	for _, scenario := range []string{"restart", "second compaction", "unpinned compaction", "cancel", "stale restart", "short header", "oversized page"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			type reply struct {
				start    string
				pin      int64
				revision int64
				keys     []string
				more     bool
			}
			// A zero reply revision represents an explicit compacted
			// error. Each accepted row has the revision of its page.
			initial := reply{start: "p/", revision: 4, keys: []string{"p/a"}, more: true}
			abandon := reply{start: "p/a\x00", pin: 4}
			fresh := reply{start: "p/", revision: 8, keys: []string{"p/b"}, more: true}
			finish := reply{start: "p/b\x00", pin: 8, revision: 8, keys: []string{"p/c"}}
			steps := []reply{initial, abandon, fresh, finish}
			var want error
			switch scenario {
			case "second compaction":
				steps[3].revision = 0
				want = ErrSnapshotCompacted
			case "unpinned compaction":
				steps = []reply{{start: "p/"}}
				want = ErrSnapshotCompacted
			case "cancel":
				steps, want = steps[:2], context.Canceled
			case "stale restart":
				steps = steps[:3]
				steps[2].revision, want = 3, ErrUnavailable
			case "short header":
				steps = []reply{initial, {start: "p/a\x00", pin: 4, revision: 3, keys: []string{"p/b"}}}
				want = ErrUnavailable
			case "oversized page":
				steps = []reply{{start: "p/", revision: 4, keys: []string{"p/a", "p/b"}}}
				want = ErrUnavailable
			}
			calls := 0
			transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
				if calls >= len(steps) {
					t.Fatal("attempted an unexpected page or retry")
				}
				step := steps[calls]
				calls++
				var request rangeRequest
				if err := json.NewDecoder(req.Body).Decode(&request); err != nil {
					t.Fatal(err)
				}
				if req.URL.Path != rangePath || string(request.Key) != step.start || string(request.End) != "p0" ||
					request.Revision != step.pin || request.Limit != 1 {
					t.Fatalf("request %d changed its cursor or limit: %+v", calls, request)
				}
				if step.revision == 0 {
					if scenario == "cancel" {
						cancel()
					}
					return mixedHTTPReply(http.StatusBadRequest, `{"code":11,"message":"etcdserver: mvcc: required revision has been compacted"}`), nil
				}
				page := rangeResponse{Header: responseHeader{Revision: step.revision}, More: step.more}
				for _, key := range step.keys {
					page.Values = append(page.Values, wireValue{Key: []byte(key), Data: []byte(key), Revision: step.revision})
				}
				raw, err := json.Marshal(page)
				if err != nil {
					t.Fatal(err)
				}
				return mixedHTTPReply(http.StatusOK, string(raw)), nil
			})
			client, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
			if err != nil {
				t.Fatal(err)
			}
			rows, horizon, err := client.ListRevisionWithPageSize(ctx, "p/", 1)
			if calls != len(steps) || !errors.Is(err, want) {
				t.Fatalf("calls=%d want=%d error=%v want=%v", calls, len(steps), err, want)
			}
			if want != nil {
				if rows != nil || horizon != 0 {
					t.Fatalf("failed scan exposed a partial result: %+v at %d", rows, horizon)
				}
				return
			}
			if horizon != 8 || !slices.Equal(keys(rows), []string{"p/b", "p/c"}) {
				t.Fatalf("restart mixed snapshots: %+v at %d", rows, horizon)
			}
		})
	}
}

func TestNativeEtcdListRestartsCompactedContinuation(t *testing.T) {
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	addrs := reserveLocalAddresses(t, 2)
	endpoint, peer := "http://"+addrs[0], "http://"+addrs[1]
	startNativeEtcd(t, binary, t.TempDir(), endpoint, peer)
	base, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ok, before, err := base.TransactRevision(ctx, nil, []Write{{Key: "p/a"}, {Key: "p/b"}})
	if err != nil || !ok {
		t.Fatalf("create original scope: %t %v", ok, err)
	}

	var compacted int64
	calls := 0
	transport := scriptedEtcdRange(func(req *http.Request) (*http.Response, error) {
		calls++
		response, err := http.DefaultTransport.RoundTrip(req)
		if err != nil || calls != 1 {
			return response, err
		}
		// The first Range has obtained its linearizable snapshot. Replace
		// membership and compact through a later revision before the
		// adapter can issue its pinned continuation.
		added := []Write{{Key: "p/a", Delete: true}, {Key: "p/c", Data: []byte("new")}}
		ok, next, err := base.TransactRevision(ctx, nil, added)
		if !ok || err != nil || next <= before {
			t.Fatalf("replace original key: %t revision=%d err=%v", ok, next, err)
		}
		compacted = next
		body := fmt.Appendf(nil, "{\"revision\":\"%d\"}", compacted)
		if _, err := base.post(ctx, endpoint, "/v3/kv/compaction", body); err != nil {
			t.Fatalf("compact the pinned revision: %v", err)
		}
		return response, nil
	})
	client, err := NewEtcd([]string{endpoint}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	rows, horizon, err := client.ListRevisionWithPageSize(ctx, "p/", 1)
	if err != nil || calls != 4 || horizon != compacted || !slices.Equal(keys(rows), []string{"p/b", "p/c"}) {
		t.Fatalf("calls=%d horizon=%d compaction=%d rows=%+v error=%v", calls, horizon, compacted, rows, err)
	}
	if rows[0].Revision != before || rows[1].Revision != compacted || string(rows[1].Data) != "new" {
		t.Fatalf("restart did not return the current scope after compaction: %+v", rows)
	}
}
