package authoritykv

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestEtcdPrefixWatchNative(t *testing.T) {
	if testing.Short() {
		t.Skip("starts native etcd")
	}
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	addrs := reserveLocalAddresses(t, 2)
	endpoint := "http://" + addrs[0]
	stop := startNativeEtcd(t, binary, t.TempDir(), endpoint, "http://"+addrs[1])
	store, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	head := func() PrefixWatchPosition {
		t.Helper()
		sample, err := store.ReadProven(ctx, []string{"control"}, ReadProof{})
		if err != nil {
			t.Fatal(err)
		}
		return PrefixWatchPosition{ClusterID: sample.Proof.ClusterID, Revision: sample.Revision}
	}
	transact := func(writes ...Write) PrefixWatchPosition {
		t.Helper()
		applied, revision, err := store.TransactRevision(ctx, nil, writes)
		sample := head()
		if err != nil || !applied || revision != sample.Revision {
			t.Fatalf("fixture write = %t, rev %d, head %+v, %v", applied, revision, sample, err)
		}
		return sample
	}
	base := head()
	first := transact(Write{Key: "work/a", Data: []byte("first")}, Write{Key: "work/b", Data: []byte("other")})
	watch, err := store.OpenPrefixWatch(ctx, "work/", base)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	second := transact(Write{Key: "work/a", Delete: true}, Write{Key: "work/c", Data: []byte("new")})
	quiet := transact(Write{Key: "control", Data: []byte("outside prefix")})
	assert := func(at PrefixWatchPosition, want ...string) {
		t.Helper()
		events, err := watch.Through(ctx, at)
		if err != nil {
			t.Fatalf("through %d: %v", at.Revision, err)
		}
		got := make([]string, 0, len(events))
		for _, e := range events {
			if e.Value.Revision != at.Revision {
				t.Fatalf("event returned outside exact target revision %d: %+v", at.Revision, events)
			}
			got = append(got, fmt.Sprintf("%s:%s:%t", e.Value.Key, e.Value.Data, e.Deleted))
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("through %d: got %v want %v", at.Revision, got, want)
		}
	}
	assert(first, "work/a:first:false", "work/b:other:false")
	assert(second, "work/a::true", "work/c:new:false")
	assert(quiet)
	latest := transact(Write{Key: "control", Data: []byte("quiet again")})
	assert(latest)
	assert(latest)

	compact := fmt.Appendf(nil, "{\"revision\":\"%d\"}", latest.Revision)
	if _, err := store.post(ctx, endpoint, "/v3/kv/compaction", compact); err != nil {
		t.Fatal(err)
	}
	stale, err := store.OpenPrefixWatch(ctx, "work/", base)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Close()
	if rows, err := stale.Through(ctx, latest); rows != nil || !errors.Is(err, ErrSnapshotCompacted) {
		t.Fatalf("compacted native stream returns %+v, %v", rows, err)
	}
	fresh, err := store.OpenPrefixWatch(ctx, "work/", latest)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	advance := transact(Write{Key: "control", Data: []byte("new revision on quiet prefix")})
	if rows, err := fresh.Through(ctx, advance); rows != nil || err != nil {
		t.Fatalf("fresh native baseline returns %+v, %v", rows, err)
	}
	stop()
	select {
	case <-fresh.(*etcdPrefixWatch).ctx.Done():
	case <-ctx.Done():
		t.Fatal("lost native connection was not retired")
	}
	if rows, err := fresh.Through(ctx, advance); rows != nil || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("disconnected stream reused previous proof: %+v, %v", rows, err)
	}
}

type testWatchRequest struct {
	Create   watchCreateRequest `json:"create_request"`
	Progress *struct{}          `json:"progress_request"`
}

func watchFixture(t *testing.T, handler func(*http.Request, *json.Decoder, func(string) bool)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != prefixWatchPath || !r.Close || r.ProtoMajor != 1 {
			t.Errorf("watch request path or protocol = %s, close=%t, %s", r.URL.Path, r.Close, r.Proto)
			return
		}
		handler(r, json.NewDecoder(r.Body), func(frame string) bool {
			if _, err := fmt.Fprintln(w, frame); err != nil {
				return false
			}
			return http.NewResponseController(w).Flush() == nil
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

const watchTestCluster = uint64(18446744073709551608)

func watchFixtureFrame(cluster uint64, revision, id int64, fields string) string {
	return fmt.Sprintf(`{"result":{"header":{"cluster_id":"%d","revision":"%d"},"watch_id":"%d"%s}}`, cluster, revision, id, fields)
}

func watchTestFrame(revision, id int64, fields string) string {
	return watchFixtureFrame(watchTestCluster, revision, id, fields)
}

func readWatchCreate(t *testing.T, in *json.Decoder, after int64) bool {
	t.Helper()
	var request testWatchRequest
	if err := in.Decode(&request); err != nil {
		t.Errorf("read create: %v", err)
		return false
	}
	if request.Create.ID != prefixWatchID || request.Create.StartRevision != after+1 ||
		string(request.Create.Key) != "work/" || string(request.Create.End) != "work0" || request.Progress != nil {
		t.Errorf("bad create request: %+v", request)
		return false
	}
	return true
}

func readWatchProgress(in *json.Decoder) bool {
	var request testWatchRequest
	return in.Decode(&request) == nil && request.Create.ID == 0 && request.Progress != nil
}

func TestEtcdPrefixWatchRequiresActualProgressAndHidesFuture(t *testing.T) {
	srv := watchFixture(t, func(r *http.Request, in *json.Decoder, send func(string) bool) {
		if !readWatchCreate(t, in, 8) || !send(watchTestFrame(20, prefixWatchID, `,"created":true`)) {
			return
		}
		// Created says r20 although no saved-backlog event has been delivered.
		// A lagging member's explicit progress can legitimately still be below
		// the target from a different member's linearizable exact read.
		if !readWatchProgress(in) || !send(watchTestFrame(9, prefixWatchProgressID, "")) {
			return
		}
		if !send(watchTestFrame(20, prefixWatchID, `,"events":[{"kv":{"key":"d29yay9h","value":"YQ==","mod_revision":"10"}},{"type":"DELETE","kv":{"key":"d29yay9i","mod_revision":"11"}},{"type":"PUT","kv":{"key":"d29yay9j","value":"Yw==","mod_revision":"13"}}]`)) {
			return
		}
		if !readWatchProgress(in) || !send(watchTestFrame(11, prefixWatchProgressID, "")) {
			return
		}
		if !readWatchProgress(in) || !send(watchTestFrame(13, prefixWatchProgressID, "")) {
			return
		}
		for readWatchProgress(in) {
		}
	})
	store, err := NewEtcd([]string{srv.URL}, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	position := func(revision int64) PrefixWatchPosition {
		return PrefixWatchPosition{ClusterID: watchTestCluster, Revision: revision}
	}
	stream, err := store.OpenPrefixWatch(ctx, "work/", position(8))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	events, err := stream.Through(ctx, position(12))
	if err != nil || len(events) != 2 || events[0].Value.Key != "work/a" || events[0].Value.Revision != 10 ||
		events[1].Value.Key != "work/b" || events[1].Value.Revision != 11 || !events[1].Deleted {
		t.Fatalf("exact r12 proof = %+v, %v", events, err)
	}
	events, err = stream.Through(ctx, position(13))
	if err != nil || len(events) != 1 || events[0].Value.Key != "work/c" || events[0].Value.Revision != 13 {
		t.Fatalf("future event through r13 = %+v, %v", events, err)
	}
	if rows, err := stream.Through(ctx, PrefixWatchPosition{ClusterID: watchTestCluster - 1, Revision: 13}); rows != nil || !errors.Is(err, ErrInvalid) {
		t.Fatalf("new cluster with same revision received old proof: %+v, %v", rows, err)
	}
}

func TestEtcdPrefixWatchRejectsMalformedHistoryAndBounds(t *testing.T) {
	event := `,"events":[{"kv":{"key":"d29yay9h","value":"YQ==","mod_revision":"10"}}]`
	twoEvents := strings.TrimPrefix(strings.TrimSuffix(event, "]"), `,"events":[`)
	oversized := maxWatchFrameBytes + 1
	manyRevisions := make([]string, 0, 8)
	largeValue := base64.StdEncoding.EncodeToString(make([]byte, 192<<10-512))
	for revision := int64(10); revision < 18; revision++ {
		events := fmt.Sprintf(`,"events":[{"kv":{"key":"d29yay9h","value":"%s","mod_revision":"%d"}}]`, largeValue, revision)
		manyRevisions = append(manyRevisions, watchTestFrame(revision, prefixWatchID, events))
	}
	for _, tc := range []struct {
		name   string
		frames []string
		want   error
	}{
		{"repeated revision split across frames", []string{watchTestFrame(10, prefixWatchID, event), watchTestFrame(10, prefixWatchID, event)}, ErrUnavailable},
		{"duplicate key within same transaction", []string{watchTestFrame(10, prefixWatchID, `,"events":[`+twoEvents+","+twoEvents+"]")}, ErrUnavailable},
		{"fragment", []string{watchTestFrame(10, prefixWatchID, `,"fragment":true`+event)}, ErrUnavailable},
		{"unexpected cancellation", []string{watchTestFrame(10, prefixWatchID, `,"canceled":true`)}, ErrUnavailable},
		{"wrong watch id", []string{watchTestFrame(10, 99, event)}, ErrUnavailable},
		{"late event after progress", []string{watchTestFrame(10, prefixWatchProgressID, ""), watchTestFrame(10, prefixWatchID, event)}, ErrUnavailable},
		{"decreasing progress", []string{watchTestFrame(10, prefixWatchProgressID, ""), watchTestFrame(9, prefixWatchProgressID, "")}, ErrUnavailable},
		{"oversized frame", []string{strings.Repeat(" ", oversized)}, ErrReadLimit},
		{"oversized event batch", []string{watchTestFrame(10, prefixWatchID, `,"events":[`+strings.Repeat(twoEvents+",", maxWatchPendingEvents)+twoEvents+"]")}, ErrReadLimit},
		{"oversized accumulated future events", manyRevisions, ErrReadLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := watchFixture(t, func(r *http.Request, in *json.Decoder, send func(string) bool) {
				if !readWatchCreate(t, in, 8) || !send(watchTestFrame(8, prefixWatchID, `,"created":true`)) || !readWatchProgress(in) {
					return
				}
				for _, frame := range tc.frames {
					if !send(frame) {
						return
					}
				}
				for readWatchProgress(in) {
				}
			})
			store, err := NewEtcd([]string{srv.URL}, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			stream, err := store.OpenPrefixWatch(ctx, "work/", PrefixWatchPosition{ClusterID: watchTestCluster, Revision: 8})
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			if rows, err := stream.Through(ctx, PrefixWatchPosition{ClusterID: watchTestCluster, Revision: 12}); rows != nil || !errors.Is(err, tc.want) {
				t.Fatalf("malformed stream returns %+v, %v", rows, err)
			}
			if rows, err := stream.Through(ctx, PrefixWatchPosition{ClusterID: watchTestCluster, Revision: 8}); rows != nil || !errors.Is(err, ErrUnavailable) {
				t.Fatalf("after malformed stream returns %+v, %v", rows, err)
			}
		})
	}
}

func TestEtcdPrefixWatchDeadlineAndCloseJoin(t *testing.T) {
	opened := make(chan struct{})
	closed := make(chan struct{})
	srv := watchFixture(t, func(r *http.Request, in *json.Decoder, send func(string) bool) {
		defer close(closed)
		if !readWatchCreate(t, in, 8) || !send(watchTestFrame(100, prefixWatchID, `,"created":true`)) {
			return
		}
		if readWatchProgress(in) {
			close(opened)
		}
		// Deliberately never acknowledge progress, even with a Created
		// header beyond the target. Drain the request until cancellation.
		for readWatchProgress(in) {
		}
	})
	store, err := NewEtcd([]string{srv.URL}, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	life, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := store.OpenPrefixWatch(life, "work/", PrefixWatchPosition{ClusterID: watchTestCluster, Revision: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	done := make(chan error, 1)
	tick, stopTick := context.WithCancel(life)
	defer stopTick()
	go func() {
		rows, err := stream.Through(tick, PrefixWatchPosition{ClusterID: watchTestCluster, Revision: 9})
		if rows != nil {
			err = fmt.Errorf("returned partial events: %+v", rows)
		}
		done <- err
	}()
	select {
	case <-opened:
	case <-life.Done():
		t.Fatal("no actual progress request")
	}
	stopTick()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel through: %v", err)
		}
	case <-life.Done():
		t.Fatal("canceled Through did not join I/O")
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-life.Done():
		t.Fatal("stream close did not propagate to server")
	}
}

func TestEtcdPrefixWatchClusterMismatchRequiresFreshOpen(t *testing.T) {
	var attempted [2]chan struct{}
	for i := range attempted {
		attempted[i] = make(chan struct{}, 2)
	}
	makeEndpoint := func(index int, cluster uint64) *httptest.Server {
		return watchFixture(t, func(r *http.Request, in *json.Decoder, send func(string) bool) {
			attempted[index] <- struct{}{}
			if readWatchCreate(t, in, 8) && send(watchFixtureFrame(cluster, 8, prefixWatchID, `,"created":true`)) && readWatchProgress(in) {
				send(watchFixtureFrame(cluster, 8, prefixWatchProgressID, ""))
			}
			for readWatchProgress(in) {
			}
		})
	}
	first := makeEndpoint(0, watchTestCluster-1)
	second := makeEndpoint(1, watchTestCluster)
	store, err := NewEtcd([]string{first.URL, second.URL}, first.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	baseline := PrefixWatchPosition{ClusterID: watchTestCluster, Revision: 8}
	for i := range attempted {
		stream, err := store.OpenPrefixWatch(ctx, "work/", baseline)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := stream.Through(ctx, baseline)
		_ = stream.Close()
		if rows != nil || (i == 0 && !errors.Is(err, ErrWatchClusterMismatch)) || (i == 1 && err != nil) {
			t.Fatalf("open %d returned %+v, %v", i, rows, err)
		}
		if len(attempted[i]) != 1 || (i == 0 && len(attempted[1]) != 0) {
			t.Fatalf("endpoint attempts at open %d: [%d %d]", i, len(attempted[0]), len(attempted[1]))
		}
	}
}
