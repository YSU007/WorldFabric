package authority

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authoritykv"
)

// Run with go test ./internal/authority -run '^TestNativeColdGuardRebaseThreeVoters$' -v.
func TestNativeColdGuardRebaseThreeVoters(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three native etcd voting members")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	endpoints := startNativeColdGuardVoters(t, ctx)
	trace := &nativeColdGuardTrace{RoundTripper: http.DefaultTransport}
	kv, err := authoritykv.NewEtcd(endpoints, &http.Client{Transport: trace})
	if err != nil {
		t.Fatal(err)
	}
	namespace, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, kv, "cold-rebase-"+namespace, stickyBoundaryShape(), nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	index.EnableRosterWriteAcknowledgements()
	member := testMember("one", "west", "native-cold-rebase")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	actor := memberIdentity(member)
	mover := createMover(t, store, actor, 2)
	start, first := createColdVelocityUnit(t, store, actor)
	pending, second := createColdVelocityUnit(t, store, actor)
	_, proof, writer := rosterAckSample(t, index, actor)
	moverID := mover.Authority.Entity
	guardKey := store.motionPages.baseGuardKey(actor.Node, moverID)

	firstReceipt := store.receiptKey(start.Authority.Entity, first.Key.ID)
	trace.monitor(firstReceipt, false)
	started, applied, err := proof.TryCommitColdVelocitiesWithGuardRebase(ctx, writer, actor, "west", writer.TopologyRevision(), []MotionVelocityInput{first})
	if err != nil || !applied || len(started) != 1 || trace.attempts != 1 {
		t.Fatalf("first cold transaction: applied=%t attempts=%d err=%v", applied, trace.attempts, err)
	}
	revision := started[0].Revision
	proof.PublishRosterAcknowledgements(writer)
	for _, row := range []Record{mover, start, pending} {
		trace.bases = append(trace.bases, nativeColdGuardKey(store.motionPages.physicalRecordKey(store.recordKey(row.Authority.Entity))))
	}
	fresh, freshProof, stats := readRosterCache(t, index, actor)
	if stats.CanonicalRequests != 0 || trace.baseReads != 0 || stats.CompactGuardReuseRebasedRows != 2 ||
		stats.MarkerRosterStampProofs != 1 || fresh.Records[0].State.Position != mover.State.Position ||
		fresh.Records[1].State.Position != start.State.Position || fresh.Records[1].State.Version != start.State.Version+1 {
		t.Fatalf("fresh snapshot did not reuse both same-page bases: wire base reads=%d stats=%+v", trace.baseReads, stats)
	}
	if index.cached.Load().revision != revision || index.cached.Load().compactGuardBases.rows[moverID].guard != revision {
		t.Fatal("confirmed cold start did not advance the local guard and roster")
	}
	t.Logf("committed revision %d, next sample reused %d rebased bases with %d canonical read requests",
		revision, stats.CompactGuardReuseRebasedRows, stats.CanonicalRequests)

	cache, markers := index.cached.Load(), index.stickyMarkers.Load()
	if markers.revision != revision {
		t.Fatal("fresh snapshot did not retain the acknowledged roster revision")
	}
	secondReceipt := store.receiptKey(pending.Authority.Entity, second.Key.ID)
	trace.monitor(secondReceipt, true)
	updated, applied, err := freshProof.TryCommitColdVelocitiesWithGuardRebase(ctx, nil, actor, "west", writer.TopologyRevision(),
		[]MotionVelocityInput{second})
	if len(updated) != 0 || applied || !errors.Is(err, authoritykv.ErrResultUnknown) || trace.attempts != 1 ||
		trace.revision <= revision || trace.endpoint == "" {
		t.Fatalf("lost ACK did not preserve one unknown commit: rows=%d applied=%t attempts=%d revision=%d err=%v",
			len(updated), applied, trace.attempts, trace.revision, err)
	}
	freshProof.PublishRosterAcknowledgements(nil)
	if index.cached.Load() != cache || index.stickyMarkers.Load() != markers ||
		cache.compactGuardBases.rows[moverID].guard != revision {
		t.Fatal("an unknown write advanced the local guard or roster")
	}
	resolved, found, err := store.ResolveCommand(ctx, pending.Authority.Entity, second.Key)
	if err != nil || !found || trace.attempts != 1 || resolved.Revision != trace.revision ||
		resolved.State.Version != pending.State.Version+1 || resolved.State.Position != pending.State.Position ||
		resolved.State.Velocity != second.Command.Vector {
		t.Fatalf("authoritative receipt did not resolve exactly one cold input: %+v found=%t err=%v", resolved, found, err)
	}
	for _, endpoint := range endpoints {
		// Read the unchanged receipt version from each real voter, including
		// voters other than the one whose transaction ACK was discarded.
		readNativeColdReceipt(t, ctx, endpoint, firstReceipt, revision)
		readNativeColdReceipt(t, ctx, endpoint, secondReceipt, trace.revision)
	}
	physical := []string{guardKey, store.workRosterStampKey(actor.Node), store.workKey(actor.Node, pending.Authority.Entity),
		store.motionPages.physicalRecordKey(store.recordKey(pending.Authority.Entity))}
	identifiable, err := kv.GetManyWithIdentity(ctx, physical)
	if err != nil || len(identifiable.Values) != len(physical) {
		t.Fatalf("read durable state after lost ACK: %+v %v", identifiable, err)
	}
	for _, row := range identifiable.Values {
		if row.Revision != trace.revision {
			t.Fatalf("durable key %q did not share the receipt revision: %d", row.Key, row.Revision)
		}
	}
	trace.baseReads = 0
	recovered, _, stats := readRosterCache(t, index, actor)
	if stats.CanonicalRequests == 0 || trace.baseReads == 0 || stats.CompactGuardReuseRebasedRows != 0 ||
		recovered.Records[2].State.Velocity != second.Command.Vector {
		t.Fatalf("fresh recovery trusted unconfirmed local guard bases: %+v", stats)
	}
	t.Logf("lost ACK at revision %d, one write request and one receipt version on all three voters", trace.revision)
}

type nativeColdGuardTrace struct {
	http.RoundTripper
	needle        []byte
	bases         [][]byte
	lose          bool
	attempts      int
	baseReads     int
	readRequests  int
	writeRequests int
	writeBytes    int
	beforeWrite   func()
	revision      int64
	endpoint      string
}

func (t *nativeColdGuardTrace) monitor(key string, lose bool) {
	t.needle = nativeColdGuardKey(key)
	t.lose, t.attempts, t.revision, t.endpoint = lose, 0, 0, ""
	t.readRequests, t.writeRequests, t.writeBytes = 0, 0, 0
}

func nativeColdGuardKey(key string) []byte {
	return []byte(`"key":"` + base64.StdEncoding.EncodeToString([]byte(key)) + `"`)
}

func (t *nativeColdGuardTrace) RoundTrip(request *http.Request) (*http.Response, error) {
	if len(t.needle) == 0 || request.URL.Path != "/v3/kv/txn" {
		if len(t.needle) != 0 && request.URL.Path == "/v3/kv/range" {
			t.readRequests++
		}
		return t.RoundTripper.RoundTrip(request)
	}
	data, err := io.ReadAll(request.Body)
	_ = request.Body.Close()
	if err != nil {
		return nil, err
	}
	request = request.Clone(request.Context())
	request.Body = io.NopCloser(bytes.NewReader(data))
	writing := bytes.Contains(data, []byte(`"request_put":`))
	if writing {
		t.writeRequests++
		t.writeBytes += len(data)
	} else {
		t.readRequests++
	}
	if !writing && slices.ContainsFunc(t.bases, func(key []byte) bool { return bytes.Contains(data, key) }) {
		t.baseReads++
	}
	watched := writing && bytes.Contains(data, t.needle)
	if watched {
		t.attempts++
		if t.beforeWrite != nil {
			beforeWrite := t.beforeWrite
			t.beforeWrite = nil
			beforeWrite()
		}
	}
	response, err := t.RoundTripper.RoundTrip(request)
	if err != nil || !watched || !t.lose || response.StatusCode != http.StatusOK {
		return response, err
	}
	reply, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		return nil, err
	}
	var ack struct {
		Succeeded bool
		Header    struct {
			Revision int64 `json:"revision,string"`
		}
	}
	if json.Unmarshal(reply, &ack) == nil && ack.Succeeded && ack.Header.Revision > 0 {
		t.revision, t.endpoint = ack.Header.Revision, request.URL.Host
		return nil, io.ErrUnexpectedEOF
	}
	response.Body = io.NopCloser(bytes.NewReader(reply))
	return response, nil
}

func readNativeColdReceipt(t *testing.T, ctx context.Context, endpoint, key string, revision int64) {
	t.Helper()
	data, err := json.Marshal(struct {
		Key []byte `json:"key"`
	}{Key: []byte(key)})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/v3/kv/range", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var reply struct {
		Rows []struct {
			Version  int64 `json:"version,string"`
			Revision int64 `json:"mod_revision,string"`
		} `json:"kvs"`
	}
	if err := json.NewDecoder(res.Body).Decode(&reply); err != nil || res.StatusCode != http.StatusOK || len(reply.Rows) != 1 ||
		reply.Rows[0].Version != 1 || reply.Rows[0].Revision != revision {
		t.Fatalf("receipt at voter %s: %+v HTTP %d err=%v", endpoint, reply.Rows, res.StatusCode, err)
	}
}

func startNativeColdGuardVoters(t *testing.T, ctx context.Context) []string {
	t.Helper()
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	var listeners []net.Listener
	var urls []string
	for range 6 {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, listener)
		urls = append(urls, "http://"+listener.Addr().String())
		t.Cleanup(func() { _ = listener.Close() })
	}
	for _, listener := range listeners {
		_ = listener.Close()
	}
	work := t.TempDir()
	names := []string{"cold-a", "cold-b", "cold-c"}
	bootstrap := make([]string, len(names))
	endpoints, peers := urls[:len(names)], urls[len(names):]
	for i, peer := range peers {
		bootstrap[i] = names[i] + "=" + peer
	}
	logs := make([]string, len(names))
	for i, name := range names {
		log, err := os.Create(filepath.Join(work, name+".log"))
		if err != nil {
			t.Fatal(err)
		}
		logs[i] = log.Name()
		cmd := exec.CommandContext(ctx, binary,
			"--name="+name, "--data-dir="+filepath.Join(work, name),
			"--listen-client-urls="+endpoints[i], "--advertise-client-urls="+endpoints[i],
			"--listen-peer-urls="+peers[i], "--initial-advertise-peer-urls="+peers[i],
			"--initial-cluster="+strings.Join(bootstrap, ","), "--unsafe-no-fsync=false",
			"--initial-cluster-token="+filepath.Base(work))
		cmd.Stdout, cmd.Stderr = log, log
		err = cmd.Start()
		_ = log.Close()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		})
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	var cluster uint64
	for i, endpoint := range endpoints {
		client, err := authoritykv.NewEtcd([]string{endpoint}, nil)
		if err != nil {
			t.Fatal(err)
		}
		for {
			row, err := client.GetManyWithIdentity(ctx, []string{"__cold_guard_ready__"})
			if err == nil {
				if row.ClusterID == 0 || (cluster != 0 && row.ClusterID != cluster) {
					t.Fatalf("voter %s returned unexpected cluster ID %x (expected %x)", endpoint, row.ClusterID, cluster)
				}
				cluster = row.ClusterID
				break
			}
			select {
			case <-ctx.Done():
				log, _ := os.ReadFile(logs[i])
				t.Fatalf("voter %s did not become ready: %v\n%s", endpoint, err, log)
			case <-ticker.C:
			}
		}
	}
	t.Logf("three disk-backed etcd voters ready in cluster %x", cluster)
	return endpoints
}
