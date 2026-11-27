package authoritykv

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	benchRoutingWidth = 12
	benchRoutingBytes = 2 << 10
)

// The etcd gateway quotes uint64 fields. Accept unquoted integers too,
// which etcdctl JSON output uses, without losing bits above 2^53.
type routingUint64 uint64

func (value *routingUint64) UnmarshalJSON(data []byte) error {
	parsed, err := strconv.ParseUint(string(bytes.Trim(data, `"`)), 10, 64)
	if err == nil {
		*value = routingUint64(parsed)
	}
	return err
}

type routingStatus struct {
	Header struct {
		Cluster routingUint64 `json:"cluster_id"`
		Member  routingUint64 `json:"member_id"`
		Term    routingUint64 `json:"raft_term"`
	} `json:"header"`
	Leader       routingUint64 `json:"leader"`
	Learner      bool          `json:"isLearner"`
	LearnerSnake bool          `json:"is_learner"`
}

type routingElection struct {
	cluster, leader, term routingUint64
	leaderIndex           int
}

func validatedRoutingElection(statuses []routingStatus) (routingElection, error) {
	if len(statuses) != 3 {
		return routingElection{}, fmt.Errorf("need three configured voting endpoints")
	}
	first := statuses[0]
	result := routingElection{cluster: first.Header.Cluster, leader: first.Leader, term: first.Header.Term, leaderIndex: -1}
	seen := make(map[routingUint64]struct{}, len(statuses))
	for i, status := range statuses {
		id := status.Header.Member
		if status.Learner || status.LearnerSnake || id == 0 || status.Header.Cluster == 0 || status.Leader == 0 || status.Header.Term == 0 ||
			status.Header.Cluster != result.cluster || status.Leader != result.leader || status.Header.Term != result.term {
			return routingElection{}, fmt.Errorf("inconsistent voting member status at endpoint %d", i)
		}
		if _, duplicate := seen[id]; duplicate {
			return routingElection{}, fmt.Errorf("same member behind multiple endpoints")
		}
		seen[id] = struct{}{}
		if id == result.leader {
			result.leaderIndex = i
		}
	}
	if result.leaderIndex < 0 {
		return routingElection{}, fmt.Errorf("reported leader is outside configured endpoints")
	}
	return result, nil
}

func nativeRoutingElection(ctx context.Context, client *Etcd) (routingElection, error) {
	statuses := make([]routingStatus, len(client.endpoints))
	for i, endpoint := range client.endpoints {
		data, err := client.post(ctx, endpoint, "/v3/maintenance/status", []byte(`{}`))
		if err != nil {
			return routingElection{}, err
		}
		if err := json.Unmarshal(data, &statuses[i]); err != nil {
			return routingElection{}, err
		}
	}
	return validatedRoutingElection(statuses)
}

type routingTransport struct {
	base    http.RoundTripper
	hosts   [3]string
	writing bool
	reads   [3]int
	writes  [3]int
}

func (r *routingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Path != txnPath {
		return nil, fmt.Errorf("unexpected timed authority path %s", request.URL.Path)
	}
	index := slices.Index(r.hosts[:], request.URL.Host)
	if index < 0 {
		return nil, fmt.Errorf("request escaped configured voter endpoints")
	}
	if r.writing {
		r.writes[index]++
	} else {
		r.reads[index]++
	}
	return r.base.RoundTrip(request)
}

type routingArm struct {
	name         string
	client       *Etcd
	transport    *routingTransport
	keys         []string
	writes       []Write
	lastChecks   []Check
	lastRevision int64
	readTimings  []time.Duration
	writeTimings []time.Duration
}

func initRoutingArm(ctx context.Context, b *testing.B, cluster *Etcd, label string, indices []int) routingArm {
	b.Helper()
	arm := routingArm{name: label, transport: &routingTransport{base: http.DefaultTransport}}
	for i, endpoint := range cluster.endpoints {
		parsed, err := url.Parse(endpoint)
		if err != nil {
			b.Fatal(err)
		}
		arm.transport.hosts[i] = parsed.Host
	}
	var endpoints []string
	for _, index := range indices {
		endpoints = append(endpoints, cluster.endpoints[index])
	}
	client, err := NewEtcd(endpoints, &http.Client{Transport: arm.transport})
	if err != nil {
		b.Fatal(err)
	}
	arm.client = client
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		b.Fatal(err)
	}
	prefix := "bench/etcd-routing/" + hex.EncodeToString(nonce[:]) + "/"
	var initial []Write
	for _, name := range []string{"topology", "source-member", "target-member"} {
		initial = append(initial, Write{Key: prefix + name, Data: bytes.Repeat([]byte{name[0]}, 256)})
	}
	for i := range benchRoutingWidth {
		initial = append(initial, Write{Key: fmt.Sprintf("%srecord/%02d", prefix, i), Data: bytes.Repeat([]byte("x"), benchRoutingBytes)},
			Write{Key: fmt.Sprintf("%sstamp/%02d", prefix, i), Data: make([]byte, 8)})
		binary.LittleEndian.PutUint64(initial[len(initial)-2].Data, 0)
	}
	barrier := prefix + "migration-barrier"
	arm.writes = make([]Write, 0, 1+2*benchRoutingWidth)
	arm.writes = append(arm.writes, Write{Key: barrier, Data: make([]byte, 8)})
	for i, value := range initial {
		arm.keys = append(arm.keys, value.Key)
		if i >= 3 {
			arm.writes = append(arm.writes, Write{Key: value.Key, Data: bytes.Clone(value.Data)})
		}
	}
	b.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		removals := []Write{{Key: barrier, Delete: true}}
		for _, key := range arm.keys {
			removals = append(removals, Write{Key: key, Delete: true})
		}
		if ok, err := cluster.Transact(cleanup, nil, removals); !ok || err != nil {
			b.Errorf("clean up %s: %t, %v", label, ok, err)
		}
	})
	if ok, err := cluster.Transact(ctx, nil, initial); !ok || err != nil {
		b.Fatalf("seed %s: %t, %v", label, ok, err)
	}
	return arm
}

func (arm *routingArm) once(ctx context.Context, b *testing.B, sequence uint64) {
	b.Helper()
	arm.transport.writing = false
	start := time.Now()
	rows, err := arm.client.GetMany(ctx, arm.keys)
	arm.readTimings = append(arm.readTimings, time.Since(start))
	if err != nil || len(rows) != len(arm.keys) {
		b.Fatalf("%s exact read returned %d keys: %v", arm.name, len(rows), err)
	}
	checks := make([]Check, len(rows))
	for i, row := range rows {
		if row.Key != arm.keys[i] || row.Revision <= 0 || (i >= 3 && (len(row.Data) < 8 || binary.LittleEndian.Uint64(row.Data) != sequence-1)) {
			b.Fatalf("%s exact read did not observe the prior revisioned state", arm.name)
		}
		checks[i] = Check{Key: row.Key, Revision: row.Revision}
	}
	for _, write := range arm.writes {
		binary.LittleEndian.PutUint64(write.Data, sequence)
	}
	arm.transport.writing = true
	start = time.Now()
	applied, revision, err := arm.client.TransactRevision(ctx, checks, arm.writes)
	arm.writeTimings = append(arm.writeTimings, time.Since(start))
	if err != nil || !applied || revision <= 0 {
		b.Fatalf("%s fenced write failed: %t at %d, %v", arm.name, applied, revision, err)
	}
	arm.lastChecks, arm.lastRevision = checks, revision
}

func reportRoutingTimings(b *testing.B, prefix string, timings []time.Duration) {
	var total time.Duration
	for _, duration := range timings {
		total += duration
	}
	slices.Sort(timings)
	b.ReportMetric(float64(total.Microseconds())/float64(len(timings)), prefix+"_us/op")
	b.ReportMetric(float64(timings[(len(timings)*95+99)/100-1])/float64(time.Microsecond), prefix+"_p95_us")
}

// BenchmarkNativeEtcdEndpointRouting interleaves one identical operation per
// arm and rotates arm order each round. ns/op includes all three arms. The
// per-arm read and write metrics isolate their own HTTP request durations.
func BenchmarkNativeEtcdEndpointRouting(b *testing.B) {
	configured := os.Getenv("DWE_BENCH_ETCD_CLUSTER")
	if configured == "" {
		b.Skip("DWE_BENCH_ETCD_CLUSTER requires three native voting endpoints of an isolated cluster")
	}
	b.StopTimer()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cluster, err := NewEtcd(strings.Split(configured, ","), nil)
	if err != nil || len(cluster.endpoints) != 3 {
		b.Fatalf("require three distinct configured voter endpoints: %v", err)
	}
	election, err := nativeRoutingElection(ctx, cluster)
	if err != nil {
		b.Fatal(err)
	}
	leader, follower := election.leaderIndex, (election.leaderIndex+1)%3
	arms := []routingArm{
		initRoutingArm(ctx, b, cluster, "round_robin", []int{0, 1, 2}),
		initRoutingArm(ctx, b, cluster, "leader_only", []int{leader}),
		initRoutingArm(ctx, b, cluster, "follower_only", []int{follower}),
	}
	const warmup = 3
	for round := range warmup {
		for i := range arms {
			arms[(round+i)%len(arms)].once(ctx, b, uint64(round+1))
		}
	}
	for i := range arms {
		arm := &arms[i]
		arm.transport.reads, arm.transport.writes = [3]int{}, [3]int{}
		arm.readTimings, arm.writeTimings = make([]time.Duration, 0, b.N), make([]time.Duration, 0, b.N)
	}
	b.ResetTimer()
	b.StartTimer()
	for round := range b.N {
		for i := range arms {
			arms[(round+i)%len(arms)].once(ctx, b, uint64(warmup+round+1))
		}
	}
	b.StopTimer()
	if after, err := nativeRoutingElection(ctx, cluster); err != nil || after != election {
		b.Fatalf("leadership changed during sample: %+v → %+v: %v", election, after, err)
	}
	for i := range arms {
		arm := &arms[i]
		reads, writes := arm.transport.reads, arm.transport.writes
		if reads[0]+reads[1]+reads[2] != b.N || writes[0]+writes[1]+writes[2] != b.N ||
			(i == 0 && (slices.Max(reads[:])-slices.Min(reads[:]) > 1 || slices.Max(writes[:])-slices.Min(writes[:]) > 1)) ||
			(i == 1 && (reads[leader] != b.N || writes[leader] != b.N)) ||
			(i == 2 && (reads[follower] != b.N || writes[follower] != b.N)) {
			b.Fatalf("%s invalid request distribution: reads=%v, writes=%v", arm.name, reads, writes)
		}
		if ok, revision, err := cluster.TransactRevision(ctx, arm.lastChecks, arm.writes); err != nil || ok || revision != 0 {
			b.Fatalf("%s replayed the previous fenced write: %t at %d, %v", arm.name, ok, revision, err)
		}
		keys := append(slices.Clone(arm.keys), arm.writes[0].Key)
		rows, err := cluster.GetMany(ctx, keys)
		if err != nil || len(rows) != len(keys) {
			b.Fatalf("%s final exact read returned %d keys: %v", arm.name, len(rows), err)
		}
		for i, row := range rows {
			if row.Key != keys[i] {
				b.Fatalf("%s missing final key %d", arm.name, i)
			}
			if i < 3 {
				if row.Revision != arm.lastChecks[i].Revision {
					b.Fatalf("%s modified control key %d", arm.name, i)
				}
			} else if row.Revision != arm.lastRevision || len(row.Data) < 8 || binary.LittleEndian.Uint64(row.Data) != uint64(warmup+b.N) {
				b.Fatalf("%s incomplete final fenced write at key %d", arm.name, i)
			}
		}
		reportRoutingTimings(b, arm.name+"_read", arm.readTimings)
		reportRoutingTimings(b, arm.name+"_write", arm.writeTimings)
		b.ReportMetric(float64(reads[leader])/float64(b.N), arm.name+"_leader_read/op")
		b.ReportMetric(float64(writes[leader])/float64(b.N), arm.name+"_leader_write/op")
		b.Logf("%s cluster=%x term=%d leader=%x leader-index=%d pinned-follower-index=%d reads=%v writes=%v rounds=%d",
			arm.name, election.cluster, election.term, election.leader, leader, follower, reads, writes, b.N)
	}
}

func TestRoutingElectionValidatesVotersAndParsesExactID(t *testing.T) {
	const fixtures = `[
		{"header":{"cluster_id":"17729561238063555521","member_id":"9165179899704369179","raft_term":"2"},"leader":"9541291609143774999"},
		{"header":{"cluster_id":17729561238063555521,"member_id":9541291609143774999,"raft_term":2},"leader":9541291609143774999},
		{"header":{"cluster_id":"17729561238063555521","member_id":"2400568902991605646","raft_term":"2"},"leader":"9541291609143774999"}
	]`
	var statuses []routingStatus
	if err := json.Unmarshal([]byte(fixtures), &statuses); err != nil {
		t.Fatal(err)
	}
	got, err := validatedRoutingElection(statuses)
	want := routingElection{cluster: 17729561238063555521, leader: 9541291609143774999, term: 2, leaderIndex: 1}
	if err != nil || got != want {
		t.Fatalf("election = %+v, want %+v: %v", got, want, err)
	}
	for name, modify := range map[string]func([]routingStatus){
		"different-term":     func(ss []routingStatus) { ss[0].Header.Term++ },
		"different-cluster":  func(ss []routingStatus) { ss[0].Header.Cluster++ },
		"duplicate-endpoint": func(ss []routingStatus) { ss[0].Header.Member = ss[2].Header.Member },
		"learner":            func(ss []routingStatus) { ss[0].Learner = true },
		"missing-leader":     func(ss []routingStatus) { ss[1].Header.Member = ss[1].Header.Member + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := slices.Clone(statuses)
			modify(invalid)
			if _, err := validatedRoutingElection(invalid); err == nil {
				t.Fatal("inconsistent voter configuration accepted")
			}
		})
	}
}
