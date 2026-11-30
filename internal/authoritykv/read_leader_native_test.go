package authoritykv

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNativeLeaderReadWritePreferenceFollowsElectionAndRejectsMinority(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three local etcd voting members")
	}
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	var voters [3]nativeEtcdProcess
	endpoints, peers := make([]string, len(voters)), make([]string, len(voters))
	addresses := reserveLocalAddresses(t, 2*len(voters))
	for i := range voters {
		endpoints[i], peers[i] = "http://"+addresses[i], "http://"+addresses[i+len(voters)]
	}
	names := []string{"read-voter-a", "read-voter-b", "read-voter-c"}
	bootstrap := strings.Join([]string{names[0] + "=" + peers[0], names[1] + "=" + peers[1], names[2] + "=" + peers[2]}, ",")
	work := t.TempDir()
	for i := range voters {
		voters[i] = launchNativeEtcd(t, binary, work,
			"--name="+names[i], "--data-dir="+filepath.Join(work, names[i]),
			"--listen-client-urls="+endpoints[i], "--advertise-client-urls="+endpoints[i],
			"--listen-peer-urls="+peers[i], "--initial-advertise-peer-urls="+peers[i],
			"--initial-cluster="+bootstrap, "--initial-cluster-token=read-preference-"+addresses[0])
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	trace := &nativeExactReadTrace{}
	reader, err := NewEtcd(endpoints, &http.Client{Transport: trace, Timeout: 3 * time.Second})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	pollDone := make(chan error, 1)
	go func() { pollDone <- reader.RunLeaderReadWritePreference(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-pollDone
	})

	key := "test/leader-read/committed"
	write := func(leader int, previous int64, data string) int64 {
		t.Helper()
		// Start the regular rotation elsewhere to require the write hint.
		reader.next.Store(uint64((leader + 1) % len(voters)))
		applied, revision, err := reader.TransactRevision(ctx, []Check{{Key: key, Revision: previous}},
			[]Write{{Key: key, Data: []byte(data)}})
		if err != nil || !applied || revision <= previous {
			t.Fatalf("leader %s write applied=%v at revision %d: %v", endpoints[leader], applied, revision, err)
		}
		if attempted := trace.take(); !slices.Equal(attempted, []string{endpoints[leader]}) {
			t.Fatalf("write attempted %v, want only actual leader %s", attempted, endpoints[leader])
		}
		return revision
	}
	read := func(leader int, revision int64, data string) {
		t.Helper()
		// Force the regular rotation to start on a different endpoint.
		reader.next.Store(uint64((leader + 1) % len(voters)))
		rows, err := reader.GetMany(ctx, []string{key})
		if err != nil || len(rows) != 1 || rows[0].Revision != revision || string(rows[0].Data) != data {
			t.Fatalf("linearizable read at %s: %+v, %v", endpoints[leader], rows, err)
		}
		if attempted := trace.take(); !slices.Equal(attempted, []string{endpoints[leader]}) {
			t.Fatalf("exact read attempted %v, want only actual leader %s", attempted, endpoints[leader])
		}
	}

	original := awaitNativeReadLeader(t, ctx, reader, endpoints, -1)
	revision := write(original, 0, "before-election")
	read(original, revision, "before-election")
	t.Logf("initial exact read reached only %s at committed revision %d", names[original], revision)
	loss := time.Now()
	voters[original].stop()
	successor := awaitNativeReadLeader(t, ctx, reader, endpoints, original)
	nextRevision := write(successor, revision, "after-election")
	read(successor, nextRevision, "after-election")
	t.Logf("successor %s served exact read at committed revision %d after %s", names[successor], nextRevision, time.Since(loss))

	trace.dropACK.Store(true)
	reader.next.Store(uint64((successor + 1) % len(voters)))
	applied, revisionAfterLoss, err := reader.TransactRevision(ctx, []Check{{Key: key, Revision: nextRevision}},
		[]Write{{Key: key, Data: []byte("committed-without-ack")}})
	if attempted := trace.take(); applied || revisionAfterLoss != 0 || !errors.Is(err, ErrResultUnknown) ||
		!slices.Equal(attempted, []string{endpoints[successor]}) {
		t.Fatalf("lost acknowledgement result %t/%d/%v, attempts=%v", applied, revisionAfterLoss, err, attempted)
	}
	nextRevision++
	read(successor, nextRevision, "committed-without-ack")
	t.Logf("lost acknowledgement preserved one committed write at revision %d", nextRevision)

	for i, voter := range voters {
		if i != original && i != successor {
			voter.stop()
		}
	}
	// This control confirms the live endpoint can serve the last value from
	// local storage. The production exact read must still require a quorum.
	assertNativeLocalValue(t, ctx, endpoints[successor], key, nextRevision, "committed-without-ack")
	minority, stopMinority := context.WithTimeout(ctx, 2*time.Second)
	defer stopMinority()
	rows, err := reader.GetMany(minority, []string{key})
	attempted := trace.take()
	if err == nil || len(rows) != 0 || !slices.Contains(attempted, endpoints[successor]) {
		t.Fatalf("minority exact read did not fail closed after reaching the survivor: attempts=%v rows=%+v err=%v", attempted, rows, err)
	}
	t.Logf("one live voter retained the value and could not complete the linearizable exact read (%v)", err)

	// Put the only remaining endpoint first even after the hint expires.
	reader.next.Store(uint64(successor))
	writeCtx, stopWrite := context.WithTimeout(ctx, 2*time.Second)
	defer stopWrite()
	applied, revision, err = reader.TransactRevision(writeCtx, []Check{{Key: key, Revision: nextRevision}},
		[]Write{{Key: key, Data: []byte("minority-write")}})
	attempted = trace.take()
	if applied || revision != 0 || !errors.Is(err, ErrResultUnknown) || !slices.Equal(attempted, []string{endpoints[successor]}) {
		t.Fatalf("minority write did not fail closed: attempts=%v applied=%t revision=%d err=%v", attempted, applied, revision, err)
	}
	assertNativeLocalValue(t, ctx, endpoints[successor], key, nextRevision, "committed-without-ack")
	t.Logf("one live voter could not commit the write without changing its local value")
}

type nativeExactReadTrace struct {
	mu        sync.Mutex
	attempted []string
	dropACK   atomic.Bool
}

func (s *nativeExactReadTrace) RoundTrip(request *http.Request) (*http.Response, error) {
	isTxn := request.URL.Path == txnPath
	if isTxn {
		s.mu.Lock()
		s.attempted = append(s.attempted, request.URL.Scheme+"://"+request.URL.Host)
		s.mu.Unlock()
	}
	response, err := http.DefaultTransport.RoundTrip(request)
	if isTxn && s.dropACK.Swap(false) && err == nil && response.StatusCode == http.StatusOK {
		_ = response.Body.Close()
		return nil, io.ErrUnexpectedEOF
	}
	return response, err
}

func (s *nativeExactReadTrace) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	paths := s.attempted
	s.attempted = nil
	return paths
}

func awaitNativeReadLeader(t *testing.T, ctx context.Context, reader *Etcd, endpoints []string, stopped int) int {
	t.Helper()
	client := &http.Client{Timeout: 350 * time.Millisecond}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		index := -1
		for i, endpoint := range endpoints {
			if i != stopped && nativeLeaderMetric(ctx, client, endpoint) {
				if index >= 0 {
					index = -1
					break
				}
				index = i
			}
		}
		if index >= 0 && reader.preferredReadIndex() == index {
			return index
		}
		select {
		case <-ctx.Done():
			t.Fatalf("leader metric and read preference did not converge: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func nativeLeaderMetric(ctx context.Context, client *http.Client, endpoint string) bool {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics", nil)
	if err != nil {
		return false
	}
	response, err := client.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return false
	}
	scanner := bufio.NewScanner(io.LimitReader(response.Body, 1<<20))
	for scanner.Scan() {
		if scanner.Text() == "etcd_server_is_leader 1" {
			return true
		}
	}
	return false
}

func assertNativeLocalValue(t *testing.T, ctx context.Context, endpoint, key string, revision int64, data string) {
	t.Helper()
	wire, err := json.Marshal(struct {
		Key          []byte `json:"key"`
		Serializable bool   `json:"serializable"`
	}{Key: []byte(key), Serializable: true})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := backend.post(ctx, endpoint, rangePath, wire)
	if err != nil {
		t.Fatalf("surviving member local value control: %v", err)
	}
	var response rangeResponse
	if err := json.Unmarshal(raw, &response); err != nil || len(response.Values) != 1 ||
		response.Values[0].Revision != revision || string(response.Values[0].Data) != data {
		t.Fatalf("surviving member local value control: %+v, %v", response.Values, err)
	}
}
