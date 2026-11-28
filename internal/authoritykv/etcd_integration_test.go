package authoritykv

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestEtcdNativePersistenceAndPagination(t *testing.T) {
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd binary is not installed")
	}
	dir := t.TempDir()
	addrs := reserveLocalAddresses(t, 3)
	clientURL, peerURL, stoppedURL := "http://"+addrs[0], "http://"+addrs[1], "http://"+addrs[2]
	stop := startNativeEtcd(t, binary, dir, clientURL, peerURL)

	// The first unavailable endpoint refuses the connection before transmission.
	client, err := NewEtcd([]string{stoppedURL, clientURL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	writes := []Write{{Key: "\x00", Data: []byte{0, 255}}, {Key: "\xff"}, {Key: "\xff\x00"}}
	if ok, err := client.Transact(ctx, nil, writes); !ok || err != nil {
		t.Fatalf("transaction failover = %v, %v", ok, err)
	}
	exerciseStore(t, client)
	exerciseScopedReads(t, ctx, client)
	exerciseMixedComparisons(t, ctx, client)
	exerciseEtcdConcurrency(t, ctx, clientURL, client)

	var expected []string
	for i := 0; i < defaultRangeSize+5; {
		var batch []Write
		for range min(64, defaultRangeSize+5-i) {
			key := fmt.Sprintf("batch/%06d", i)
			batch = append(batch, Write{Key: key, Data: []byte(key)})
			expected = append(expected, key)
			i++
		}
		if ok, err := client.Transact(ctx, nil, batch); !ok || err != nil {
			t.Fatalf("load page fixture = %v, %v", ok, err)
		}
	}
	values, err := client.List(ctx, "batch/")
	if err != nil || !slices.Equal(keys(values), expected) {
		t.Fatalf("pagination returned %d values, err %v", len(values), err)
	}
	for i, value := range values {
		if string(value.Data) != expected[i] {
			t.Fatalf("invalid range payload: %+v", value)
		}
	}
	largePage, horizon, err := client.ListRevisionWithPageSize(ctx, "batch/", 1024)
	if err != nil || horizon < values[len(values)-1].Revision || !slices.Equal(keys(largePage), expected) {
		t.Fatalf("large-page snapshot returned %d values at %d, err %v", len(largePage), horizon, err)
	}

	high, err := client.List(ctx, "\xff")
	if err != nil || !slices.Equal(keys(high), []string{"\xff", "\xff\x00"}) {
		t.Fatalf("maximum prefix = %+v, %v", high, err)
	}
	all, err := client.List(ctx, "")
	if err != nil || len(all) == 0 || all[0].Key != "\x00" || all[len(all)-1].Key != "\xff\x00" {
		t.Fatalf("all keys count = %d, err %v", len(all), err)
	}

	before, present, err := client.Get(ctx, "\x00")
	if err != nil || !present || !slices.Equal(before.Data, []byte{0, 255}) {
		t.Fatalf("binary value = %+v, %v, %v", before, present, err)
	}
	stop()
	startNativeEtcd(t, binary, dir, clientURL, peerURL)
	after, present, err := client.Get(ctx, "\x00")
	if err != nil || !present || after.Revision != before.Revision || !slices.Equal(after.Data, before.Data) {
		t.Fatalf("persisted value = %+v, %v, %v, want %+v", after, present, err, before)
	}
	check := []Check{{Key: before.Key, Revision: before.Revision}}
	change := []Write{{Key: before.Key, Delete: true}}
	if ok, err := client.Transact(ctx, check, change); !ok || err != nil {
		t.Fatalf("durable compare-delete = %v, %v", ok, err)
	}
	if ok, err := client.Transact(ctx, check, change); ok || err != nil {
		t.Fatalf("stale revision compare = %v, %v", ok, err)
	}
}

func exerciseScopedReads(t *testing.T, ctx context.Context, client *Etcd) {
	t.Helper()
	changes := []Write{{Key: "scoped/a", Data: []byte("a")}, {Key: "scoped/b", Data: []byte("b")}}
	committed, rev, err := client.TransactRevision(ctx, nil, changes)
	if err != nil || !committed || rev < 1 {
		t.Fatalf("fixture commit revision=%d, success=%v: %v", rev, committed, err)
	}
	values, err := client.GetMany(ctx, []string{"scoped/b", "scoped/missing", "scoped/a"})
	if err != nil || !slices.Equal(keys(values), []string{"scoped/b", "scoped/a"}) || values[0].Revision != rev || values[1].Revision != rev {
		t.Fatalf("exact read = %+v, %v", values, err)
	}
	snapshot, got, err := client.ListRevision(ctx, "scoped/")
	if err != nil || len(snapshot) != 2 || got < rev {
		t.Fatalf("scoped snapshot %+v horizon=%d after revision=%d: %v", snapshot, got, rev, err)
	}
	committed, updated, err := client.TransactRevision(ctx, nil, []Write{{Key: "scoped/b", Data: []byte("new")}})
	if err != nil || !committed || updated <= rev {
		t.Fatalf("scoped change revision=%d success=%v: %v", updated, committed, err)
	}
	keys := []string{"scoped/a", "scoped/b"}
	values, changedAt, err := client.GetManyAfter(ctx, keys, rev)
	if err != nil || changedAt < updated || len(values) != 1 || values[0].Key != "scoped/b" ||
		string(values[0].Data) != "new" || values[0].Revision != updated {
		t.Fatalf("filtered exact read = %+v at %d: %v", values, changedAt, err)
	}
	values, unchangedAt, err := client.GetManyAfter(ctx, keys, changedAt)
	if err != nil || len(values) != 0 || unchangedAt < changedAt {
		t.Fatalf("unchanged exact read = %+v at %d: %v", values, unchangedAt, err)
	}
	if _, _, err := client.GetManyAfter(ctx, []string{"scoped/a", "scoped/missing"}, rev); !errors.Is(err, ErrReadMissing) {
		t.Fatalf("filtered exact read with a missing key = %v", err)
	}
	committed, rev, err = client.TransactRevision(ctx, nil, []Write{{Key: "scoped/a", Delete: true}, {Key: "scoped/b", Delete: true}})
	if err != nil || !committed {
		t.Fatalf("scoped removal failed: %v", err)
	}
	snapshot, got, err = client.ListRevision(ctx, "scoped/")
	if err != nil || len(snapshot) != 0 || got < rev {
		t.Fatalf("empty index still needs a revision: got=%d want >= %d err=%v", got, rev, err)
	}
}

func exerciseMixedComparisons(t *testing.T, ctx context.Context, client *Etcd) {
	t.Helper()
	original := []byte{0, 255, 10, 123, 34}
	rows := []Write{{Key: "mixed/control"}, {Key: "mixed/row", Data: original}}
	ok, revision, err := client.TransactRevision(ctx, nil, rows)
	if !ok || revision <= 0 || err != nil {
		t.Fatalf("mixed comparison fixture: %t at %d, %v", ok, revision, err)
	}
	next := []Write{{Key: "mixed/row", Data: []byte("new")}}
	for _, proposal := range []struct {
		name      string
		control   int64
		row, data string
	}{
		{"different bytes", revision, "mixed/row", "wrong"},
		{"missing row", revision, "mixed/missing", string(original)},
		{"stale control", revision - 1, "mixed/row", string(original)},
	} {
		checks := []Check{{Key: "mixed/control", Revision: proposal.control}}
		values := []ValueCheck{{Key: proposal.row, Data: []byte(proposal.data)}}
		if ok, got, err := client.TransactValueRevision(ctx, checks, values, next); ok || got != 0 || err != nil {
			t.Fatalf("%s accepted: %t at %d, %v", proposal.name, ok, got, err)
		}
	}
	checks := []Check{{Key: "mixed/control", Revision: revision}}
	values := []ValueCheck{{Key: "mixed/row", Data: original}}
	ok, final, err := client.TransactValueRevision(ctx, checks, values, next)
	if !ok || final <= revision || err != nil {
		t.Fatalf("native exact compare = %t at %d, %v", ok, final, err)
	}
	row, found, err := client.Get(ctx, "mixed/row")
	if !found || err != nil || row.Revision != final || string(row.Data) != "new" {
		t.Fatalf("mixed compare result: %+v, %t, %v", row, found, err)
	}
}

func exerciseEtcdConcurrency(t *testing.T, ctx context.Context, endpoint string, first *Etcd) {
	t.Helper()
	second, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		ok  bool
		err error
	}
	results := make(chan result, 2)
	for i, client := range []*Etcd{first, second} {
		go func() {
			ok, err := client.Transact(ctx, []Check{{Key: "claim"}}, []Write{{Key: "claim", Data: []byte(fmt.Sprint(i))}})
			results <- result{ok: ok, err: err}
		}()
	}
	var successful int
	for range cap(results) {
		outcome := <-results
		if outcome.err != nil {
			t.Error(outcome.err)
		}
		if outcome.ok {
			successful++
		}
	}
	if successful != 1 {
		t.Fatalf("competing clients committed %d times", successful)
	}
}

func reserveLocalAddresses(t *testing.T, count int) []string {
	t.Helper()
	var addrs []string
	for range count {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		addrs = append(addrs, listener.Addr().String())
	}
	return addrs
}

func startNativeEtcd(t *testing.T, binary, dir, clientURL, peerURL string, extraArgs ...string) func() {
	t.Helper()
	args := []string{
		"--name=authoritykv",
		"--data-dir=" + filepath.Join(dir, "data"),
		"--listen-client-urls=" + clientURL,
		"--advertise-client-urls=" + clientURL,
		"--listen-peer-urls=" + peerURL,
		"--initial-advertise-peer-urls=" + peerURL,
		"--initial-cluster=authoritykv=" + peerURL,
	}
	process := launchNativeEtcd(t, binary, dir, append(args, extraArgs...)...)
	client, err := NewEtcd([]string{clientURL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, _, err := client.Get(ctx, "__authoritykv_ready__"); err == nil {
			return process.stop
		}
		select {
		case <-ticker.C:
		case <-process.stopped:
			log, _ := os.ReadFile(process.log)
			t.Fatalf("native etcd exited before readiness: %s", log)
		case <-ctx.Done():
			log, _ := os.ReadFile(process.log)
			t.Fatalf("native etcd did not become ready: %s", log)
		}
	}
}

type nativeEtcdProcess struct {
	stop    func()
	stopped <-chan struct{}
	log     string
}

func launchNativeEtcd(t *testing.T, binary, dir string, args ...string) nativeEtcdProcess {
	t.Helper()
	logFile, err := os.CreateTemp(dir, "etcd-process-*.log")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, args...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
		close(stopped)
	}()
	stop := sync.OnceFunc(func() {
		_ = cmd.Process.Kill()
		<-stopped
	})
	t.Cleanup(stop)
	return nativeEtcdProcess{stop: stop, stopped: stopped, log: logFile.Name()}
}
