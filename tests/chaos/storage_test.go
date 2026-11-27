package chaos_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestAuthorityEtcdQuotaRejectsAtomicTimerCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("starts an isolated etcd with a deliberately small disk quota")
	}
	etcd, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("etcd is required for actual storage quota enforcement")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	kv, endpoint := startQuotaEtcd(t, ctx, etcd)
	store, err := authority.New(kv, "quota-fault")
	if err != nil {
		t.Fatal(err)
	}
	actor := mesh.Identity{Node: "owner", Incarnation: "instance"}
	if err := store.Attach(ctx, mesh.Member{
		Node: actor.Node, Incarnation: actor.Incarnation, Cell: "cell", Endpoint: endpoint,
	}); err != nil {
		t.Fatal(err)
	}
	initial, err := store.Create(ctx, actor, entity.Spec{Kind: "unit"})
	if err != nil {
		t.Fatal(err)
	}
	effect := entity.Command{Target: initial.Authority.Entity, Kind: entity.SetComponent, Key: "arrival",
		Component: entity.Component{Public: true, Data: []byte("reached")},
	}
	// An overdue durable timer models a Worker resuming after downtime.
	timer := authority.Timer{ID: "arrival", At: time.Now().UTC().Add(-time.Second), Command: effect}
	pending, err := store.Commit(ctx, actor, initial, authority.Update{State: initial.State, Timers: []authority.Timer{timer}})
	if err != nil {
		t.Fatal(err)
	}
	record, err := entity.Restore(pending.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := record.Apply(effect); err != nil {
		t.Fatal(err)
	}
	key := &authority.CommandKey{ID: "fire-arrival", Digest: fmt.Sprintf("%x", sha256.Sum256([]byte("fire arrival")))}
	fillQuota(t, ctx, kv)
	if _, err := store.Commit(ctx, actor, pending, authority.Update{
		State: record.Snapshot(), Key: key, Effect: &effect,
	}); !quotaRejected(err) {
		t.Fatalf("atomic timer transaction under backend quota: %v", err)
	}

	after, err := store.Get(ctx, pending.Authority.Entity)
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision != pending.Revision || after.Authority != pending.Authority || after.Fencing != pending.Fencing ||
		after.State.Version != pending.State.Version || after.State.Components["arrival"].Data != nil ||
		len(after.Timers) != 1 || after.Timers[0].ID != timer.ID {
		t.Fatal("rejected storage transaction changed the authority, state, timer or record revision")
	}
	if has, err := store.LookupReceipt(ctx, pending.Authority.Entity, *key); err != nil || has {
		t.Fatalf("rejected storage transaction inserted a receipt: found=%t error=%v", has, err)
	}
}

func quotaRejected(err error) bool {
	return errors.Is(err, authoritykv.ErrRejected) && strings.Contains(err.Error(), "database space exceeded")
}

func fillQuota(t *testing.T, ctx context.Context, kv *authoritykv.Etcd) {
	t.Helper()
	data := make([]byte, 128<<10)
	for i := range 32 {
		ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: fmt.Sprintf("quota-filler/%d", i), Data: data}})
		if quotaRejected(err) {
			t.Logf("real etcd backend rejected quota filler write after %d admitted filler writes", i)
			return
		}
		if err != nil || !ok {
			t.Fatalf("fill isolated etcd backend: committed=%t error=%v", ok, err)
		}
	}
	t.Fatal("explicit etcd quota did not reject the bounded filler writes")
}

func startQuotaEtcd(t *testing.T, ctx context.Context, etcd string) (*authoritykv.Etcd, string) {
	t.Helper()
	clientURL, peerURL := reserveQuotaAddresses(t)
	work := t.TempDir()
	logPath := filepath.Join(work, "etcd.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	command := exec.CommandContext(ctx, etcd, "--name=quota",
		"--data-dir", filepath.Join(work, "data"),
		"--listen-client-urls", clientURL, "--advertise-client-urls", clientURL,
		"--listen-peer-urls", peerURL, "--initial-advertise-peer-urls", peerURL,
		"--initial-cluster", "quota="+peerURL, "--initial-cluster-token", filepath.Base(work),
		"--quota-backend-bytes=1048576", "--backend-batch-limit=1", "--log-level=warn")
	command.Stdout, command.Stderr = logFile, logFile
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- command.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = command.Process.Kill()
		<-done
		if t.Failed() {
			raw, _ := os.ReadFile(logPath)
			t.Logf("isolated etcd logs:\n%s", raw)
		}
	})
	kv, err := authoritykv.NewEtcd([]string{clientURL}, mesh.NewHTTPClient())
	if err != nil {
		t.Fatal(err)
	}
	ready, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, _, err := kv.Get(ready, "startup-probe"); err == nil {
			return kv, clientURL
		}
		select {
		case err := <-done:
			t.Fatalf("isolated etcd exited before ready: %v", err)
		case <-ready.Done():
			t.Fatalf("isolated etcd not ready: %v", ready.Err())
		case <-ticker.C:
		}
	}
}

func reserveQuotaAddresses(t *testing.T) (string, string) {
	t.Helper()
	var endpoints [2]string
	for i := range endpoints {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		endpoints[i] = "http://" + listener.Addr().String()
	}
	return endpoints[0], endpoints[1]
}
