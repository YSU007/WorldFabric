//go:build linux || darwin

package meshdir

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/protocol/mesh"
)

func sequenceFixture(t *testing.T, path string) (*Directory, mesh.Identity) {
	t.Helper()
	d, err := NewWithIDFile([]mesh.Assignment{{Cell: "left", Node: "a"}}, testSecret, path)
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, d.Close()) })
	member := mesh.Member{Cell: "left", Node: "a", Endpoint: "http://127.0.0.1:8001", Incarnation: "first"}
	requireNoError(t, d.register(member))
	return d, mesh.Identity{Node: member.Node, Incarnation: member.Incarnation}
}

func TestSequenceRejectsSecondWriterAndRestarts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ids")
	d, identity := sequenceFixture(t, path)
	_, err := NewWithIDFile([]mesh.Assignment{{Cell: "left", Node: "a"}}, testSecret, path)
	requireIs(t, err, ErrConflict)
	first, err := d.allocate(identity)
	requireNoError(t, err)
	requireNoError(t, d.release(identity, first.Entity))
	requireNoError(t, d.Close())
	_, err = d.allocate(identity)
	requireIs(t, err, ErrUnavailable)

	restarted, identity := sequenceFixture(t, path)
	_, err = restarted.resolve(first.Entity)
	requireIs(t, err, ErrUnavailable)
	second, err := restarted.allocate(identity)
	requireNoError(t, err)
	if second.Entity <= first.Entity {
		t.Fatalf("restart reused ID: previous=%d new=%d", first.Entity, second.Entity)
	}
}

func TestSequenceDoesNotPublishFailedWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ids")
	d, identity := sequenceFixture(t, path)
	requireNoError(t, os.Mkdir(path, 0o700))
	_, err := d.allocate(identity)
	requireIs(t, err, ErrUnavailable)
	_, err = d.resolve(1)
	requireIs(t, err, ErrNotFound)
	requireNoError(t, os.Remove(path))

	authority, err := d.allocate(identity)
	requireNoError(t, err)
	if authority.Entity != 1 {
		t.Fatalf("first successful allocation = %d", authority.Entity)
	}
}

func TestSequenceRejectsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ids")
	requireNoError(t, os.WriteFile(path, []byte("corrupt"), 0o600))
	d, err := NewWithIDFile([]mesh.Assignment{{Cell: "left", Node: "a"}}, testSecret, path)
	if d != nil || err == nil {
		t.Fatalf("corrupt high-water mark accepted: %v %v", d, err)
	}
}

func TestSequenceRecoversFromKilledWriter(t *testing.T) {
	const childPath = "DWE_TEST_ENTITY_SEQUENCE_FILE"
	if path := os.Getenv(childPath); path != "" {
		d, identity := sequenceFixture(t, path)
		authority, err := d.allocate(identity)
		requireNoError(t, err)
		fmt.Printf("persisted %d\n", authority.Entity)
		time.Sleep(30 * time.Second)
		return
	}

	path := filepath.Join(t.TempDir(), "ids")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSequenceRecoversFromKilledWriter$")
	child.Env = append(os.Environ(), childPath+"="+path)
	stdout, err := child.StdoutPipe()
	requireNoError(t, err)
	requireNoError(t, child.Start())
	t.Cleanup(func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	})
	notification, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || strings.TrimSpace(notification) != "persisted 1" {
		t.Fatalf("writer did not publish its grant: %q %v", notification, err)
	}
	_, err = NewWithIDFile([]mesh.Assignment{{Cell: "left", Node: "a"}}, testSecret, path)
	requireIs(t, err, ErrConflict)
	requireNoError(t, child.Process.Kill())
	if err := child.Wait(); err == nil {
		t.Fatal("expected writer to terminate forcibly")
	}

	d, identity := sequenceFixture(t, path)
	authority, err := d.allocate(identity)
	requireNoError(t, err)
	if authority.Entity != 2 {
		t.Fatalf("new allocation following crash = %d", authority.Entity)
	}
}
