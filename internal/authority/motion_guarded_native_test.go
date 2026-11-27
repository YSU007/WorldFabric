package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// dropGuardedMotionAck discards one real etcd transaction reply after
// verifying that the joint receipt write was committed successfully.
type dropGuardedMotionAck struct {
	http.RoundTripper
	receipt string
	dropped bool
}

func (t *dropGuardedMotionAck) RoundTrip(request *http.Request) (*http.Response, error) {
	if t.receipt == "" || t.dropped || request.URL.Path != "/v3/kv/txn" {
		return t.RoundTripper.RoundTrip(request)
	}
	content, err := io.ReadAll(request.Body)
	closeErr := request.Body.Close()
	if err != nil || closeErr != nil {
		return nil, errors.Join(err, closeErr)
	}
	request = request.Clone(request.Context())
	request.Body = io.NopCloser(bytes.NewReader(content))
	type operation struct {
		Put *struct{ Key []byte } `json:"request_put"`
	}
	var transaction struct {
		Success []operation
	}
	if err := json.Unmarshal(content, &transaction); err != nil {
		return nil, err
	}
	commitsGuard := slices.ContainsFunc(transaction.Success, func(step operation) bool {
		return step.Put != nil && string(step.Put.Key) == t.receipt
	})
	response, err := t.RoundTripper.RoundTrip(request)
	if err != nil || !commitsGuard || response.StatusCode != http.StatusOK {
		return response, err
	}
	defer response.Body.Close()
	var result struct{ Succeeded bool }
	if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&result); err != nil {
		return nil, err
	}
	if !result.Succeeded {
		return nil, errors.New("test fixture expected a successful native guarded motion transaction")
	}
	t.dropped = true
	return nil, errors.New("test discarded a confirmed native guarded motion reply")
}

func TestNativeGuardedMotionLostCommitReply(t *testing.T) {
	servers := os.Getenv("DWE_BENCH_ETCD_CLUSTER")
	if testing.Short() || servers == "" {
		t.Skip("DWE_BENCH_ETCD_CLUSTER must identify an isolated native test cluster")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	baseTransport := http.DefaultTransport.(*http.Transport).Clone()
	defer baseTransport.CloseIdleConnections()
	transport := &dropGuardedMotionAck{RoundTripper: baseTransport}
	backend, err := authoritykv.NewEtcd(strings.Split(servers, ","), &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	suffix, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	store, err := New(backend, "native-guard-motion-"+suffix)
	if err != nil {
		t.Fatal(err)
	}
	member := testMember("one", "west", "native-motion")
	actor := memberIdentity(member)
	if _, err := store.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, member.Node)); err != nil {
		t.Fatal(err)
	}
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	guarded, err := store.Create(ctx, actor, entity.Spec{
		Kind: "mover", Position: foundation.Vec2{X: 2}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"health": {Public: true, Data: []byte("4")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ordinary := createMover(t, store, actor, 4)
	writer, rows := motionRows(t, store, actor)
	command := GuardedMotionCommand{
		Key: commandKey("native-lost-ack", "original"),
		Command: entity.Command{
			Target: guarded.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2},
		},
		Condition: entity.PublicUintCondition{Kind: "mover", Key: "health", NonZero: true},
	}
	transport.receipt = store.receiptKey(guarded.Authority.Entity, command.Key.ID)
	now := time.Date(2026, time.November, 28, 0, 0, 0, 0, time.UTC)
	commands := []GuardedMotionCommand{command}
	if written, err := writer.CommitGuarded(ctx, rows, commands, now, time.Second); !errors.Is(err, authoritykv.ErrResultUnknown) || len(written) != 0 || !transport.dropped {
		t.Fatalf("lost verified success must remain unknown: rows=%d dropped=%t err=%v", len(written), transport.dropped, err)
	}

	guardedAfter := storedRecord(t, store, guarded.Authority.Entity)
	ordinaryAfter := storedRecord(t, store, ordinary.Authority.Entity)
	if guardedAfter.Revision <= guarded.Revision || guardedAfter.Revision != ordinaryAfter.Revision ||
		guardedAfter.Authority != guarded.Authority || guardedAfter.Fencing != guarded.Fencing ||
		guardedAfter.State.Position.X != 4 || guardedAfter.State.Velocity != command.Command.Vector ||
		guardedAfter.State.Version != guarded.State.Version+2 ||
		guardedAfter.State.ViewVersion != guarded.State.ViewVersion+1 ||
		ordinaryAfter.State.Position.X != 5 || ordinaryAfter.State.Version != ordinary.State.Version+1 {
		t.Fatalf("wrong native post-state: entity=%+v companion=%+v", guardedAfter, ordinaryAfter)
	}
	if written, err := writer.CommitGuarded(ctx, rows, commands, now, time.Second); !errors.Is(err, ErrGuardedMotionReplay) || len(written) != 0 {
		t.Fatalf("retry did not resolve prior receipt without repeating motion: rows=%d err=%v", len(written), err)
	}
	for _, after := range []Record{guardedAfter, ordinaryAfter} {
		if current := storedRecord(t, store, after.Authority.Entity); current.Revision != after.Revision {
			t.Fatalf("retry advanced entity %d a second time", after.Authority.Entity)
		}
	}
	var receipts []JournalEntry
	_, err = store.ReplayJournal(ctx, 0, func(entry JournalEntry) error {
		receipts = append(receipts, entry)
		return nil
	})
	if err != nil || len(receipts) != 1 {
		t.Fatalf("native replay saw %d receipts: %v", len(receipts), err)
	}
	receipt := receipts[0]
	if receipt.Entity != guarded.Authority.Entity || receipt.ID != command.Key.ID || receipt.Outcome != Applied ||
		receipt.Revision != guardedAfter.Revision || receipt.Version != guarded.State.Version+1 ||
		receipt.ViewVersion != guarded.State.ViewVersion || receipt.Owner != guarded.Authority.Node ||
		receipt.Epoch != guarded.Authority.Epoch || receipt.Effect == nil ||
		receipt.Effect.Kind != entity.SetVelocity || receipt.Effect.Vector != command.Command.Vector {
		t.Fatalf("wrong native receipt: %+v", receipt)
	}
	t.Logf("dropped confirmed etcd answer at revision %d; two state rows and one independent receipt persisted", receipt.Revision)
}
