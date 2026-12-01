package etcdtransport

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

const wideMemoryCluster = 58

type wideMemoryFixture struct {
	*authoritykv.Memory
	exactKeys  []string
	lastChecks []authoritykv.Check
	lastWrites []authoritykv.Write
	loseNext   bool
	attempts   int
}

func (m *wideMemoryFixture) ListIdentifiedPrefix(ctx context.Context, prefix string, _ int) (authoritykv.IdentifiedSnapshot, error) {
	rows, revision, err := m.ListRevision(ctx, prefix)
	return authoritykv.IdentifiedSnapshot{Values: rows, Revision: revision, ClusterID: wideMemoryCluster}, err
}

func (m *wideMemoryFixture) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	m.exactKeys = slices.Clone(keys)
	snapshot, err := m.ListIdentifiedPrefix(ctx, "", 0)
	if err != nil {
		return authoritykv.IdentifiedSnapshot{}, err
	}
	snapshot.Values = selectWideExact(snapshot.Values, keys)
	snapshot.MemberID = 13
	return snapshot, nil
}

func selectWideExact(rows []authoritykv.Value, keys []string) []authoritykv.Value {
	all := make(map[string]authoritykv.Value, len(rows))
	for _, row := range rows {
		all[row.Key] = row
	}
	exact := make([]authoritykv.Value, 0, len(keys))
	for _, key := range keys {
		if row, found := all[key]; found {
			exact = append(exact, row)
		}
	}
	return exact
}

func (m *wideMemoryFixture) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (authoritykv.PrefixChangesSnapshot, error) {
	snapshot, err := m.ListIdentifiedPrefix(ctx, "", 0)
	if err != nil {
		return authoritykv.PrefixChangesSnapshot{}, err
	}
	changes := authoritykv.PrefixChangesSnapshot{Revision: snapshot.Revision, ClusterID: snapshot.ClusterID}
	for _, row := range snapshot.Values {
		if strings.HasPrefix(row.Key, prefix) {
			changes.Total++
			if row.Revision > after {
				changes.Changes = append(changes.Changes, row)
			}
		}
	}
	if len(changes.Changes) > limit {
		return authoritykv.PrefixChangesSnapshot{Revision: snapshot.Revision, ClusterID: snapshot.ClusterID}, authoritykv.ErrReadLimit
	}
	changes.Exact = selectWideExact(snapshot.Values, keys)
	return changes, nil
}

func (m *wideMemoryFixture) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	m.attempts++
	m.lastChecks = slices.Clone(checks)
	m.lastWrites = slices.Clone(writes)
	applied, revision, err := m.Memory.TransactRevision(ctx, checks, writes)
	if applied && m.loseNext {
		m.loseNext = false
		return false, 0, authoritykv.ErrResultUnknown
	}
	return applied, revision, err
}

func (m *wideMemoryFixture) TransactRevisionForCluster(ctx context.Context, cluster uint64, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	if cluster != wideMemoryCluster {
		return false, 0, authoritykv.ErrClusterChanged
	}
	return m.TransactRevision(ctx, checks, writes)
}

func TestWideGuardedTickFixture(t *testing.T) {
	ctx := context.Background()
	newArm := func(namespace string) (*wideTickArm, *wideMemoryFixture) {
		kv := &wideMemoryFixture{Memory: authoritykv.NewMemory()}
		return newWideArm(t, ctx, kv, namespace, "http://127.0.0.1:12379"), kv
	}
	first, firstKV := newArm("wide-fixture-first")
	second, _ := newArm("wide-fixture-second")
	var receipts []authority.JournalEntry
	for tick := 1; tick <= 3; tick++ {
		attempts := firstKV.attempts
		a, inputs := first.tick(t, ctx, tick, true, nil, nil)
		b, _ := second.tick(t, ctx, tick, true, nil, nil)
		checkWidePair(t, a, b)
		receipts = appendWideReceipts(receipts, a, inputs)
		if tick == 2 {
			old := receipts[0]
			current, replayed, err := first.store.ResolveCommand(ctx, old.Entity, authority.CommandKey{ID: old.ID, Digest: old.Digest})
			if !replayed || err != nil || current.State.Velocity == old.Effect.Vector {
				t.Fatalf("historical replay did not return the newer live state: replayed=%t err=%v", replayed, err)
			}
		}
		first.checkDurable(t, ctx, a, receipts)
		if firstKV.attempts != attempts+1 {
			t.Fatalf("more or fewer than one mutation per tick: %d", firstKV.attempts-attempts)
		}
		pages, err := firstKV.List(ctx, first.prefix+"motion-pages/v3-512/")
		if err != nil || len(pages) != wideCohorts {
			t.Fatalf("physical pages=%d err=%v", len(pages), err)
		}
		var pageWrites, pageChecks, guardChecks, receiptWrites, proofPages, proofGuards int
		const page = "/motion-pages/v3-512/"
		const baseGuard = "/motion-base-guards/v3-512/"
		for _, key := range firstKV.exactKeys {
			if strings.Contains(key, page) {
				proofPages++
			}
			if strings.Contains(key, baseGuard) {
				proofGuards++
			}
		}
		for _, check := range firstKV.lastChecks {
			if strings.Contains(check.Key, page) {
				pageChecks++
			}
			if strings.Contains(check.Key, baseGuard) {
				guardChecks++
			}
		}
		for _, write := range firstKV.lastWrites {
			if strings.Contains(write.Key, page) {
				pageWrites++
			}
			if strings.Contains(write.Key, "/receipts/") {
				receiptWrites++
			}
		}
		totalExact, totalChecks, totalWrites := len(firstKV.exactKeys), len(firstKV.lastChecks), len(firstKV.lastWrites)
		if pageWrites != wideCohorts || pageChecks != wideCohorts || guardChecks != wideCohorts ||
			proofPages != wideCohorts || proofGuards != wideCohorts || receiptWrites != wideInputs ||
			totalExact != 2*wideCohorts+4 || totalChecks != 2*wideCohorts+3+wideInputs || totalWrites != wideCohorts+3*wideInputs {
			t.Fatalf("shape page_writes=%d page_checks=%d guard_checks=%d proof_pages=%d proof_guards=%d receipts=%d exact=%d checks=%d writes=%d",
				pageWrites, pageChecks, guardChecks, proofPages, proofGuards, receiptWrites, totalExact, totalChecks, totalWrites)
		}
		t.Logf("tick=%d movers=%d pages=%d exact=%d checks=%d writes=%d receipts=%d", tick, len(a), pageWrites, totalExact, totalChecks, totalWrites, receiptWrites)
	}
	first.checkRejected(t, ctx, "motion-pages/v3-512/"+encodedPart(string(first.member.Node))+"/0", 4)
	first.checkRejected(t, ctx, "members/"+encodedPart(string(first.member.Node)), 5)
	first.checkRejected(t, ctx, "topology", 6)
}

func TestWideGuardedTickDoesNotReplayLostAck(t *testing.T) {
	ctx := context.Background()
	kv := &wideMemoryFixture{Memory: authoritykv.NewMemory()}
	arm := newWideArm(t, ctx, kv, "wide-fixture-lost-ack", "http://127.0.0.1:12379")
	sample := arm.sample(t, ctx, true)
	defer arm.scratch.Reset()
	attempts := kv.attempts
	inputs := wideTickCommands(sample.rows, 1)
	kv.loseNext = true
	rows, applied, err := sample.writer.TryCommitPageGuardedInputs(ctx, sample.rows, inputs, tickCutoff.Add(tickStep), tickStep, nil)
	if applied || len(rows) != 0 || !errors.Is(err, authoritykv.ErrResultUnknown) || kv.attempts != attempts+1 {
		t.Fatalf("ambiguous full batch: rows=%d applied=%t attempts=%d err=%v", len(rows), applied, kv.attempts-attempts, err)
	}
	for _, input := range inputs {
		row, found, err := arm.store.ResolveCommand(ctx, input.Command.Target, input.Key)
		if !found || err != nil || row.State.Velocity != input.Command.Vector {
			t.Fatalf("lost ACK receipt %s: found=%t err=%v", input.Key.ID, found, err)
		}
	}
}
