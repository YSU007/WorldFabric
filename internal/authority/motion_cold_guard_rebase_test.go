package authority

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type coldRebaseBackend struct {
	*rosterAckTestBackend
	onRead      func(authoritykv.IdentifiedSnapshot) authoritykv.IdentifiedSnapshot
	beforeWrite func()
	afterWrite  func(int64) int64
}

func (b *coldRebaseBackend) GetManyWithIdentity(ctx context.Context, keys []string) (authoritykv.IdentifiedSnapshot, error) {
	snapshot, err := b.rosterAckTestBackend.GetManyWithIdentity(ctx, keys)
	if err == nil && b.onRead != nil {
		snapshot = b.onRead(snapshot)
	}
	return snapshot, err
}

func (b *coldRebaseBackend) TransactRevisionForCluster(ctx context.Context, cluster uint64, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	if b.beforeWrite != nil {
		b.beforeWrite()
	}
	ok, revision, err := b.rosterAckTestBackend.TransactRevisionForCluster(ctx, cluster, checks, writes)
	if ok && err == nil && b.afterWrite != nil {
		revision = b.afterWrite(revision)
	}
	return ok, revision, err
}

func coldRebaseFixture(t *testing.T) (*Store, *WorkIndex, *coldRebaseBackend, mesh.Identity) {
	t.Helper()
	b := &coldRebaseBackend{rosterAckTestBackend: &rosterAckTestBackend{rosterStampTestBackend: &rosterStampTestBackend{
		stickyDeltaTestBackend: &stickyDeltaTestBackend{Memory: authoritykv.NewMemory()},
	}}}
	store, index, actor, _ := openRosterStampFixture(t, b)
	index.EnableRosterWriteAcknowledgements()
	return store, index, b, actor
}

func TestColdGuardRebaseKeepsConfirmedSiblings(t *testing.T) {
	for _, afterStop := range []bool{false, true} {
		t.Run(fmt.Sprintf("after-stop=%t", afterStop), func(t *testing.T) {
			ctx := context.Background()
			s, index, backend, actor := coldRebaseFixture(t)
			mover := createMover(t, s, actor, 2)
			_, first := createColdVelocityUnit(t, s, actor)
			_, second := createColdVelocityUnit(t, s, actor)
			var stop, stopped Record
			if afterStop {
				stop = stoppingRosterRow(t, s, actor)
			}
			if _, err := s.RaiseEntityIDFloor(ctx, WideMotionPageWidth); err != nil {
				t.Fatal(err)
			}
			other := createMover(t, s, actor, 2)
			work, proof, writer := rosterAckSample(t, index, actor)
			top := writer.TopologyRevision()
			if !afterStop {
				writer = nil
			} else {
				index := slices.Index(work.Indexed, stop.Authority.Entity)
				rows, applied, err := writer.TryCommitPageGuarded(ctx, work.Records[index:index+1], time.Now(), time.Second, nil)
				if err != nil || !applied || len(rows) != 1 || rows[0].State.Velocity != (foundation.Vec2{}) {
					t.Fatalf("guarded stop failed: applied=%t %v", applied, err)
				}
				stopped = rows[0]
			}
			prior := index.cached.Load()
			moverID, otherID := mover.Authority.Entity, other.Authority.Entity
			moverBase, otherBase := prior.compactGuardBases.rows[moverID], prior.compactGuardBases.rows[otherID]
			if moverBase.guard == 0 || otherBase.guard == 0 {
				t.Fatal("missing sampled sibling proofs")
			}
			started, applied, err := proof.TryCommitColdVelocitiesWithGuardRebase(ctx, writer, actor, "west", top,
				[]MotionVelocityInput{first, second})
			if err != nil || !applied || len(started) != 2 || started[0].Revision != started[1].Revision {
				t.Fatalf("confirmed cold input: rows=%+v applied=%t %v", started, applied, err)
			}
			check := authoritykv.Check{Key: s.motionPages.baseGuardKey(actor.Node, moverID), Revision: moverBase.guard}
			matches := 0
			for _, observed := range backend.checks {
				if observed == check {
					matches++
				}
			}
			if matches != 1 {
				t.Fatalf("wanted exactly one old guard compare, got %d: %+v", matches, backend.checks)
			}
			revision := started[0].Revision
			next := index.cached.Load()
			entries := next.compactGuardBases.rows
			if next == prior || entries[moverID].guard != revision || !entries[moverID].rebased ||
				entries[moverID].record.Revision != moverBase.record.Revision || entries[otherID].guard != otherBase.guard ||
				entries[first.Command.Target].record.Revision != revision || entries[second.Command.Target].record.Revision != revision ||
				prior.compactGuardBases.rows[moverID].guard != moverBase.guard {
				t.Fatalf("cold rebase touched another cohort, changed the sibling base, or skipped a confirmed base")
			}
			if afterStop {
				entry := entries[stop.Authority.Entity]
				priorStop := prior.compactGuardBases.rows[stop.Authority.Entity]
				if !entry.stopped || entry.guard != revision || entry.record.Revision != stopped.Revision ||
					priorStop.guard != stopped.Revision {
					t.Fatalf("cold rebase must advance the Stop guard without modifying its base revision: %+v", entry)
				}
			}
			proof.PublishRosterAcknowledgements(writer)
			if index.cached.Load().revision != revision || index.stickyMarkers.Load().revision != revision {
				t.Fatal("rebase did not publish the matching acknowledged roster/cache")
			}
			checked, _, stats := readRosterCache(t, index, actor)
			var wantStops int
			if afterStop {
				wantStops = 1
				index := slices.Index(checked.Indexed, stop.Authority.Entity)
				if index < 0 {
					t.Fatal("confirmed Stop disappeared from the same-page snapshot")
				}
				actual := checked.Records[index]
				if actual.Authority != stopped.Authority || actual.Fencing != stopped.Fencing ||
					actual.Revision != stopped.Revision || actual.State.Velocity != (foundation.Vec2{}) {
					t.Fatalf("confirmed Stop was replaced by the later cold revision: %+v", actual)
				}
			}
			if stats.CompactGuardReuseRebasedRows != 3 || stats.CompactGuardReuseStoppedRows != wantStops ||
				stats.CompactGuardReuseFullSamples != 1 || stats.CanonicalRequests != 0 ||
				checked.Records[slices.Index(checked.Indexed, moverID)].State.Position != mover.State.Position {
				t.Fatalf("fresh proof did not reuse only the confirmed same-page rows: %+v", stats)
			}
			for _, committed := range started {
				index := slices.Index(checked.Indexed, committed.Authority.Entity)
				if index < 0 || checked.Records[index].Revision != revision ||
					checked.Records[index].State.Velocity != committed.State.Velocity {
					t.Fatalf("fresh proof lost a confirmed cold input: %+v", committed.Authority)
				}
			}
		})
	}
}

func TestColdGuardRebaseFencesUnprovedWrites(t *testing.T) {
	for _, mode := range []string{"guard-conflict", "different-cache", "read-cluster", "lost-ack", "ack-cluster", "old-read", "old-ack"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			s, index, backend, actor := coldRebaseFixture(t)
			mover := createMover(t, s, actor, 2)
			start, input := createColdVelocityUnit(t, s, actor)
			_, proof, writer := rosterAckSample(t, index, actor)
			old := index.cached.Load()
			oldMarkers := index.stickyMarkers.Load()
			id := mover.Authority.Entity
			guard := s.motionPages.baseGuardKey(actor.Node, id)
			oldGuard := old.compactGuardBases.rows[id].guard
			plain, cluster := backend.plainWrites, backend.clusterWrites
			switch mode {
			case "guard-conflict":
				backend.beforeWrite = func() {
					ok, _, err := backend.Memory.TransactRevision(ctx, nil, []authoritykv.Write{{Key: guard, Data: []byte{1}}})
					if !ok || err != nil {
						t.Fatalf("could not simulate a concurrent guard advance: %t, %v", ok, err)
					}
				}
			case "different-cache":
				backend.afterWrite = func(revision int64) int64 {
					replacement := *old // Replacement uses the same numeric revision.
					index.cached.Store(&replacement)
					return revision
				}
			case "read-cluster":
				backend.onRead = func(snapshot authoritykv.IdentifiedSnapshot) authoritykv.IdentifiedSnapshot {
					snapshot.ClusterID++
					return snapshot
				}
			case "lost-ack":
				backend.afterCommit = authoritykv.ErrResultUnknown
			case "ack-cluster":
				backend.afterCommit = authoritykv.ErrClusterChanged
			case "old-read":
				backend.onRead = func(snapshot authoritykv.IdentifiedSnapshot) authoritykv.IdentifiedSnapshot {
					snapshot.Revision = old.revision - 1
					return snapshot
				}
			case "old-ack":
				// Move the exact read ahead of the original guard and stamp
				// checks without changing any compared keys.
				ok, advanced, err := backend.Memory.TransactRevision(ctx, nil,
					[]authoritykv.Write{{Key: "unrelated", Data: []byte{1}}})
				if !ok || err != nil || advanced <= old.revision {
					t.Fatalf("could not advance exact read floor: %t/%d/%v", ok, advanced, err)
				}
				backend.afterWrite = func(_ int64) int64 { return advanced }
			}
			updated, ok, err := proof.TryCommitColdVelocitiesWithGuardRebase(ctx, writer, actor, "west", writer.TopologyRevision(),
				[]MotionVelocityInput{input})
			committed := mode == "guard-conflict" || mode == "different-cache"
			switch mode {
			case "read-cluster":
				if !errors.Is(err, authoritykv.ErrClusterChanged) || backend.clusterWrites != cluster {
					t.Fatalf("read crossed a cluster without failing before write: %v", err)
				}
			case "old-read":
				if !errors.Is(err, ErrWorkIndexSchema) || backend.clusterWrites != cluster {
					t.Fatalf("old snapshot admitted a transaction: %v", err)
				}
			default:
				if backend.clusterWrites != cluster+1 || !slices.Contains(backend.checks, authoritykv.Check{Key: guard, Revision: oldGuard}) ||
					errors.Is(err, authoritykv.ErrResultUnknown) == committed || (err == nil) != committed ||
					(mode == "ack-cluster" && !errors.Is(err, authoritykv.ErrClusterChanged)) {
					t.Fatalf("unsafe or missing guarded CAS: committed=%t checks=%+v err=%v", ok, backend.checks, err)
				}
			}
			plainExpected := plain
			if mode == "guard-conflict" {
				plainExpected++
			}
			if ok != committed || (len(updated) == 1) != committed || backend.plainWrites != plainExpected {
				t.Fatalf("cold write was replayed or lost an ordinary known fallback: applied=%t rows=%d plain=%d err=%v", ok, len(updated), backend.plainWrites, err)
			}
			proof.PublishRosterAcknowledgements(writer)
			current := index.cached.Load()
			if current.compactGuardBases.rows[id].guard != oldGuard || index.stickyMarkers.Load() != oldMarkers ||
				(mode == "different-cache" && current == old) {
				t.Fatal("an unproved or superseded ACK advanced a cache")
			}
			receipt, found, err := s.ResolveCommand(ctx, start.Authority.Entity, input.Key)
			wantReceipt := mode != "read-cluster" && mode != "old-read"
			if err != nil || found != wantReceipt || (found &&
				(receipt.State.Version != start.State.Version+1 || receipt.State.Position != start.State.Position)) {
				t.Fatalf("receipt after %s: %+v found=%t err=%v", mode, receipt, found, err)
			}
		})
	}
}

func TestColdGuardRebaseRespectsPhysicalCompareBudget(t *testing.T) {
	for _, groups := range []int{22, 23} {
		t.Run(fmt.Sprint(groups), func(t *testing.T) {
			ctx := context.Background()
			s, index, backend, actor := coldRebaseFixture(t)
			var inputs []MotionVelocityInput
			for i := range groups {
				if _, err := s.RaiseEntityIDFloor(ctx, foundation.EntityID(i*WideMotionPageWidth)); err != nil {
					t.Fatal(err)
				}
				createMover(t, s, actor, 2)
				count := 1
				if i == 0 {
					count += mesh.WideTickVelocityLimit - groups
				}
				for range count {
					_, input := createColdVelocityUnit(t, s, actor)
					inputs = append(inputs, input)
				}
			}
			_, proof, writer := rosterAckSample(t, index, actor)
			prior := index.cached.Load()
			plain, cluster := backend.plainWrites, backend.clusterWrites
			_, ok, err := proof.TryCommitColdVelocitiesWithGuardRebase(ctx, writer, actor, "west", writer.TopologyRevision(), inputs)
			wantChecks, wantGuards := 4+2*len(inputs)+groups, 0
			if groups == 22 {
				wantChecks += groups
				wantGuards = groups
			}
			guards := 0
			for _, check := range backend.checks {
				if strings.HasPrefix(check.Key, s.motionPages.baseGuardPrefix) {
					guards++
				}
			}
			if !ok || err != nil || len(backend.checks) != wantChecks || guards != wantGuards ||
				len(backend.lastWrites) > maxMotionOperationsPerList || backend.plainWrites != plain ||
				backend.clusterWrites != cluster+1 || (index.cached.Load() != prior) != (wantGuards > 0) {
				t.Fatalf("budget used checks=%d guards=%d writes=%d applied=%t err=%v", len(backend.checks), guards, len(backend.lastWrites), ok, err)
			}
		})
	}
}

func TestColdGuardRebaseSkipsOnlyOptionalFenceAtByteLimit(t *testing.T) {
	ctx := context.Background()
	s, index, backend, actor := coldRebaseFixture(t)
	mover := createMover(t, s, actor, 2)
	_, proof, writer := rosterAckSample(t, index, actor)
	sample := &writer.compactGuardSample
	entry := sample.cache.compactGuardBases.rows[mover.Authority.Entity]
	guard := authoritykv.Check{Key: s.motionPages.baseGuardKey(actor.Node, mover.Authority.Entity), Revision: entry.guard}
	stamp := s.workRosterStampKey(actor.Node)
	writes := []authoritykv.Write{
		{Key: s.workKey(actor.Node, mover.Authority.Entity), Data: workIndexV1},
		{Key: guard.Key, Data: []byte{1}},
		{Key: s.prefix + "byte-budget-fixture"},
	}
	// Count both stamp usages and the placement fence. The ordinary
	// transaction still fits with one byte less than the optional check.
	used := len(s.placementWriteFence.Key) + 2*len(stamp) + 1
	for _, write := range writes {
		used += len(write.Key) + len(write.Data)
	}
	writes[2].Data = make([]byte, maxMotionBytes-used-len(guard.Key)+1)
	rebase := &coldVelocityGuardRebase{sample: sample, observed: sample.cache.revision,
		guards: map[uint64]authoritykv.Check{s.motionPages.pageGroup(mover.Authority.Entity): guard}}
	plain, clustered := backend.plainWrites, backend.clusterWrites
	prior := index.cached.Load()
	if _, applied, err := s.commitColdVelocityTransaction(ctx, nil, writes, []Record{mover}, proof.rosterAck, rebase, false); err != nil || !applied ||
		backend.plainWrites != plain || backend.clusterWrites != clustered+1 || slices.Contains(backend.checks, guard) ||
		index.cached.Load() != prior {
		t.Fatalf("optional compare over budget changed the ordinary stamp commit: applied=%t checks=%v err=%v",
			applied, backend.checks, err)
	}
}
