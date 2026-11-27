package authority

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func FuzzHandoffHistory(f *testing.F) {
	f.Add([]byte{0, 1, 1, 1, 1, 129, 1, 3, 3, 0, 1, 1, 1, 1, 1, 1})
	f.Add([]byte{3, 0, 4, 2, 1, 1, 1, 13, 7, 3, 3, 0, 1, 1, 1, 1, 129})
	f.Add([]byte{0, 1, 1, 1, 1, 1, 5, 0, 1, 1, 1, 1, 1, 5})
	f.Fuzz(func(t *testing.T, data []byte) {
		ctx := context.Background()
		kv := &handoffKV{Memory: authoritykv.NewMemory()}
		s, west, east := setup(t, kv)
		current := createTestEntity(t, s, west)
		id := current.Authority.Entity
		bounds := foundation.Bounds{Min: foundation.Vec2{X: -100, Y: -100}, Max: foundation.Vec2{X: 100, Y: 100}}
		members := [2]mesh.Identity{west, east}
		cells := [2]foundation.CellID{"west", "east"}
		partitions := []mesh.Assignment{
			{Node: west.Node, Cell: cells[0], Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{X: 10, Y: 100}}},
			{Node: east.Node, Cell: cells[1], Bounds: foundation.Bounds{Min: foundation.Vec2{X: 10, Y: -100}, Max: bounds.Max}},
		}
		if _, err := s.EnsureTopology(ctx, bounds, partitions); err != nil {
			t.Fatal(err)
		}

		var command CommandKey
		var request Migration
		var initiated Record
		settled := make(map[string]foundation.Epoch)
		fences := map[string]struct{}{current.Fencing: {}}
		for i, op := range data[:min(len(data), 96)] {
			previous := current
			owner := identity(previous.Authority)
			source, target := 0, 1
			if owner.Node == east.Node {
				source, target = 1, 0
			}
			var err error
			switch op % 8 {
			case 0:
				key := commandKey(fmt.Sprintf("migrate-%d", i), "world transition")
				destination := moving(previous.State, 1)
				if target == 1 {
					destination.Position.X = 12
				}
				request = Migration{ID: key.ID, Target: members[target], TargetCell: cells[target],
					GeometryVersion: 1, Destination: destination, Timers: previous.Timers, Key: &key}
				initiated = previous
				_, err = s.Begin(ctx, owner, previous, request)
			case 1:
				if m := previous.Migration; m != nil {
					next, caller := handoffNext(m)
					if op&128 != 0 {
						kv.after = func(ok bool, revision int64, err error) (bool, int64, error) {
							if err == nil && ok {
								return false, 0, authoritykv.ErrResultUnknown
							}
							return ok, revision, err
						}
					}
					_, err = s.AdvanceFrom(ctx, caller, previous, next)
					kv.after = nil
				}
			case 2:
				if m := previous.Migration; m != nil {
					all := [...]Stage{Frozen, Transferring, TargetReady, Committing, Recovering, Committed, Forwarding, Aborted}
					caller := members[int(op>>6)&1]
					_, err = s.Advance(ctx, caller, id, m.ID, all[int(op>>3)&7])
				}
			case 3:
				command = commandKey(fmt.Sprintf("interact-%d", op>>3), "one settlement")
				position := previous.State.Position
				position.Y++
				effect := entity.Command{Kind: entity.Move, Target: id, Vector: position}
				state, restoreErr := entity.Restore(previous.State)
				if restoreErr != nil {
					t.Fatal(restoreErr)
				}
				if applyErr := state.Apply(effect); applyErr != nil {
					t.Fatal(applyErr)
				}
				_, err = s.Commit(ctx, owner, previous, Update{State: state.Snapshot(), Timers: previous.Timers,
					Key: &command, Effect: &effect, Outcome: Applied})
			case 4:
				if request.ID != "" {
					_, err = s.Begin(ctx, identity(initiated.Authority), initiated, request)
				}
			case 5:
				replaced := int(op>>3) & 1
				member := testMember(members[replaced].Node, cells[replaced], fmt.Sprintf("restart-%d", i))
				if err := s.Attach(ctx, member); err != nil {
					t.Fatal(err)
				}
				members[replaced] = memberIdentity(member)
				if source == replaced {
					_, err = s.Recover(ctx, members[replaced], id)
				}
			case 6:
				_, err = s.Commit(ctx, members[target], previous, Update{State: previous.State, Timers: previous.Timers})
				if !errors.Is(err, ErrFenced) {
					t.Fatalf("non-owner wrote or escaped fencing at step %d: %v", i, err)
				}
			case 7:
				if m := previous.Migration; m != nil {
					_, err = s.Advance(ctx, m.Source, id, m.ID, Aborted)
				}
			}
			if err != nil && !errors.Is(err, ErrConflict) && !errors.Is(err, ErrFenced) &&
				!errors.Is(err, ErrFrozen) && !errors.Is(err, authoritykv.ErrResultUnknown) {
				t.Fatalf("unexpected result at step %d, action %d: %v", i, op, err)
			}
			current, err = s.Get(ctx, id)
			if err != nil {
				t.Fatal(err)
			}

			nextOwner := identity(current.Authority)
			if nextOwner == owner {
				if current.Authority != previous.Authority || current.Fencing != previous.Fencing {
					t.Fatalf("authority changed under the same writer at step %d", i)
				}
			} else {
				_, reused := fences[current.Fencing]
				if current.Authority.Epoch != previous.Authority.Epoch+1 || reused {
					t.Fatalf("authority fence regressed at step %d: epoch %d to %d", i, previous.Authority.Epoch, current.Authority.Epoch)
				}
				fences[current.Fencing] = struct{}{}
				if _, err := s.Commit(ctx, owner, previous, Update{State: current.State, Timers: current.Timers}); !errors.Is(err, ErrFenced) {
					t.Fatalf("old authority not fenced at step %d: %v", i, err)
				}
				if nextOwner.Node != owner.Node {
					m := current.Migration
					if m == nil || m.Stage != Committed || m.Key == nil || m.Target != nextOwner {
						t.Fatalf("owner Node changed without a committed handoff at step %d", i)
					}
					recordSettlement(t, settled, *m.Key, current)
				}
			}
			if current.Revision < previous.Revision || current.State.Version < previous.State.Version ||
				current.State.ViewVersion < previous.State.ViewVersion || current.Authority.Entity != id {
				t.Fatalf("record identity or version regressed at step %d", i)
			}
			if inProgress(current.Migration) {
				_, err := s.Commit(ctx, nextOwner, current, Update{State: current.State, Timers: current.Timers})
				if !errors.Is(err, ErrFrozen) {
					t.Fatalf("active handoff accepted a mutation at step %d: %v", i, err)
				}
			}
			if op%8 == 3 && current.State.Version > previous.State.Version {
				recordSettlement(t, settled, command, current)
			}
		}

		entries := make(map[string]foundation.Epoch, len(settled))
		_, err := s.ReplayJournal(ctx, 0, func(entry JournalEntry) error {
			if _, duplicate := entries[entry.ID]; duplicate || entry.Entity != id || entry.Epoch != settled[entry.ID] {
				t.Fatalf("unexpected settlement: %+v", entry)
			}
			entries[entry.ID] = entry.Epoch
			return nil
		})
		if err != nil || len(entries) != len(settled) {
			t.Fatalf("journal has %d settlements, expected %d: %v", len(entries), len(settled), err)
		}
	})
}

func recordSettlement(t *testing.T, settled map[string]foundation.Epoch, key CommandKey, current Record) {
	t.Helper()
	if _, duplicate := settled[key.ID]; duplicate {
		t.Fatalf("duplicate state change for %q", key.ID)
	}
	settled[key.ID] = current.Authority.Epoch
}

func handoffNext(m *Migration) (Stage, mesh.Identity) {
	switch m.Stage {
	case Preparing:
		return Frozen, m.Source
	case Frozen:
		return Transferring, m.Source
	case Transferring:
		return TargetReady, m.Target
	case TargetReady:
		return Committing, m.Source
	case Committing, Recovering:
		return Committed, m.Target
	case Committed:
		return Forwarding, m.Target
	default:
		return m.Stage, m.Source
	}
}
