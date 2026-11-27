package authority

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type revisionHintTestKV struct {
	*fusedTickReads
	hints       [][]authoritykv.ExactRevisionHint
	limitHint   error
	mutateHint  func(*authoritykv.RevisionExactSnapshot)
	afterMotion func(bool, int64, error) (bool, int64, error)
}

func (k *revisionHintTestKV) ListWithRevisionHints(ctx context.Context, prefix string, limit int, hints []authoritykv.ExactRevisionHint) (authoritykv.RevisionExactSnapshot, error) {
	k.hints = append(k.hints, slices.Clone(hints))
	if k.limitHint != nil {
		return authoritykv.RevisionExactSnapshot{}, k.limitHint
	}
	keys := make([]string, len(hints))
	prior := make(map[string]int64, len(hints))
	for i, hint := range hints {
		keys[i] = hint.Key
		prior[hint.Key] = hint.Revision
	}
	markers, rows, revision, err := k.Memory.ListWithExact(ctx, prefix, limit, keys)
	if err != nil {
		return authoritykv.RevisionExactSnapshot{}, err
	}
	observed := make(map[string]int64, len(rows))
	for _, row := range rows {
		observed[row.Key] = row.Revision
	}
	used := true
	for _, hint := range hints {
		if observed[hint.Key] < hint.Revision {
			used = false
			break
		}
	}
	result := authoritykv.RevisionExactSnapshot{Prefix: markers, Rows: rows, Revision: revision, UsedHints: used}
	if used {
		result.Rows = nil
		for _, row := range rows {
			if row.Revision == prior[row.Key] {
				result.Unchanged = append(result.Unchanged, authoritykv.Check{Key: row.Key, Revision: row.Revision})
			} else {
				result.Rows = append(result.Rows, row)
			}
		}
	}
	if k.mutateHint != nil {
		k.mutateHint(&result)
	}
	return result, nil
}

func (k *revisionHintTestKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, revision, err := k.Memory.TransactRevision(ctx, checks, writes)
	if k.afterMotion != nil {
		after := k.afterMotion
		k.afterMotion = nil
		return after(ok, revision, err)
	}
	return ok, revision, err
}

func revisionHintFixture(t *testing.T, count int) (*Store, *WorkIndex, mesh.Identity, *revisionHintTestKV) {
	t.Helper()
	s, index, actor, base := tickWorkFixture(t, true)
	kv := &revisionHintTestKV{fusedTickReads: &fusedTickReads{recordedTickWorkReads: base}}
	s.kv = kv
	for range count {
		_, err := s.Create(context.Background(), actor, entity.Spec{
			Kind: "hot", Position: foundation.Vec2{X: 1}, Velocity: foundation.Vec2{X: 1},
			Components: map[string]entity.Component{"private": {Data: []byte{7}}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return s, index, actor, kv
}

func readRevisionHintTick(t *testing.T, index *WorkIndex, actor mesh.Identity) (WorkSnapshot, *MotionWriter, WorkTickSampleStats) {
	t.Helper()
	ctx := context.Background()
	work, proof, stats, err := index.ListForRevisionHintedFusedTick(ctx, actor, true)
	if err != nil || proof == nil {
		t.Fatalf("sample topology proof: %+v %v", stats, err)
	}
	topology, writer, err := proof.Topology(ctx, true)
	if err != nil || writer == nil || topology.Revision <= 0 || topology.Revision > work.Revision {
		t.Fatalf("writer not admitted by snapshot topology: %+v %v", topology, err)
	}
	return work, writer, stats
}

func TestRevisionHintedFusedTickReusesOnlyAcceptedMotionRows(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	s, index, actor, kv := revisionHintFixture(t, 2)
	first, writer, stats := readRevisionHintTick(t, index, actor)
	if stats.RevisionHintAttempted || index.motionHints.Load() != nil {
		t.Fatal("cold samples manufactured a writer acknowledgement")
	}
	rows, readback, err := writer.CommitWithReadback(ctx, first.Records, now, time.Second)
	if err != nil || readback || len(rows) != 2 {
		t.Fatal(rows, readback, err)
	}
	rows[0].State.Components["private"].Data[0] = 99
	ordinary, _, normalStats, err := index.ListForFusedTick(ctx, actor, true)
	if err != nil || normalStats.RevisionHintAttempted || !normalStats.FusionUsed || len(kv.hints) != 0 || len(ordinary.Records) != 2 {
		t.Fatalf("changed plain API: %+v %v", normalStats, err)
	}

	kv.exact, kv.point = nil, 0
	current, writer, stats := readRevisionHintTick(t, index, actor)
	if stats.RevisionHintCandidates != 2 || stats.RevisionHintVerified != 2 || !stats.RevisionHintAttempted ||
		stats.RevisionHintFallback || !stats.FusionUsed || stats.CanonicalRequests != 0 || len(kv.hints) != 1 || len(kv.exact)+kv.point != 0 {
		t.Fatalf("stable acknowledged rows did not use one fused read: %+v", stats)
	}
	if len(kv.hints[0]) != 4 || kv.hints[0][0].Revision != rows[0].Revision ||
		kv.hints[0][2] != (authoritykv.ExactRevisionHint{Key: s.memberKey(actor.Node)}) ||
		kv.hints[0][3] != (authoritykv.ExactRevisionHint{Key: s.topologyKey()}) {
		t.Fatalf("control keys were not refreshed with fresh inventory: %+v", kv.hints)
	}
	if row := current.Records[0]; row.State.Position.X != 2 || row.State.Components["private"].Data[0] != 7 ||
		row.Revision != rows[0].Revision || !writer.Accepts(row, now, time.Second) {
		t.Fatalf("cached acknowledgement aliased results or lost motion provenance: %+v", row)
	}

	before := current.Records[0]
	change := before.State
	if err := change.ApplyKinematics(entity.Command{Target: before.State.ID, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: 2}}); err != nil {
		t.Fatal(err)
	}
	next, err := s.Commit(ctx, actor, before, Update{State: change})
	if err != nil {
		t.Fatal(err)
	}
	current, _, stats = readRevisionHintTick(t, index, actor)
	if stats.RevisionHintVerified != 1 || stats.RevisionHintFallback || !stats.FusionUsed ||
		current.Records[0].Revision != next.Revision || current.Records[0].State.Velocity != change.Velocity {
		t.Fatalf("newer row failed to load from same conditional transaction: %+v %+v", stats, current.Records)
	}
}

func TestRevisionHintedFusedTickNeverMintsHintsFromUnknownOrReadback(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	for _, mode := range []string{"unknown", "zero", "invalid"} {
		t.Run(mode, func(t *testing.T) {
			_, index, actor, kv := revisionHintFixture(t, 1)
			first, writer, _ := readRevisionHintTick(t, index, actor)
			if _, err := writer.Commit(ctx, first.Records, now, time.Second); err != nil {
				t.Fatal(err)
			}
			current, writer, _ := readRevisionHintTick(t, index, actor)
			kv.afterMotion = func(ok bool, revision int64, err error) (bool, int64, error) {
				if !ok || err != nil || revision <= current.Revision {
					t.Fatal(ok, revision, err)
				}
				switch mode {
				case "unknown":
					return false, 0, authoritykv.ErrResultUnknown
				case "zero":
					return true, 0, nil
				default:
					return true, current.Revision, nil
				}
			}
			rows, readback, err := writer.CommitWithReadback(ctx, current.Records, now, time.Second)
			if mode == "zero" {
				if err != nil || !readback || len(rows) != 1 || rows[0].State.Position.X != 3 {
					t.Fatal(rows, readback, err)
				}
			} else if !errors.Is(err, authoritykv.ErrResultUnknown) || readback || rows != nil {
				t.Fatalf("ambiguous outcome was published: %+v %t %v", rows, readback, err)
			}
			if index.motionHints.Load() != nil {
				t.Fatal("unacknowledged motion kept revision hints")
			}
			current, _, stats := readRevisionHintTick(t, index, actor)
			if stats.RevisionHintAttempted || current.Records[0].State.Position.X != 3 {
				t.Fatalf("next sample did not read actual committed state: %+v", stats)
			}
		})
	}
}

func TestRevisionHintedFusedTickDowngradesAndRejectsMissingCanonical(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	for _, mode := range []string{"limit", "fall through", "coverage miss", "canonical absent", "forged witness", "regressed snapshot"} {
		t.Run(mode, func(t *testing.T) {
			s, index, actor, kv := revisionHintFixture(t, 1)
			first, writer, _ := readRevisionHintTick(t, index, actor)
			if _, err := writer.Commit(ctx, first.Records, now, time.Second); err != nil {
				t.Fatal(err)
			}
			key := s.recordKey(first.Records[0].State.ID)
			wantErr := false
			switch mode {
			case "limit":
				kv.limitHint = authoritykv.ErrReadLimit
			case "fall through":
				kv.mutateHint = func(result *authoritykv.RevisionExactSnapshot) {
					row, ok, err := kv.Memory.Get(ctx, key)
					if err != nil || !ok {
						t.Fatal(ok, err)
					}
					result.Rows = append(result.Rows, row)
					result.Unchanged = nil
					result.UsedHints = false
				}
			case "coverage miss":
				if _, err := s.Create(ctx, actor, entity.Spec{Kind: "new", Velocity: foundation.Vec2{X: 1}}); err != nil {
					t.Fatal(err)
				}
			case "canonical absent":
				// Inject inconsistent marker/canonical storage intentionally.
				if ok, err := kv.Memory.Transact(ctx, nil, []authoritykv.Write{{Key: key, Delete: true}}); err != nil || !ok {
					t.Fatal(ok, err)
				}
				wantErr = true
			case "forged witness":
				kv.mutateHint = func(result *authoritykv.RevisionExactSnapshot) { result.Unchanged[0].Revision-- }
				wantErr = true
			case "regressed snapshot":
				kv.mutateHint = func(result *authoritykv.RevisionExactSnapshot) { result.Revision = first.Revision }
				wantErr = true
			}
			work, proof, stats, err := index.ListForRevisionHintedFusedTick(ctx, actor, true)
			if wantErr {
				if !errors.Is(err, ErrWorkIndexSchema) || proof != nil || stats.RevisionHintVerified != 0 || len(work.Indexed) != 0 {
					t.Fatalf("corrupt revision evidence did not fail closed: %+v %v", stats, err)
				}
				return
			}
			if err != nil || proof == nil || !stats.RevisionHintAttempted || stats.RevisionHintCandidates != 1 ||
				stats.RevisionHintVerified != 0 || (mode == "coverage miss" && !stats.FusionMiss) ||
				(mode != "coverage miss" && !stats.RevisionHintFallback) {
				t.Fatalf("sample did not safely downgrade: %+v %v", stats, err)
			}
		})
	}
}

func TestRevisionHintedFusedTickRetainsOnlyLatestBatchAndIncarnation(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	s, index, actor, kv := revisionHintFixture(t, 3)
	first, writer, _ := readRevisionHintTick(t, index, actor)
	if _, err := writer.Commit(ctx, first.Records[:2], now, time.Second); err != nil {
		t.Fatal(err)
	}
	latest, err := writer.Commit(ctx, first.Records[2:], now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cache := index.motionHints.Load()
	if cache == nil || len(cache.rows) != 1 || cache.revision != latest[0].Revision ||
		cache.rows[s.recordKey(latest[0].State.ID)].record.Revision != cache.revision {
		t.Fatal("cache retained more than the latest acknowledged cohort")
	}
	_, _, stats := readRevisionHintTick(t, index, actor)
	if stats.RevisionHintCandidates != 1 || stats.RevisionHintVerified != 1 {
		t.Fatalf("did not retain exact cohort: %+v", stats)
	}
	newMember := testMember(actor.Node, "cell", "replacement")
	if err := s.Attach(ctx, newMember); err != nil {
		t.Fatal(err)
	}
	current, replacement, stats := readRevisionHintTick(t, index, memberIdentity(newMember))
	if stats.RevisionHintAttempted || len(kv.hints) != 1 || replacement.Accepts(current.Records[2], now, time.Second) {
		t.Fatalf("old incarnation's cache admitted motion: %+v", stats)
	}
}

func TestRevisionHintedFusedTickRespectsSourceMembershipAfterHandoff(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	base := &recordedTickWorkReads{Memory: authoritykv.NewMemory()}
	kv := &revisionHintTestKV{fusedTickReads: &fusedTickReads{recordedTickWorkReads: base}}
	s, err := New(kv, "hinted-handoff")
	if err != nil {
		t.Fatal(err)
	}
	sourceIndex, err := s.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	targetIndex, err := s.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "prior-owner"), testMember("two", "east", "next-owner")
	for _, member := range []mesh.Member{west, east} {
		if err := s.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	topology, err := s.EnsureTopology(ctx, topologyBounds, topologyAssignments(10, west.Node))
	if err != nil {
		t.Fatal(err)
	}
	source, target := memberIdentity(west), memberIdentity(east)
	initial, err := s.Create(ctx, source, entity.Spec{Kind: "handoff", Position: foundation.Vec2{X: 8}, Velocity: foundation.Vec2{X: 1},
		Components: map[string]entity.Component{"private": {Data: []byte{7}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	first, writer, _ := readRevisionHintTick(t, sourceIndex, source)
	moved, err := writer.Commit(ctx, first.Records, now, time.Second)
	if err != nil || len(moved) != 1 || moved[0].State.Position.X != 9 {
		t.Fatal(moved, err)
	}
	refs := []HandoffRef{{Entity: initial.State.ID, ID: "hint-handoff"}}
	cohort, err := s.BeginTickHandoffBatch(ctx, source, TickHandoffBatch{
		TargetNode: target.Node, TargetCell: east.Cell, GeometryVersion: topology.EffectiveGeometryVersion(),
		Cutoff: now, Step: time.Second, TargetCommit: true, Moves: refs,
	})
	if err != nil || cohort.Revision <= 0 {
		t.Fatal(cohort, err)
	}
	if err := s.FinalizeTickHandoffBatch(ctx, target, source, refs, cohort.Revision); err != nil {
		t.Fatal(err)
	}
	deserted, _, stats := readRevisionHintTick(t, sourceIndex, source)
	if !stats.RevisionHintAttempted || stats.RevisionHintVerified != 0 || !stats.FusionUsed ||
		len(deserted.Indexed) != 0 || len(deserted.Records) != 0 {
		t.Fatalf("remote authority survived the source membership horizon: %+v %+v", deserted, stats)
	}
	arrival, targetWriter, stats := readRevisionHintTick(t, targetIndex, target)
	if stats.RevisionHintAttempted || len(arrival.Records) != 1 || arrival.Records[0].Authority.Epoch != initial.Authority.Epoch+1 ||
		arrival.Records[0].Fencing == initial.Fencing || arrival.Records[0].State.Position.X != 10 {
		t.Fatalf("target did not see current handed-off state: %+v %+v", arrival, stats)
	}
	if _, err := targetWriter.Commit(ctx, arrival.Records, now, time.Second); err != nil {
		t.Fatal(err)
	}
	verified, targetWriter, stats := readRevisionHintTick(t, targetIndex, target)
	if stats.RevisionHintVerified != 1 || verified.Records[0].Migration == nil {
		t.Fatalf("target motion never reused the recorded handoff: %+v", stats)
	}
	verified.Records[0].Migration.Destination.Components["private"].Data[0] = 99
	written, err := targetWriter.Commit(ctx, verified.Records, now, time.Second)
	if err != nil || written[0].Migration.Destination.Components["private"].Data[0] != 7 {
		t.Fatalf("result copied caller changes into terminal handoff: %+v %v", written, err)
	}
}

func TestRevisionHintedWorkSnapshotDoesNotAliasCanonicalMotionRecord(t *testing.T) {
	ctx, now := context.Background(), time.Unix(100, 0)
	for _, tc := range []struct {
		name    string
		step    time.Duration
		accepts bool
	}{
		{name: "moving", step: time.Second, accepts: true},
		{name: "stopped at world edge", step: 10 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, index, actor, _ := revisionHintFixture(t, 1)
			first, writer, _ := readRevisionHintTick(t, index, actor)
			written, err := writer.Commit(ctx, first.Records, now, tc.step)
			if err != nil {
				t.Fatal(err)
			}
			work, writer, stats := readRevisionHintTick(t, index, actor)
			if stats.RevisionHintVerified != 1 || work.Records[0].Revision != written[0].Revision {
				t.Fatalf("no acknowledged row reused: %+v", stats)
			}
			work.Records[0].State.Components["private"].Data[0] = 99
			work.Records[0].State.Components["external"] = entity.Component{Data: []byte{42}}
			if accepts := writer.Accepts(work.Records[0], now, time.Second); accepts != tc.accepts {
				t.Fatalf("unexpected eligibility for another motion step: %v", accepts)
			}
			if tc.accepts {
				advanced, err := writer.Commit(ctx, work.Records, now, time.Second)
				if err != nil || len(advanced) != 1 {
					t.Fatal(advanced, err)
				}
			}
			latest, _, _ := readRevisionHintTick(t, index, actor)
			stored, err := s.Get(ctx, written[0].State.ID)
			if err != nil {
				t.Fatal(err)
			}
			got := latest.Records[0]
			if got.Revision != stored.Revision || got.State.Position != stored.State.Position ||
				got.State.Velocity != stored.State.Velocity || got.State.Version != stored.State.Version ||
				len(got.State.Components) != 1 || got.State.Components["private"].Data[0] != 7 ||
				len(stored.State.Components) != 1 || stored.State.Components["private"].Data[0] != 7 {
				t.Fatalf("exported data changed cached or persisted authority: projected=%+v stored=%+v", got, stored)
			}
		})
	}
}
