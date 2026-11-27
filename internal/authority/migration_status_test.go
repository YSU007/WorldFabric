package authority

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"

	"distributed_world_engine/internal/authoritykv"
)

func TestInspectMigrationRetainsBatchCommitAfterLostAcknowledgement(t *testing.T) {
	ctx := context.Background()
	kv := &handoffKV{Memory: authoritykv.NewMemory()}
	s, source, target := setupTopology(t, kv)
	refs, originals := startPhaseBatch(t, s, source, target, 2)
	for _, stage := range []Stage{Frozen, Transferring, TargetReady} {
		actor := source
		if stage == TargetReady {
			actor = target
		}
		if _, err := s.AdvanceBatch(ctx, actor, source, target, refs, stage); err != nil {
			t.Fatal(err)
		}
	}
	for _, ref := range refs {
		wantMigrationEvidence(t, s, ref, TargetReady, "canonical_record")
	}
	kv.after = func(ok bool, revision int64, err error) (bool, int64, error) {
		if !ok || revision <= 0 || err != nil {
			t.Fatalf("expected a successful commit before losing its response: %t %d %v", ok, revision, err)
		}
		return false, 0, authoritykv.ErrResultUnknown
	}
	if _, err := s.AdvanceBatch(ctx, source, source, target, refs, Committed); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("got %v for lost commit acknowledgement", err)
	}
	for i, ref := range refs {
		current := storedRecord(t, s, ref.Entity)
		committed := wantMigrationEvidence(t, s, ref, Committed, "terminal_stamp")
		raw, present, err := kv.Memory.Get(ctx, s.migrationKey(ref.Entity, ref.ID))
		if err != nil || !present || bytes.Contains(raw.Data, []byte(originals[i].Fencing)) ||
			bytes.Contains(raw.Data, []byte(current.Fencing)) {
			t.Fatalf("invalid stored evidence: %+v, %v, %v", raw, present, err)
		}
		if committed.Revision != current.Revision || committed.Metadata.Source != source || committed.Metadata.Target != target ||
			committed.Metadata.SourceEpoch != originals[i].Authority.Epoch || committed.Metadata.TargetEpoch != current.Authority.Epoch ||
			committed.Metadata.DestinationVersion != current.State.Version || committed.Metadata.GeometryVersion != 1 {
			t.Fatalf("outcome did not match the authority CAS: %+v, %+v", committed, current)
		}
		startReturn := Migration{ID: "return", Target: source, TargetCell: "west", GeometryVersion: 1, Destination: moving(current.State, 2)}
		if _, err := s.Begin(ctx, target, current, startReturn); err != nil {
			t.Fatal(err)
		}
		returnRef := HandoffRef{Entity: ref.Entity, ID: startReturn.ID}
		wantMigrationEvidence(t, s, returnRef, Preparing, "canonical_record")
		if got := wantMigrationEvidence(t, s, ref, Committed, "terminal_stamp"); !reflect.DeepEqual(committed, got) {
			t.Fatalf("historical outcome changed on next migration: %+v, %+v", committed, got)
		}
		aborted := advance(t, s, target, ref.Entity, startReturn.ID, Aborted)
		outcome := wantMigrationEvidence(t, s, returnRef, Aborted, "terminal_stamp")
		if aborted.Authority != current.Authority || outcome.Revision != aborted.Revision {
			t.Fatalf("abort outcome does not match its unchanged authority: %+v, %+v", outcome, aborted)
		}
	}
}

func TestInspectMigrationReportsOnlyKnownEvidenceForLegacyStamp(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, source, target := setupTopology(t, kv)
	current := createAt(t, s, source, 2)
	id := current.Authority.Entity
	if _, err := s.InspectMigration(ctx, id, "never-used"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown migration returned %v", err)
	}
	req := transfer(current, target, "legacy")
	if _, err := s.Begin(ctx, source, current, req); err != nil {
		t.Fatal(err)
	}
	current = advance(t, s, source, id, req.ID, Aborted)
	key := s.migrationKey(id, req.ID)
	if ok, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: key, Data: usedMigrationStamp}}); !ok || err != nil {
		t.Fatalf("write legacy fixture: %t, %v", ok, err)
	}
	ref := HandoffRef{Entity: id, ID: req.ID}
	wantMigrationEvidence(t, s, ref, Aborted, "canonical_record")
	if _, err := s.Begin(ctx, source, current, transfer(current, target, "next")); err != nil {
		t.Fatal(err)
	}
	stored, err := s.InspectMigration(ctx, id, req.ID)
	if err != nil || stored.Metadata != nil || stored.Evidence != "used_stamp" || stored.Revision <= 0 {
		t.Fatalf("inferred an outcome from an obsolete legacy stamp: %+v, %v", stored, err)
	}
}

func wantMigrationEvidence(t *testing.T, s *Store, ref HandoffRef, stage Stage, evidence string) MigrationStatus {
	t.Helper()
	result, err := s.InspectMigration(context.Background(), ref.Entity, ref.ID)
	if err != nil || result.Entity != ref.Entity || result.ID != ref.ID || result.Metadata == nil ||
		result.Metadata.Stage != stage || result.Evidence != evidence || result.Revision <= 0 {
		t.Fatalf("inspect %s/%s = %+v %+v, %v", stage, evidence, result, result.Metadata, err)
	}
	return result
}
