package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authoritykv"
)

func TestCompactRecordCodecBoundsAndValidation(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, source, target := setupTopology(t, kv)
	s.compactRecords = true
	_, req, _ := prepareTickCommit(t, s, source, target, 1)
	id := req.Moves[0].Entity
	raw, found, err := kv.Get(ctx, s.recordKey(id))
	if err != nil || !found || !bytes.HasPrefix(raw.Data, []byte(compactRecordMagic)) {
		t.Fatalf("prepare encoding: found=%t err=%v", found, err)
	}
	record, err := decodeRecord(raw)
	if err != nil {
		t.Fatal(err)
	}
	jsonBytes, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := s.encodeCompactEligibleRecord(record)
	if err != nil || !bytes.Equal(raw.Data, reencoded) {
		t.Fatalf("non-deterministic encoding: %v", err)
	}
	legacy := raw
	legacy.Data = jsonBytes
	want, err := decodeRecord(legacy)
	if err != nil || want.Fencing != record.Fencing || !sameIntent(*want.Migration, *record.Migration) ||
		!sameTimers(want.Timers, record.Timers) || !sameTimers(want.Migration.Timers, record.Migration.Timers) {
		t.Fatalf("legacy and compact semantic parity: %v", err)
	}
	overLimit := bytes.Clone(raw.Data)
	binary.BigEndian.PutUint32(overLimit[4:8], maxCompactRecordDecoded+1)
	shortDecoded := bytes.Clone(raw.Data)
	binary.BigEndian.PutUint32(shortDecoded[4:8], uint32(len(jsonBytes)-1))
	wrongCRC := bytes.Clone(raw.Data)
	wrongCRC[8] ^= 1
	wrongVersion := bytes.Clone(raw.Data)
	wrongVersion[len(compactRecordMagic)]++
	for name, value := range map[string][]byte{
		"header": raw.Data[:compactRecordHeaderBytes-1], "truncated": raw.Data[:len(raw.Data)-1],
		"version": wrongVersion, "decoded-over-limit": overLimit, "short-decoded": shortDecoded,
		"checksum": wrongCRC, "trailing": append(bytes.Clone(raw.Data), 1),
	} {
		t.Run(name, func(t *testing.T) {
			broken := raw
			broken.Data = value
			if _, err := decodeRecord(broken); !errors.Is(err, errInvalidCompactRecord) {
				t.Fatalf("accepted invalid frame: %v", err)
			}
		})
	}
	if large := bytes.Repeat([]byte("a"), maxCompactRecordDecoded+1); !bytes.Equal(s.compactRecordBytes(record, large), large) {
		t.Fatal("oversized input was compacted")
	}
	record.Migration = nil
	if unattempted, err := s.encodeCompactEligibleRecord(record); err != nil ||
		bytes.HasPrefix(unattempted, []byte(compactRecordMagic)) {
		t.Fatalf("migration-free record must remain JSON: %v", err)
	}
}

func TestCompactRecordExactReadyCASAndUnknown(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name                 string
		sourceCompact        bool
		targetCompact        bool
		mixOneReady          bool
		loseReply            bool
		wantComparisonEquals int
		wantReads            int
	}{
		{name: "compact", sourceCompact: true, targetCompact: true, wantComparisonEquals: 2},
		{name: "mixed_rows", sourceCompact: true, targetCompact: true, mixOneReady: true, wantComparisonEquals: 1, wantReads: 1},
		{name: "JSON_source_reads_compact", targetCompact: true, wantReads: 1},
		{name: "unknown_commit", sourceCompact: true, targetCompact: true, loseReply: true, wantComparisonEquals: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := &commitValueKV{handoffKV: handoffKV{Memory: authoritykv.NewMemory()}}
			s, source, target := setupTopology(t, kv)
			s.compactRecords = tc.sourceCompact
			prepared, req, starts := prepareTickCommit(t, s, source, target, 2)
			targetStore := &Store{kv: kv, prefix: s.prefix, compactRecords: tc.targetCompact}
			if _, err := targetStore.Get(ctx, req.Moves[0].Entity); err != nil {
				t.Fatal(err)
			}
			if err := targetStore.MarkHandoffBatchReady(ctx, target, source, req.Moves); err != nil {
				t.Fatal(err)
			}
			if tc.mixOneReady {
				id := req.Moves[0].Entity
				ready := storedRecord(t, s, id)
				raw, err := json.Marshal(ready)
				if err != nil {
					t.Fatal(err)
				}
				if ok, err := kv.Transact(ctx, []authoritykv.Check{s.recordCheck(ready)},
					[]authoritykv.Write{{Key: s.recordKey(id), Data: raw}}); err != nil || !ok {
					t.Fatalf("rewrite single Ready row as legacy JSON: %t %v", ok, err)
				}
			}
			var equal int
			kv.reset()
			kv.loseReply = tc.loseReply
			kv.checkValues = func(checks []authoritykv.ValueCheck) {
				if len(checks) != len(req.Moves) {
					t.Fatalf("incomplete cohort comparison: %d", len(checks))
				}
				for _, check := range checks {
					raw, found, err := kv.Memory.Get(ctx, check.Key)
					if err != nil || !found {
						t.Fatalf("missing exact Ready payload: %t %v", found, err)
					}
					if bytes.Equal(raw.Data, check.Data) {
						equal++
						continue
					}
					want, err := decodeCompactRecordBytes(check.Data)
					actual, readErr := decodeCompactRecordBytes(raw.Data)
					if err != nil || readErr != nil || !bytes.Equal(want, actual) {
						t.Fatalf("different Ready values beyond physical encoding: %v %v", err, readErr)
					}
				}
			}
			rows, err := s.CommitTickHandoffBatch(ctx, source, source, target, req.Moves, prepared)
			if tc.loseReply {
				if !errors.Is(err, authoritykv.ErrResultUnknown) || len(rows) != 0 {
					t.Fatalf("ambiguous result was treated as success: rows=%d err=%v", len(rows), err)
				}
			} else if err != nil || len(rows) != len(req.Moves) {
				t.Fatalf("commit: rows=%d err=%v", len(rows), err)
			}
			assertReadCounts(t, &kv.handoffKV, tc.wantReads, tc.wantReads)
			if kv.valueAttempts != 1 || equal != tc.wantComparisonEquals {
				t.Fatalf("exact comparison attempts=%d equals=%d", kv.valueAttempts, equal)
			}
			// Even on reply loss the exact canonical cohort has reached one
			// revision, the source epoch is fenced and the timer is preserved.
			confirmed, err := targetStore.ConfirmHandoffBatch(ctx, target, source, req.Moves)
			if err != nil || len(confirmed) != len(req.Moves) {
				t.Fatalf("confirm: %+v %v", confirmed, err)
			}
			for i, row := range confirmed {
				old := starts[i].Expected
				if row.Revision != confirmed[0].Revision || identity(row.Authority) != target ||
					row.Authority.Epoch != old.Authority.Epoch+1 || row.Fencing != row.Migration.TargetFencing ||
					row.Fencing == old.Fencing || row.State.Version != old.State.Version+1 || !sameTimers(row.Timers, old.Timers) {
					t.Fatalf("changed durable transfer outcome: %+v", row)
				}
			}
			old := starts[0].Expected
			if _, err := s.Commit(ctx, source, old, Update{State: old.State, Timers: old.Timers}); !errors.Is(err, ErrFenced) {
				t.Fatalf("accepted stale fence: %v", err)
			}
			beforeMotion, err := s.ListTick(ctx)
			if err != nil {
				t.Fatal(err)
			}
			writer, err := s.PrepareMotion(ctx, target)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Commit(ctx, beforeMotion, req.Cutoff, 50*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			for i, prior := range confirmed {
				value, found, err := kv.Get(ctx, s.recordKey(prior.Authority.Entity))
				if err != nil || !found || bytes.HasPrefix(value.Data, []byte(compactRecordMagic)) != tc.sourceCompact {
					t.Fatalf("after crossing motion format: found=%t err=%v", found, err)
				}
				row, err := decodeRecord(value)
				if err != nil || row.State.Version != prior.State.Version+1 || row.Authority != prior.Authority ||
					row.Migration.ID != prior.Migration.ID || !sameTimers(row.Timers, confirmed[i].Timers) {
					t.Fatalf("after crossing motion changed authoritative state improperly: %v", err)
				}
			}
		})
	}
}

func TestCompactRecordTargetFinalize(t *testing.T) {
	ctx := context.Background()
	kv := authoritykv.NewMemory()
	s, source, target := setupTopology(t, kv)
	s.compactRecords = true
	starts := batchStarts(t, s, source, target, 2)
	req := tickBatchRequest(target, starts)
	req.TargetCommit = true
	prepared, err := s.BeginTickHandoffBatch(ctx, source, req)
	if err != nil || prepared.Revision <= 0 || len(prepared.Included) != 2 {
		t.Fatalf("prepare delegated cohort: %+v %v", prepared, err)
	}
	for range 2 {
		if err := s.FinalizeTickHandoffBatch(ctx, target, source, req.Moves, prepared.Revision); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := s.ConfirmFinalizedTickHandoffBatch(ctx, target, source, req.Moves)
	if err != nil || len(rows) != 2 {
		t.Fatalf("confirm delegated commit: %+v %v", rows, err)
	}
	for i, row := range rows {
		raw, found, err := kv.Get(ctx, s.recordKey(row.Authority.Entity))
		if err != nil || !found || !bytes.HasPrefix(raw.Data, []byte(compactRecordMagic)) ||
			row.Authority.Epoch != starts[i].Expected.Authority.Epoch+1 || row.State.Version != starts[i].Expected.State.Version+1 {
			t.Fatalf("delegated commit was repeated or encoded incorrectly: %+v %v", row, err)
		}
		// Other writers may intentionally return a row to the legacy encoding.
		row.State.Components = map[string]entity.Component{"property": {Public: true, Data: []byte("value")}}
		row.State.Version++
		row.State.ViewVersion++
		updated, err := s.Commit(ctx, target, rows[i], Update{State: row.State, Timers: row.Timers})
		if err != nil {
			t.Fatal(err)
		}
		raw, found, err = kv.Get(ctx, s.recordKey(updated.Authority.Entity))
		if err != nil || !found || bytes.HasPrefix(raw.Data, []byte(compactRecordMagic)) {
			t.Fatalf("ordinary write did not retain legacy encoding: %t %v", found, err)
		}
	}
}
