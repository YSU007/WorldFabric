package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

func mmoVelocityReceiptFixture(t testing.TB) (*Store, string, JournalEntry) {
	t.Helper()
	store, err := New(authoritykv.NewMemory(), Namespace("capacity", "overworld"))
	if err != nil {
		t.Fatal(err)
	}
	// The scenario derives its operation ID from the member and fixed round,
	// then hashes the normalized entity command separately.
	operation := sha256.Sum256([]byte("input:5000:input-105"))
	entry := JournalEntry{
		Entity: 5000, ID: "command:mmo:" + hex.EncodeToString(operation[:]), Outcome: Applied,
		Owner: "node-7", Epoch: 1, Version: 10856, ViewVersion: 10673,
		Effect: &entity.Command{Target: 5000, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: -8}},
	}
	body, err := json.Marshal(entry.Effect)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(body)
	entry.Digest = hex.EncodeToString(digest[:])
	return store, store.receiptKey(entry.Entity, entry.ID), entry
}

func TestCompactVelocityReceiptMatchesJSON(t *testing.T) {
	_, key, entry := mmoVelocityReceiptFixture(t)
	legacy, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	body, ok := encodeCompactVelocityReceipt(key, entry)
	if !ok || len(body) != 139 || len(body) >= len(legacy) {
		t.Fatalf("compact=%d legacy=%d admitted=%v", len(body), len(legacy), ok)
	}
	legacyValue := authoritykv.Value{Key: key, Data: legacy, Revision: 145010}
	want, err := readReceipt(legacyValue, entry.Entity, entry.ID)
	if err != nil {
		t.Fatal(err)
	}
	compactValue := legacyValue
	compactValue.Data = body
	actual, err := decodeCompactVelocityReceipt(compactValue, key, entry.Entity, entry.ID)
	if err != nil || !reflect.DeepEqual(actual, want) {
		t.Fatalf("decoded=%+v JSON=%+v err=%v", actual, want, err)
	}
	t.Logf("MMO command receipt value: %d JSON bytes, %d compact bytes", len(legacy), len(body))
	if _, err := readReceipt(compactValue, entry.Entity, entry.ID); err == nil {
		t.Fatal("legacy reader accepted a tagged binary receipt")
	}
	compactValue.Data = body[:64]
	if _, err := readReceipt(compactValue, entry.Entity, entry.ID); err == nil {
		t.Fatal("truncated binary receipt became a legacy digest")
	}
	legacyValue.Data = []byte(entry.Digest)
	if got, err := readReceipt(legacyValue, entry.Entity, entry.ID); err != nil || got.Outcome != Legacy {
		t.Fatalf("legacy digest reader changed: %+v %v", got, err)
	}
}

func TestCompactVelocityReceiptPreservesFloatBitsAndCommitRevision(t *testing.T) {
	store, _, entry := mmoVelocityReceiptFixture(t)
	entry.Entity, entry.Effect.Target = 1<<53+1, 1<<53+1
	entry.Epoch, entry.Version, entry.ViewVersion = math.MaxUint64-1, math.MaxUint64, math.MaxUint64
	entry.Owner = foundation.NodeID(strings.Repeat("界", 85) + "x")
	entry.ID = strings.Repeat("界", 64) + entry.ID[len(entry.ID)-sha256.Size*2:]
	entry.Effect.Vector = foundation.Vec2{X: math.Copysign(0, -1), Y: math.SmallestNonzeroFloat64}
	key := store.receiptKey(entry.Entity, entry.ID)
	body, ok := encodeCompactVelocityReceipt(key, entry)
	if !ok || len(body) != compactVelocityReceiptFixed+compactVelocityReceiptPrefixMax+compactVelocityReceiptOwnerMax {
		t.Fatal("wide metadata was not encoded")
	}
	entry.Revision = math.MaxInt64
	value := authoritykv.Value{Key: key, Data: body, Revision: entry.Revision}
	got, err := decodeCompactVelocityReceipt(value, key, entry.Entity, entry.ID)
	if err != nil || !reflect.DeepEqual(got, entry) ||
		math.Float64bits(got.Effect.Vector.X) != math.Float64bits(entry.Effect.Vector.X) ||
		math.Float64bits(got.Effect.Vector.Y) != math.Float64bits(entry.Effect.Vector.Y) {
		t.Fatalf("lost a field or an exact vector bit pattern: %+v %v", got, err)
	}
}

func TestCompactVelocityReceiptRejectsNoncanonicalAndExtendedEffects(t *testing.T) {
	_, key, entry := mmoVelocityReceiptFixture(t)
	for _, test := range []struct {
		name   string
		mutate func(*JournalEntry)
	}{
		{"missing effect", func(r *JournalEntry) { r.Effect = nil }},
		{"different target", func(r *JournalEntry) { r.Effect.Target++ }},
		{"different kind", func(r *JournalEntry) { r.Effect.Kind = entity.Move }},
		{"key", func(r *JournalEntry) { r.Effect.Key = "extension" }},
		{"public component", func(r *JournalEntry) { r.Effect.Component.Public = true }},
		{"empty nonnil data", func(r *JournalEntry) { r.Effect.Component.Data = []byte{} }},
		{"component data", func(r *JournalEntry) { r.Effect.Component.Data = []byte("private") }},
		{"state precondition", func(r *JournalEntry) { r.Effect.ExpectedVersion = 1 }},
		{"view precondition", func(r *JournalEntry) { r.Effect.ExpectedViewVersion = 1 }},
		{"not finite", func(r *JournalEntry) { r.Effect.Vector.X = math.Inf(1) }},
		{"missing hash suffix", func(r *JournalEntry) { r.ID = "command:alternate" }},
		{"missing prefix", func(r *JournalEntry) { r.ID = strings.Repeat("0", sha256.Size*2) }},
		{"invalid prefix", func(r *JournalEntry) { r.ID = "\xff" + r.ID }},
		{"uppercase ID hash", func(r *JournalEntry) { r.ID = r.ID[:12] + "A" + r.ID[13:] }},
		{"uppercase digest", func(r *JournalEntry) { r.Digest = "A" + r.Digest[1:] }},
		{"other outcome", func(r *JournalEntry) { r.Outcome = Skipped }},
		{"missing epoch", func(r *JournalEntry) { r.Epoch = 0 }},
		{"invalid owner", func(r *JournalEntry) { r.Owner = foundation.NodeID("\xff") }},
		{"invalid view version", func(r *JournalEntry) { r.ViewVersion = r.Version + 1 }},
		{"already assigned revision", func(r *JournalEntry) { r.Revision = 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed, effect := entry, *entry.Effect
			changed.Effect = &effect
			test.mutate(&changed)
			if result, ok := encodeCompactVelocityReceipt(key, changed); ok || result != nil {
				t.Fatal("compact encoder admitted a noncanonical or extended receipt")
			}
		})
	}
}

func TestCompactVelocityReceiptRejectsMisplacedAndCorruptValues(t *testing.T) {
	store, key, entry := mmoVelocityReceiptFixture(t)
	data, ok := encodeCompactVelocityReceipt(key, entry)
	if !ok {
		t.Fatal("expected a compact fixture")
	}
	value := authoritykv.Value{Key: key, Data: data, Revision: 1}
	reject := func(value authoritykv.Value, expected string, id foundation.EntityID, operation string) {
		t.Helper()
		if _, err := decodeCompactVelocityReceipt(value, expected, id, operation); !errors.Is(err, errCompactVelocityReceipt) {
			t.Fatalf("invalid receipt was accepted: %v", err)
		}
	}
	otherOperation := "command:alt:" + strings.Repeat("0", sha256.Size*2)
	otherPrefix := "command:alt:" + entry.ID[len(entry.ID)-sha256.Size*2:]
	otherKey := store.receiptKey(entry.Entity+1, otherOperation)
	reject(value, otherKey, entry.Entity, entry.ID)
	reject(value, key, entry.Entity+1, entry.ID)
	reject(value, key, entry.Entity, otherOperation)
	reject(value, key, entry.Entity, otherPrefix)
	altered := value
	altered.Key = otherKey
	reject(altered, otherKey, entry.Entity, entry.ID) // checksum is bound to the original key
	altered.Data = bytes.Clone(data)
	binary.LittleEndian.PutUint32(altered.Data[len(data)-4:], compactVelocityChecksum(otherKey, data[:len(data)-4]))
	reject(altered, otherKey, entry.Entity+1, entry.ID) // stored ID is independent
	reject(altered, otherKey, entry.Entity, otherOperation)
	altered = value
	altered.Revision = 0
	reject(altered, key, entry.Entity, entry.ID)
	altered = value
	altered.LeaseID = 1
	reject(altered, key, entry.Entity, entry.ID)
	for size := range len(data) {
		altered = value
		altered.Data = data[:size]
		reject(altered, key, entry.Entity, entry.ID)
	}
	for offset := range data {
		altered = value
		altered.Data = bytes.Clone(data)
		altered.Data[offset] ^= 1
		reject(altered, key, entry.Entity, entry.ID)
	}
}

func BenchmarkCompactVelocityReceipt(b *testing.B) {
	_, key, entry := mmoVelocityReceiptFixture(b)
	jsonBody, err := json.Marshal(entry)
	if err != nil {
		b.Fatal(err)
	}
	compact, ok := encodeCompactVelocityReceipt(key, entry)
	if !ok {
		b.Fatal("expected a compact fixture")
	}
	b.Run("encode-json", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(len(jsonBody)), "receipt-B")
		for range b.N {
			if _, err := json.Marshal(entry); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("encode-compact", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(len(compact)), "receipt-B")
		for range b.N {
			if _, ok := encodeCompactVelocityReceipt(key, entry); !ok {
				b.Fatal("expected a compact fixture")
			}
		}
	})
	b.Run("decode-json", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(len(jsonBody)), "receipt-B")
		value := authoritykv.Value{Key: key, Revision: 1, Data: jsonBody}
		for range b.N {
			if _, err := readReceipt(value, entry.Entity, entry.ID); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode-compact", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(len(compact)), "receipt-B")
		value := authoritykv.Value{Key: key, Revision: 1, Data: compact}
		for range b.N {
			if _, err := decodeCompactVelocityReceipt(value, key, entry.Entity, entry.ID); err != nil {
				b.Fatal(err)
			}
		}
	})
}
