package authority

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	motionFixtureWidth = MaxMotionBatch
	motionFixtureStep  = 125 * time.Millisecond
	pageHeaderBytes    = 16
	pageEntryBytes     = 72
	motionCleanupBatch = 64
)

var motionFixtureCutoff = time.Unix(0, 0).UTC()

// This test-only page holds exactly one fixed cohort. Rows outside this
// fixture and all non-motion mutations continue to use the production store.
type compactMotionEntry struct {
	id                   foundation.EntityID
	epoch                foundation.Epoch
	baseRevision         int64
	fence                [16]byte
	position             foundation.Vec2
	version, viewVersion foundation.Version
}

type compactMotionPage struct {
	frame uint64
	rows  []compactMotionEntry
}

func (p compactMotionPage) encode() []byte {
	raw := make([]byte, 0, pageHeaderBytes+pageEntryBytes*len(p.rows))
	raw = binary.BigEndian.AppendUint32(raw, 1) // Test format version.
	raw = binary.BigEndian.AppendUint32(raw, uint32(len(p.rows)))
	raw = binary.BigEndian.AppendUint64(raw, p.frame)
	for _, row := range p.rows {
		raw = binary.BigEndian.AppendUint64(raw, uint64(row.id))
		raw = binary.BigEndian.AppendUint64(raw, uint64(row.epoch))
		raw = binary.BigEndian.AppendUint64(raw, uint64(row.baseRevision))
		raw = append(raw, row.fence[:]...)
		raw = binary.BigEndian.AppendUint64(raw, math.Float64bits(row.position.X))
		raw = binary.BigEndian.AppendUint64(raw, math.Float64bits(row.position.Y))
		raw = binary.BigEndian.AppendUint64(raw, uint64(row.version))
		raw = binary.BigEndian.AppendUint64(raw, uint64(row.viewVersion))
	}
	return raw
}

func decodeCompactMotionPage(raw []byte) (compactMotionPage, error) {
	if len(raw) < pageHeaderBytes || binary.BigEndian.Uint32(raw) != 1 {
		return compactMotionPage{}, ErrMotionRecord
	}
	count := binary.BigEndian.Uint32(raw[4:])
	frame := binary.BigEndian.Uint64(raw[8:])
	if count == 0 || count > motionFixtureWidth || frame == 0 ||
		len(raw) != pageHeaderBytes+pageEntryBytes*int(count) {
		return compactMotionPage{}, ErrMotionRecord
	}
	page := compactMotionPage{frame: frame, rows: make([]compactMotionEntry, count)}
	var previous foundation.EntityID
	for i := range page.rows {
		data := raw[pageHeaderBytes+i*pageEntryBytes:]
		row := &page.rows[i]
		row.id = foundation.EntityID(binary.BigEndian.Uint64(data))
		row.epoch = foundation.Epoch(binary.BigEndian.Uint64(data[8:]))
		row.baseRevision = int64(binary.BigEndian.Uint64(data[16:]))
		copy(row.fence[:], data[24:40])
		row.position = foundation.Vec2{
			X: math.Float64frombits(binary.BigEndian.Uint64(data[40:])),
			Y: math.Float64frombits(binary.BigEndian.Uint64(data[48:])),
		}
		row.version = foundation.Version(binary.BigEndian.Uint64(data[56:]))
		row.viewVersion = foundation.Version(binary.BigEndian.Uint64(data[64:]))
		if row.id <= previous || row.epoch == 0 || row.baseRevision <= 0 || !row.position.Valid() ||
			row.viewVersion == 0 || row.version < row.viewVersion {
			return compactMotionPage{}, ErrMotionRecord
		}
		previous = row.id
	}
	return page, nil
}

func compactEntry(base, result Record) (compactMotionEntry, error) {
	entry := compactMotionEntry{
		id: base.Authority.Entity, epoch: base.Authority.Epoch, baseRevision: base.Revision,
		position: result.State.Position, version: result.State.Version, viewVersion: result.State.ViewVersion,
	}
	decoded, err := hex.Decode(entry.fence[:], []byte(base.Fencing))
	if err != nil || decoded != len(entry.fence) {
		return compactMotionEntry{}, ErrFenced
	}
	return entry, nil
}

func mergeCompactMotion(base Record, entry compactMotionEntry, revision int64) (Record, error) {
	if entry.id != base.Authority.Entity || entry.epoch != base.Authority.Epoch ||
		hex.EncodeToString(entry.fence[:]) != base.Fencing {
		return Record{}, ErrFenced
	}
	if base.Revision != entry.baseRevision || revision <= base.Revision {
		return Record{}, ErrConflict
	}
	if entry.version <= base.State.Version || entry.viewVersion <= base.State.ViewVersion ||
		entry.version-base.State.Version != entry.viewVersion-base.State.ViewVersion {
		return Record{}, ErrMotionRecord
	}
	base.State.Position, base.State.Version, base.State.ViewVersion = entry.position, entry.version, entry.viewVersion
	base.Revision = revision
	return base, nil
}

type compactMotionBackend interface {
	authoritykv.ScopedStore
	authoritykv.RevisionStore
}

type compactMotionKV struct {
	compactMotionBackend
	puts, valueBytes int
	lostACK          bool
}

func (kv *compactMotionKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	for _, write := range writes {
		if !write.Delete {
			kv.puts++
			kv.valueBytes += len(write.Data)
		}
	}
	applied, revision, err := kv.compactMotionBackend.TransactRevision(ctx, checks, writes)
	if kv.lostACK && applied && err == nil {
		kv.lostACK = false
		return false, 0, authoritykv.ErrResultUnknown
	}
	return applied, revision, err
}

type compactMotionFixture struct {
	store   *Store
	kv      *compactMotionKV
	actor   mesh.Identity
	initial []Record
	pageKey string
}

func newCompactMotionFixture(tb testing.TB, ctx context.Context, backend compactMotionBackend, width, payload int) *compactMotionFixture {
	tb.Helper()
	if width < 1 || width > motionFixtureWidth || payload < 0 || payload > entity.MaxComponentBytes {
		tb.Fatal("invalid motion fixture size")
	}
	kv := &compactMotionKV{compactMotionBackend: backend}
	namespace, err := newFence()
	if err != nil {
		tb.Fatal(err)
	}
	store, err := New(kv, "motion-page-fixture-"+namespace)
	if err != nil {
		tb.Fatal(err)
	}
	member := testMember("one", "west", "fixture")
	attach := store.Attach
	if native, ok := backend.(*authoritykv.Etcd); ok {
		lease, err := native.GrantLease(ctx, 300)
		if err != nil {
			tb.Fatal(err)
		}
		attach = func(ctx context.Context, m mesh.Member) error { return store.AttachLeased(ctx, m, lease.ID) }
	}
	if err := attach(ctx, member); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := cleanupCompactMotionFixture(cleanup, kv, store.prefix); err != nil {
			tb.Error(err)
		}
	})
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 1 << 30, Y: motionFixtureWidth + 1}}
	if _, err := store.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: member.Node, Cell: member.Cell, Bounds: bounds}}); err != nil {
		tb.Fatal(err)
	}
	f := &compactMotionFixture{
		store: store, kv: kv, actor: memberIdentity(member), initial: make([]Record, width),
		pageKey: store.prefix + "test-motion-page/" + string(member.Cell) + "/0",
	}
	for i := range f.initial {
		record, err := store.Create(ctx, f.actor, entity.Spec{
			Kind: "mover", Position: foundation.Vec2{X: 1, Y: float64(i)}, Velocity: foundation.Vec2{X: 1},
			Components: map[string]entity.Component{
				"private": {Data: make([]byte, payload)},
				"public":  {Public: true, Data: []byte("fixture")},
			},
		})
		if err != nil {
			tb.Fatal(err)
		}
		timer := Timer{ID: "future", At: motionFixtureCutoff.Add(time.Hour), Command: entity.Command{
			Kind: entity.SetVelocity, Target: record.Authority.Entity,
		}}
		record, err = store.Commit(ctx, f.actor, record, Update{State: record.State, Timers: []Timer{timer}})
		if err != nil {
			tb.Fatal(err)
		}
		f.initial[i] = record
	}
	return f
}

func cleanupCompactMotionFixture(ctx context.Context, kv authoritykv.Store, prefix string) error {
	rows, err := kv.List(ctx, prefix)
	if err != nil {
		return err
	}
	var batch [motionCleanupBatch]authoritykv.Write
	for chunk := range slices.Chunk(rows, len(batch)) {
		writes := batch[:len(chunk)]
		for i, row := range chunk {
			writes[i] = authoritykv.Write{Key: row.Key, Delete: true}
		}
		applied, err := kv.Transact(ctx, nil, writes)
		if err != nil {
			return fmt.Errorf("clean benchmark namespace: %w", err)
		}
		if !applied {
			return fmt.Errorf("clean benchmark namespace: %w", ErrConflict)
		}
	}
	return nil
}

type boundedMotionCleanupKV struct {
	*authoritykv.Memory
	batches []int
}

func (kv *boundedMotionCleanupKV) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	if len(writes) != 0 && writes[0].Delete {
		if len(writes) > motionCleanupBatch {
			return false, authoritykv.ErrTransactionLimit
		}
		kv.batches = append(kv.batches, len(writes))
	}
	return kv.Memory.Transact(ctx, checks, writes)
}

func TestCompactMotionFixtureCleanupBoundsDeletes(t *testing.T) {
	ctx := context.Background()
	kv := &boundedMotionCleanupKV{Memory: authoritykv.NewMemory()}
	f := newCompactMotionFixture(t, ctx, kv, motionFixtureWidth, 32)
	sample, err := f.read(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.advance(ctx, sample, true); err != nil {
		t.Fatal(err)
	}
	owned, err := kv.List(ctx, f.store.prefix)
	if err != nil || len(owned) <= 128 {
		t.Fatalf("fixture did not exceed the old single-delete budget: %d keys, %v", len(owned), err)
	}
	neighbor := f.store.prefix[:len(f.store.prefix)-1] + "-neighbor/entity"
	if applied, err := kv.Transact(ctx, nil, []authoritykv.Write{{Key: neighbor, Data: []byte("retained")}}); err != nil || !applied {
		t.Fatalf("seed neighbor: applied=%t err=%v", applied, err)
	}
	if err := cleanupCompactMotionFixture(ctx, kv, f.store.prefix); err != nil {
		t.Fatal(err)
	}
	if want := []int{64, 64, len(owned) - 128}; !slices.Equal(kv.batches, want) {
		t.Fatalf("delete batches %v, expected %v", kv.batches, want)
	}
	if remaining, err := kv.List(ctx, f.store.prefix); err != nil || len(remaining) != 0 {
		t.Fatalf("cleanup left %d fixture keys: %v", len(remaining), err)
	}
	if value, found, err := kv.Get(ctx, neighbor); err != nil || !found || string(value.Data) != "retained" {
		t.Fatalf("cleanup touched another namespace: found=%t err=%v", found, err)
	}
}

type compactMotionSample struct {
	writer       *MotionWriter
	base, rows   []Record
	pageRevision int64
	frame        uint64
}

func (f *compactMotionFixture) read(ctx context.Context, compact bool) (compactMotionSample, error) {
	keys := []string{f.store.memberKey(f.actor.Node), f.store.topologyKey()}
	for _, initial := range f.initial {
		keys = append(keys, f.store.recordKey(initial.Authority.Entity))
	}
	if compact {
		keys = append(keys, f.pageKey)
	}
	proof := exactRead{kv: f.kv}
	if err := proof.load(ctx, keys...); err != nil {
		return compactMotionSample{}, err
	}
	// A sequential fallback would compare inputs from different snapshots.
	if len(proof.values) != len(keys) {
		return compactMotionSample{}, authoritykv.ErrReadLimit
	}
	_, writer, err := f.store.prepareMotionFromRead(ctx, f.actor, proof.get)
	if err != nil {
		return compactMotionSample{}, err
	}
	sample := compactMotionSample{writer: writer, base: make([]Record, len(f.initial)), rows: make([]Record, len(f.initial))}
	for i, initial := range f.initial {
		base, err := f.store.recordAt(ctx, proof.get, initial.Authority.Entity)
		if err != nil {
			return compactMotionSample{}, err
		}
		sample.base[i], sample.rows[i] = base, base
		if !compact {
			sample.rows[i] = f.store.captureMotion(base, keys[i+2])
		}
	}
	if value := proof.values[f.pageKey]; compact && value.Key != "" {
		page, err := decodeCompactMotionPage(value.Data)
		if err != nil {
			return compactMotionSample{}, err
		}
		if len(page.rows) != len(sample.base) {
			return compactMotionSample{}, ErrMotionRecord
		}
		sample.pageRevision, sample.frame = value.Revision, page.frame
		for i, entry := range page.rows {
			record, err := mergeCompactMotion(sample.base[i], entry, value.Revision)
			if err != nil {
				return compactMotionSample{}, err
			}
			if !writer.bounds.Owns(record.State.Position) {
				return compactMotionSample{}, ErrMotionRecord
			}
			sample.rows[i] = record
		}
	}
	return sample, nil
}

func (f *compactMotionFixture) advance(ctx context.Context, sample compactMotionSample, compact bool) ([]Record, error) {
	if !compact {
		return sample.writer.Commit(ctx, sample.rows, motionFixtureCutoff, motionFixtureStep)
	}
	if len(sample.rows) != len(f.initial) || len(sample.base) != len(sample.rows) || sample.frame == math.MaxUint64 {
		return nil, ErrMotionRecord
	}
	page := compactMotionPage{frame: sample.frame + 1, rows: make([]compactMotionEntry, len(sample.rows))}
	checks := []authoritykv.Check{sample.writer.memberCheck, sample.writer.topologyCheck, {Key: f.pageKey, Revision: sample.pageRevision}}
	records := make([]Record, len(sample.rows))
	for i, row := range sample.rows {
		move := row.MotionCommand(sample.writer.worldBounds, motionFixtureStep)
		if move.Kind != entity.Move || row.Migration != nil || !sample.writer.accepts(row, motionFixtureCutoff, motionFixtureStep) {
			return nil, ErrMotionRecord
		}
		if err := row.State.ApplyKinematics(move); err != nil {
			return nil, err
		}
		entry, err := compactEntry(sample.base[i], row)
		if err != nil {
			return nil, err
		}
		page.rows[i], records[i] = entry, row
		checks = append(checks, f.store.recordCheck(sample.base[i]))
	}
	applied, revision, err := f.kv.TransactRevision(ctx, checks, []authoritykv.Write{{Key: f.pageKey, Data: page.encode()}})
	if err != nil {
		return nil, err
	}
	if !applied {
		return nil, ErrConflict
	}
	if revision <= 0 {
		return nil, authoritykv.ErrResultUnknown
	}
	for i := range records {
		records[i].Revision = revision
	}
	return records, nil
}

func (f *compactMotionFixture) verify(tb testing.TB, records []Record, steps int) {
	tb.Helper()
	if len(records) != len(f.initial) {
		tb.Fatalf("trajectory has %d rows, expected %d", len(records), len(f.initial))
	}
	for i, record := range records {
		before := f.initial[i]
		want := before.State
		want.Position.X += float64(steps) * motionFixtureStep.Seconds()
		want.Version += foundation.Version(steps)
		want.ViewVersion += foundation.Version(steps)
		if !reflect.DeepEqual(record.State, want) || record.Authority != before.Authority || record.Fencing != before.Fencing ||
			!reflect.DeepEqual(record.Timers, before.Timers) || record.Deleted || record.Migration != nil {
			tb.Fatalf("row %d diverged after %d steps: position/version %+v/%d, expected %+v/%d",
				record.Authority.Entity, steps, record.State.Position, record.State.Version, want.Position, want.Version)
		}
	}
}

func TestCompactMotionFixtureMatchesFullTrajectoryAndReconcilesLostACK(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []struct {
		name    string
		compact bool
		puts    int
	}{{"full", false, motionFixtureWidth}, {"compact", true, 1}} {
		t.Run(mode.name, func(t *testing.T) {
			f := newCompactMotionFixture(t, ctx, authoritykv.NewMemory(), motionFixtureWidth, 32)
			for turn := range 3 {
				sample, err := f.read(ctx, mode.compact)
				if err != nil {
					t.Fatal(err)
				}
				f.verify(t, sample.rows, turn)
				if turn == 1 {
					f.kv.lostACK = true
				}
				puts := f.kv.puts
				written, err := f.advance(ctx, sample, mode.compact)
				if turn == 1 {
					if !errors.Is(err, authoritykv.ErrResultUnknown) {
						t.Fatalf("lost ACK returned %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				} else {
					f.verify(t, written, turn+1)
				}
				if got := f.kv.puts - puts; got != mode.puts {
					t.Fatalf("put count %d, expected %d", got, mode.puts)
				}
				if turn == 1 {
					if _, err := f.advance(ctx, sample, mode.compact); !errors.Is(err, ErrConflict) {
						t.Fatalf("stale proof replay returned %v", err)
					}
				}
			}
			final, err := f.read(ctx, mode.compact)
			if err != nil {
				t.Fatal(err)
			}
			f.verify(t, final.rows, 3)
			if mode.compact && final.frame != 3 {
				t.Fatalf("expected persisted frame 3, got %d", final.frame)
			}
		})
	}
}

func TestCompactMotionFixtureRejectsStaleBaseAndFence(t *testing.T) {
	ctx := context.Background()
	f := newCompactMotionFixture(t, ctx, authoritykv.NewMemory(), 2, 32)
	sample, err := f.read(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.advance(ctx, sample, true); err != nil {
		t.Fatal(err)
	}
	sample, err = f.read(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	stored, found, err := f.kv.Get(ctx, f.pageKey)
	if err != nil || !found {
		t.Fatalf("committed page unavailable: %v", err)
	}
	page, err := decodeCompactMotionPage(stored.Data)
	if err != nil {
		t.Fatal(err)
	}
	entry := page.rows[0]
	entry.fence[0] ^= 1
	if _, err := mergeCompactMotion(sample.base[0], entry, stored.Revision); !errors.Is(err, ErrFenced) {
		t.Fatalf("changed fence was accepted: %v", err)
	}
	entry = page.rows[0]
	entry.epoch++
	if _, err := mergeCompactMotion(sample.base[0], entry, stored.Revision); !errors.Is(err, ErrFenced) {
		t.Fatalf("changed epoch was accepted: %v", err)
	}
	baseKey := f.store.recordKey(sample.base[0].Authority.Entity)
	base, found, err := f.kv.Get(ctx, baseKey)
	if err != nil || !found {
		t.Fatalf("base unavailable: %v", err)
	}
	// Move the canonical row's storage revision without reusing its old
	// proof. Even this byte-identical write must invalidate the page CAS.
	applied, err := f.kv.Transact(ctx, []authoritykv.Check{{Key: base.Key, Revision: base.Revision}},
		[]authoritykv.Write{{Key: base.Key, Data: base.Data}})
	if err != nil || !applied {
		t.Fatalf("replace base revision: applied=%t err=%v", applied, err)
	}
	if _, err := f.advance(ctx, sample, true); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale base proof was accepted: %v", err)
	}
	if _, err := f.read(ctx, true); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale overlay was materialized: %v", err)
	}
	still, _, err := f.kv.Get(ctx, f.pageKey)
	if err != nil || still.Revision != stored.Revision {
		t.Fatalf("failed proof rewrote the motion page: %+v %v", still, err)
	}
	if _, err := decodeCompactMotionPage(stored.Data[:len(stored.Data)-1]); !errors.Is(err, ErrMotionRecord) {
		t.Fatalf("truncated page accepted: %v", err)
	}
}

func TestCompactMotionFixtureRejectsChangedControlRevisions(t *testing.T) {
	ctx := context.Background()
	for _, control := range []string{"member", "topology"} {
		t.Run(control, func(t *testing.T) {
			f := newCompactMotionFixture(t, ctx, authoritykv.NewMemory(), 2, 32)
			sample, err := f.read(ctx, true)
			if err != nil {
				t.Fatal(err)
			}
			touched := sample.writer.topologyCheck
			if control == "member" {
				touched = sample.writer.memberCheck
			}
			value, found, err := f.kv.Get(ctx, touched.Key)
			if err != nil || !found {
				t.Fatalf("control key unavailable: %v", err)
			}
			applied, err := f.kv.Transact(ctx, []authoritykv.Check{touched},
				[]authoritykv.Write{{Key: value.Key, Data: value.Data}})
			if err != nil || !applied {
				t.Fatalf("change control revision: applied=%t err=%v", applied, err)
			}
			if _, err := f.advance(ctx, sample, true); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale control proof was accepted: %v", err)
			}
			current, err := f.read(ctx, true)
			if err != nil {
				t.Fatal(err)
			}
			if current.pageRevision != 0 || current.frame != 0 {
				t.Fatalf("stale control advanced page %d at revision %d", current.frame, current.pageRevision)
			}
			f.verify(t, current.rows, 0)
		})
	}
}
