package authority

import (
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"math"
	"slices"

	"distributed_world_engine/engine/foundation"
)

const (
	motionPageWidth = 128
	// WideMotionPageWidth is the guarded V2 cohort size for new wide namespaces.
	WideMotionPageWidth   = 512
	motionPageVersion     = 1
	motionPageHeaderBytes = 8
	motionPageEntryBytes  = 72
)

type compactMotionEntry struct {
	id                   foundation.EntityID
	epoch                foundation.Epoch
	baseRevision         int64
	fence                [16]byte
	position             foundation.Vec2
	version, viewVersion foundation.Version
	steps                uint8 // V5 replay count. Zero denotes an absolute row.
}

type compactMotionPage struct {
	rows []compactMotionEntry
}

func (entry compactMotionEntry) valid() bool {
	return entry.steps == 0 && entry.validMotionFields() && entry.position.Valid()
}

func (entry compactMotionEntry) validMotionFields() bool {
	return entry.id != 0 && entry.epoch != 0 && entry.baseRevision > 0 &&
		entry.viewVersion != 0 && entry.version >= entry.viewVersion
}

func (page compactMotionPage) encode() ([]byte, error) {
	if len(page.rows) == 0 || len(page.rows) > motionPageWidth {
		return nil, ErrMotionRecord
	}
	raw := make([]byte, 0, motionPageHeaderBytes+motionPageEntryBytes*len(page.rows))
	raw = binary.BigEndian.AppendUint32(raw, motionPageVersion)
	raw = binary.BigEndian.AppendUint32(raw, uint32(len(page.rows)))
	var previous foundation.EntityID
	for _, entry := range page.rows {
		if !entry.valid() || entry.id <= previous {
			return nil, ErrMotionRecord
		}
		previous = entry.id
		raw = binary.BigEndian.AppendUint64(raw, uint64(entry.id))
		raw = binary.BigEndian.AppendUint64(raw, uint64(entry.epoch))
		raw = binary.BigEndian.AppendUint64(raw, uint64(entry.baseRevision))
		raw = append(raw, entry.fence[:]...)
		raw = binary.BigEndian.AppendUint64(raw, math.Float64bits(entry.position.X))
		raw = binary.BigEndian.AppendUint64(raw, math.Float64bits(entry.position.Y))
		raw = binary.BigEndian.AppendUint64(raw, uint64(entry.version))
		raw = binary.BigEndian.AppendUint64(raw, uint64(entry.viewVersion))
	}
	return raw, nil
}

func decodeCompactMotionPage(raw []byte) (compactMotionPage, error) {
	return decodeCompactMotionPageWidth(raw, motionPageWidth)
}

func decodeCompactMotionPageWidth(raw []byte, width int) (compactMotionPage, error) {
	if len(raw) < motionPageHeaderBytes {
		return compactMotionPage{}, ErrMotionRecord
	}
	count := binary.BigEndian.Uint32(raw[4:])
	if count == 0 || count > uint32(width) {
		return compactMotionPage{}, ErrMotionRecord
	}
	switch binary.BigEndian.Uint32(raw) {
	case motionPageVersionV2:
		return decodeCompactMotionPageV2(raw[motionPageHeaderBytes:], int(count))
	case motionPageVersion:
		if width != motionPageWidth {
			return compactMotionPage{}, ErrMotionRecord
		}
		if len(raw) != motionPageHeaderBytes+motionPageEntryBytes*int(count) {
			return compactMotionPage{}, ErrMotionRecord
		}
	default:
		return compactMotionPage{}, ErrMotionRecord
	}
	page := compactMotionPage{rows: make([]compactMotionEntry, count)}
	var previous foundation.EntityID
	for i := range page.rows {
		data := raw[motionPageHeaderBytes+i*motionPageEntryBytes:]
		entry := &page.rows[i]
		entry.id = foundation.EntityID(binary.BigEndian.Uint64(data))
		entry.epoch = foundation.Epoch(binary.BigEndian.Uint64(data[8:]))
		entry.baseRevision = int64(binary.BigEndian.Uint64(data[16:]))
		copy(entry.fence[:], data[24:40])
		entry.position = foundation.Vec2{
			X: math.Float64frombits(binary.BigEndian.Uint64(data[40:])),
			Y: math.Float64frombits(binary.BigEndian.Uint64(data[48:])),
		}
		entry.version = foundation.Version(binary.BigEndian.Uint64(data[56:]))
		entry.viewVersion = foundation.Version(binary.BigEndian.Uint64(data[64:]))
		if !entry.valid() || entry.id <= previous {
			return compactMotionPage{}, ErrMotionRecord
		}
		previous = entry.id
	}
	return page, nil
}

func compareCompactMotionID(entry compactMotionEntry, id foundation.EntityID) int {
	return cmp.Compare(entry.id, id)
}

func (page compactMotionPage) lookup(id foundation.EntityID) (compactMotionEntry, bool) {
	index, found := slices.BinarySearchFunc(page.rows, id, compareCompactMotionID)
	if !found {
		return compactMotionEntry{}, false
	}
	return page.rows[index], true
}

func (page *compactMotionPage) put(entry compactMotionEntry) {
	index, found := slices.BinarySearchFunc(page.rows, entry.id, compareCompactMotionID)
	if found {
		page.rows[index] = entry
		return
	}
	page.rows = slices.Insert(page.rows, index, entry)
}

// compactEntry records absolute kinematics relative to the physical base.
// The supplied logical base may already include an earlier page entry, and
// result must come from the motion writer's validated kinematics step.
func compactEntry(base, result Record, physicalBaseRevision int64) (compactMotionEntry, error) {
	if base.Authority != result.Authority || base.Fencing != result.Fencing {
		return compactMotionEntry{}, ErrFenced
	}
	entry := compactMotionEntry{
		id: base.Authority.Entity, epoch: base.Authority.Epoch, baseRevision: physicalBaseRevision,
		position: result.State.Position, version: result.State.Version, viewVersion: result.State.ViewVersion,
	}
	if !entry.valid() || physicalBaseRevision > base.Revision || !supportsCompactMotion(base) ||
		!supportsCompactMotion(result) || result.State.Velocity != base.State.Velocity ||
		!advancesCompactMotion(base, entry) {
		return compactMotionEntry{}, ErrMotionRecord
	}
	if len(base.Fencing) != hex.EncodedLen(len(entry.fence)) {
		return compactMotionEntry{}, ErrFenced
	}
	if _, err := hex.Decode(entry.fence[:], []byte(base.Fencing)); err != nil || !entry.matchesFence(base.Fencing) {
		return compactMotionEntry{}, ErrFenced
	}
	return entry, nil
}

// mergeCompactMotion applies a live overlay to its physical base. An entry
// already superseded by a newer base may still be carried by later rewrites
// of the shared page.
func mergeCompactMotion(base Record, entry compactMotionEntry, pageRevision int64) (Record, error) {
	if entry.id != base.Authority.Entity {
		return Record{}, ErrFenced
	}
	if !entry.valid() || base.Revision < entry.baseRevision {
		return Record{}, ErrMotionRecord
	}
	if base.Revision > entry.baseRevision {
		return base, nil
	}
	if entry.epoch != base.Authority.Epoch || !entry.matchesFence(base.Fencing) {
		return Record{}, ErrFenced
	}
	if pageRevision <= base.Revision || !supportsCompactMotion(base) || !advancesCompactMotion(base, entry) {
		return Record{}, ErrMotionRecord
	}
	base.State.Position, base.State.Version, base.State.ViewVersion = entry.position, entry.version, entry.viewVersion
	base.Revision = pageRevision
	return base, nil
}

func (entry compactMotionEntry) matchesFence(fence string) bool {
	var encoded [32]byte
	hex.Encode(encoded[:], entry.fence[:])
	return fence == string(encoded[:])
}

func supportsCompactMotion(record Record) bool {
	return record.State.ID == record.Authority.Entity && !record.Deleted &&
		(record.Migration == nil || phase(record.Migration.Stage) >= phase(Committed)) &&
		record.State.Velocity != (foundation.Vec2{}) && record.State.Velocity.Valid()
}

func advancesCompactMotion(base Record, entry compactMotionEntry) bool {
	version, viewVersion := base.State.Version, base.State.ViewVersion
	return viewVersion != 0 && version >= viewVersion && entry.version > version &&
		entry.viewVersion > viewVersion && entry.version-version == entry.viewVersion-viewVersion
}
