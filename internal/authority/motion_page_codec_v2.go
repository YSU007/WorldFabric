package authority

import (
	"encoding/binary"
	"math"

	"distributed_world_engine/engine/foundation"
)

const (
	motionPageVersionV2         = 2
	motionPageV2FixedEntryBytes = 16 + 2*8 // Full fence and both coordinates.
	motionPageV2MinEntryBytes   = motionPageV2FixedEntryBytes + 5
	motionPageV2MaxEntryBytes   = motionPageV2FixedEntryBytes + 4*binary.MaxVarintLen64 + 9 // Signed positive revision.
)

// encodeV2 preserves every field in V1. Each row starts with canonical
// uvarints for ID delta, epoch, base revision, state version and the gap
// from the state version to the view version. The first ID is absolute.
func (page compactMotionPage) encodeV2() ([]byte, error) {
	return page.encodeV2Width(motionPageWidth)
}

func (page compactMotionPage) encodeV2Width(width int) ([]byte, error) {
	if len(page.rows) == 0 || len(page.rows) > width {
		return nil, ErrMotionRecord
	}
	const typicalEntryBytes = 44
	raw := make([]byte, 0, motionPageHeaderBytes+typicalEntryBytes*len(page.rows))
	raw = binary.BigEndian.AppendUint32(raw, motionPageVersionV2)
	raw = binary.BigEndian.AppendUint32(raw, uint32(len(page.rows)))
	var previous foundation.EntityID
	for _, entry := range page.rows {
		if !entry.valid() || entry.id <= previous {
			return nil, ErrMotionRecord
		}
		raw = binary.AppendUvarint(raw, uint64(entry.id-previous))
		raw = binary.AppendUvarint(raw, uint64(entry.epoch))
		raw = binary.AppendUvarint(raw, uint64(entry.baseRevision))
		raw = binary.AppendUvarint(raw, uint64(entry.version))
		raw = binary.AppendUvarint(raw, uint64(entry.version-entry.viewVersion))
		raw = append(raw, entry.fence[:]...)
		raw = binary.BigEndian.AppendUint64(raw, math.Float64bits(entry.position.X))
		raw = binary.BigEndian.AppendUint64(raw, math.Float64bits(entry.position.Y))
		previous = entry.id
	}
	return raw, nil
}

func decodeCompactMotionPageV2(raw []byte, count int) (compactMotionPage, error) {
	if count <= 0 || count > WideMotionPageWidth ||
		len(raw) < motionPageV2MinEntryBytes*count || len(raw) > motionPageV2MaxEntryBytes*count {
		return compactMotionPage{}, ErrMotionRecord
	}
	page := compactMotionPage{rows: make([]compactMotionEntry, count)}
	var previous uint64
	for i := range page.rows {
		var fields [5]uint64
		for field := range fields {
			value, size := binary.Uvarint(raw)
			// An overlong encoding has a zero high group. Uvarint
			// reports truncation and uint64 overflow separately.
			if size <= 0 || (size > 1 && raw[size-1] == 0) {
				return compactMotionPage{}, ErrMotionRecord
			}
			fields[field], raw = value, raw[size:]
		}
		delta, epoch, baseRevision, version, gap := fields[0], fields[1], fields[2], fields[3], fields[4]
		if delta == 0 || delta > math.MaxUint64-previous || baseRevision == 0 || baseRevision > math.MaxInt64 ||
			gap >= version || len(raw) < motionPageV2FixedEntryBytes {
			return compactMotionPage{}, ErrMotionRecord
		}
		entry := &page.rows[i]
		entry.id = foundation.EntityID(previous + delta)
		entry.epoch = foundation.Epoch(epoch)
		entry.baseRevision = int64(baseRevision)
		copy(entry.fence[:], raw[:16])
		entry.position = foundation.Vec2{
			X: math.Float64frombits(binary.BigEndian.Uint64(raw[16:24])),
			Y: math.Float64frombits(binary.BigEndian.Uint64(raw[24:32])),
		}
		entry.version = foundation.Version(version)
		entry.viewVersion = foundation.Version(version - gap)
		if !entry.valid() {
			return compactMotionPage{}, ErrMotionRecord
		}
		raw = raw[motionPageV2FixedEntryBytes:]
		previous = uint64(entry.id)
	}
	if len(raw) != 0 {
		return compactMotionPage{}, ErrMotionRecord
	}
	return page, nil
}
