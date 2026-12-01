package authority

import (
	"encoding/binary"
	"math"
	"math/bits"

	"distributed_world_engine/engine/foundation"
)

const (
	experimentalMotionPageV3 = 3
	motionV3MetadataBytes    = 2
	motionV3FenceBytes       = 16
	motionV3ColumnCount      = 4
)

type motionV3ColumnMode byte

const (
	motionV3Plain motionV3ColumnMode = iota
	motionV3Constant
	motionV3Offset
)

type motionV3Column struct {
	mode motionV3ColumnMode
	base uint64
}

// encodeExperimentalMotionPage reports how many bytes the V3 encoding saves
// relative to V2, including the entire header. Zero means byte-identical V2.
func (page compactMotionPage) encodeExperimentalMotionPage(width int) ([]byte, uint64, error) {
	if width <= 0 || width > WideMotionPageWidth || len(page.rows) == 0 || len(page.rows) > width {
		return nil, 0, ErrMotionRecord
	}
	var low, high [motionV3ColumnCount]uint64
	var plainSizes [motionV3ColumnCount]int
	var varyingBits [2]uint64
	first := motionV3Coordinates(page.rows[0])
	var previous foundation.EntityID
	v2Size := motionPageHeaderBytes + motionPageV2FixedEntryBytes*len(page.rows)
	for i, row := range page.rows {
		if !row.valid() || row.id <= previous {
			return nil, 0, ErrMotionRecord
		}
		v2Size += motionV3VarintBytes(uint64(row.id - previous))
		previous = row.id
		for column, value := range motionV3Integers(row) {
			if i == 0 {
				low[column], high[column] = value, value
			} else {
				low[column], high[column] = min(low[column], value), max(high[column], value)
			}
			plainSizes[column] += motionV3VarintBytes(value)
		}
		for axis, coordinate := range motionV3Coordinates(row) {
			varyingBits[axis] |= first[axis] ^ coordinate
		}
	}
	var offsetSizes [motionV3ColumnCount]int
	var needsOffsetScan byte
	for i, smallest := range low {
		if smallest == 0 || smallest == high[i] || motionV3VarintBytes(smallest)+len(page.rows) >= plainSizes[i] {
			continue
		}
		if high[i]-smallest < 128 {
			offsetSizes[i] = len(page.rows)
		} else {
			needsOffsetScan |= 1 << i
		}
	}
	if needsOffsetScan != 0 {
		for _, row := range page.rows {
			for column, value := range motionV3Integers(row) {
				if needsOffsetScan&(1<<column) != 0 {
					offsetSizes[column] += motionV3VarintBytes(value - low[column])
				}
			}
		}
	}
	var columns [motionV3ColumnCount]motionV3Column
	var columnModes byte
	v3Size := v2Size + motionV3MetadataBytes
	for i, plainSize := range plainSizes {
		baseSize := motionV3VarintBytes(low[i])
		if low[i] == high[i] && baseSize < plainSize {
			columns[i] = motionV3Column{mode: motionV3Constant, base: low[i]}
			v3Size -= plainSize - baseSize
		} else if low[i] != 0 && offsetSizes[i] != 0 && offsetSizes[i]+baseSize < plainSize {
			columns[i] = motionV3Column{mode: motionV3Offset, base: low[i]}
			v3Size -= plainSize - offsetSizes[i] - baseSize
		}
		columnModes |= byte(columns[i].mode) << (2 * i)
		v2Size += plainSize
		v3Size += plainSize
	}
	prefix := [2]int{bits.LeadingZeros64(varyingBits[0]) / 8, bits.LeadingZeros64(varyingBits[1]) / 8}
	v3Size -= (prefix[0] + prefix[1]) * (len(page.rows) - 1)
	if v3Size >= v2Size {
		raw, err := page.encodeV2Width(width)
		return raw, 0, err
	}

	// The header declares four integer column modes and the number of
	// shared high bytes of each coordinate. Integer bases precede the
	// coordinate prefixes. All remaining fields follow in entity order.
	raw := make([]byte, 0, v3Size)
	raw = binary.BigEndian.AppendUint32(raw, experimentalMotionPageV3)
	raw = binary.BigEndian.AppendUint32(raw, uint32(len(page.rows)))
	raw = append(raw, columnModes, byte(prefix[0]<<4|prefix[1]))
	for _, column := range columns {
		if column.mode != motionV3Plain {
			raw = binary.AppendUvarint(raw, column.base)
		}
	}
	var word [8]byte
	for axis, coordinate := range first {
		binary.BigEndian.PutUint64(word[:], coordinate)
		raw = append(raw, word[:prefix[axis]]...)
	}
	previous = 0
	for _, row := range page.rows {
		raw = binary.AppendUvarint(raw, uint64(row.id-previous))
		for i, value := range motionV3Integers(row) {
			if columns[i].mode != motionV3Constant {
				raw = binary.AppendUvarint(raw, value-columns[i].base)
			}
		}
		raw = append(raw, row.fence[:]...)
		for axis, coordinate := range motionV3Coordinates(row) {
			binary.BigEndian.PutUint64(word[:], coordinate)
			raw = append(raw, word[prefix[axis]:]...)
		}
		previous = row.id
	}
	return raw, uint64(v2Size - len(raw)), nil
}

func motionV3Integers(row compactMotionEntry) [motionV3ColumnCount]uint64 {
	return [motionV3ColumnCount]uint64{uint64(row.epoch), uint64(row.baseRevision), uint64(row.version), uint64(row.version - row.viewVersion)}
}

func motionV3Coordinates(row compactMotionEntry) [2]uint64 {
	return [2]uint64{math.Float64bits(row.position.X), math.Float64bits(row.position.Y)}
}

func motionV3VarintBytes(value uint64) int {
	return (bits.Len64(value|1) + 6) / 7
}

// decodeExperimentalMotionPage accepts V3 and its byte-identical V2
// fallback. Only stores admitted by the distinct V3 mode use it.
func decodeExperimentalMotionPage(raw []byte, width int) (compactMotionPage, error) {
	if width <= 0 || width > WideMotionPageWidth || len(raw) < motionPageHeaderBytes {
		return compactMotionPage{}, ErrMotionRecord
	}
	switch binary.BigEndian.Uint32(raw) {
	case motionPageVersionV2:
		return decodeCompactMotionPageWidth(raw, width)
	case experimentalMotionPageV3:
	default:
		return compactMotionPage{}, ErrMotionRecord
	}
	count := binary.BigEndian.Uint32(raw[4:])
	if count == 0 || count > uint32(width) || len(raw) < motionPageHeaderBytes+motionV3MetadataBytes {
		return compactMotionPage{}, ErrMotionRecord
	}
	raw = raw[motionPageHeaderBytes:]
	columnModes, coordinateWidths := raw[0], raw[1]
	raw = raw[motionV3MetadataBytes:]
	var columns [motionV3ColumnCount]motionV3Column
	var integerBytes int
	for i := range columns {
		mode := motionV3ColumnMode(columnModes >> (2 * i) & 3)
		if mode > motionV3Offset {
			return compactMotionPage{}, ErrMotionRecord
		}
		columns[i].mode = mode
		if mode != motionV3Plain {
			base, ok := readMotionV3Varint(&raw)
			if !ok || (mode == motionV3Offset && base == 0) {
				return compactMotionPage{}, ErrMotionRecord
			}
			columns[i].base = base
		}
		if mode != motionV3Constant {
			integerBytes++
		}
	}
	prefix := [2]int{int(coordinateWidths >> 4), int(coordinateWidths & 15)}
	var coordinates [2][8]byte
	for axis, size := range prefix {
		if size > len(coordinates[axis]) || size > len(raw) {
			return compactMotionPage{}, ErrMotionRecord
		}
		copy(coordinates[axis][:size], raw[:size])
		raw = raw[size:]
	}
	coordinateBytes := 16 - prefix[0] - prefix[1]
	fixedBytes := motionV3FenceBytes + coordinateBytes
	minBytes := fixedBytes + integerBytes + 1 // At least one ID-delta byte.
	maxBytes := fixedBytes + (integerBytes+1)*binary.MaxVarintLen64
	if len(raw) < minBytes*int(count) || len(raw) > maxBytes*int(count) {
		return compactMotionPage{}, ErrMotionRecord
	}
	page := compactMotionPage{rows: make([]compactMotionEntry, int(count))}
	var previous uint64
	for i := range page.rows {
		delta, ok := readMotionV3Varint(&raw)
		if !ok || delta == 0 || delta > math.MaxUint64-previous {
			return compactMotionPage{}, ErrMotionRecord
		}
		var fields [motionV3ColumnCount]uint64
		for col, column := range columns {
			fields[col] = column.base
			if column.mode != motionV3Constant {
				value, ok := readMotionV3Varint(&raw)
				if !ok || value > math.MaxUint64-column.base {
					return compactMotionPage{}, ErrMotionRecord
				}
				fields[col] += value
			}
		}
		if fields[1] == 0 || fields[1] > math.MaxInt64 || fields[3] >= fields[2] || len(raw) < fixedBytes {
			return compactMotionPage{}, ErrMotionRecord
		}
		row := &page.rows[i]
		row.id, row.epoch = foundation.EntityID(previous+delta), foundation.Epoch(fields[0])
		row.baseRevision = int64(fields[1])
		row.version, row.viewVersion = foundation.Version(fields[2]), foundation.Version(fields[2]-fields[3])
		copy(row.fence[:], raw[:motionV3FenceBytes])
		raw = raw[motionV3FenceBytes:]
		for axis, skip := range prefix {
			length := len(coordinates[axis]) - skip
			copy(coordinates[axis][skip:], raw[:length])
			raw = raw[length:]
		}
		row.position.X = math.Float64frombits(binary.BigEndian.Uint64(coordinates[0][:]))
		row.position.Y = math.Float64frombits(binary.BigEndian.Uint64(coordinates[1][:]))
		if !row.valid() {
			return compactMotionPage{}, ErrMotionRecord
		}
		previous = uint64(row.id)
	}
	if len(raw) != 0 {
		return compactMotionPage{}, ErrMotionRecord
	}
	return page, nil
}

func readMotionV3Varint(raw *[]byte) (uint64, bool) {
	value, size := binary.Uvarint(*raw)
	if size <= 0 || (size > 1 && (*raw)[size-1] == 0) {
		return 0, false
	}
	*raw = (*raw)[size:]
	return value, true
}
