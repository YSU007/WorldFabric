package authority

const baseWorkTickScratchRows = 16_384

// WorkTickScratch holds the record backing array for one synchronous Worker
// Tick. A caller owns it exclusively and must not copy it after first use.
// Reset releases all records after the Tick. The Worker may instead end a
// clean publication with RetainPublishedColdRows. The zero value needs no
// initialization.
type WorkTickScratch struct {
	records            []Record
	stampedColdEnabled bool
	stampedCold        *stampedColdPlan
	borrow             uint64
	retainedCold       *StampedColdLayout
	retainedFence      stampedColdScratchFence
}

// Reset invalidates borrowed Records and releases their nested references.
func (s *WorkTickScratch) Reset() {
	clear(s.records)
	s.records = s.records[:0]
	s.borrow++
	s.retainedCold = nil
	s.retainedFence = stampedColdScratchFence{}
}

// EnableStampedColdReuse allows one immutable, bounded layout to survive
// Reset. It is only reused with a fresh proof of unchanged cold slots.
func (s *WorkTickScratch) EnableStampedColdReuse() {
	s.stampedColdEnabled = true
}

type stampedColdScratchFence struct {
	cluster          uint64
	member, topology int64
}

func (f stampedColdScratchFence) valid() bool {
	return f.cluster != 0 && f.member > 0 && f.topology > 0
}

// RetainPublishedColdRows ends the current borrow after a successful Worker
// publication. The caller must have joined all users and left every proved
// cold slot unchanged. The next sample may consume the preserved scalar
// slots once, after verifying the same layout and controls. When this call
// returns false the caller still owns the borrow and should Reset it.
func (s *WorkTickScratch) RetainPublishedColdRows(sample WorkSnapshot) bool {
	layout := sample.stampedCold
	if layout == nil || !sample.scratchFence.valid() || s.stampedCold == nil || s.stampedCold.layout != layout ||
		sample.scratchBorrow != s.borrow || len(s.records) == 0 || len(s.records) != len(sample.Records) ||
		&s.records[0] != &sample.Records[0] {
		return false
	}
	for _, i := range layout.misses {
		s.records[i] = Record{}
	}
	s.borrow++
	s.retainedCold, s.retainedFence = layout, sample.scratchFence
	return true
}

func (s *WorkTickScratch) sampleStampedRecords(count, limit int, layout *StampedColdLayout, fence stampedColdScratchFence) ([]Record, bool) {
	if layout != nil && s.retainedCold == layout && s.retainedFence == fence && len(s.records) == count && cap(s.records) <= limit {
		s.retainedCold = nil
		s.retainedFence = stampedColdScratchFence{}
		s.borrow++
		return s.records[:count:count], true
	}
	return s.sampleRecords(count, limit), false
}

func (s *WorkTickScratch) sampleRecords(count, limit int) []Record {
	if s != nil {
		s.Reset()
		if cap(s.records) > limit {
			s.records = nil
		}
	}
	if s == nil || count == 0 || count > limit {
		return make([]Record, count)
	}
	if count > cap(s.records) {
		capacity := min(limit, max(count, cap(s.records)*2))
		s.records = make([]Record, count, capacity)
	} else {
		s.records = s.records[:count]
	}
	return s.records[:count:count]
}
