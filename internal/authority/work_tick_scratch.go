package authority

const baseWorkTickScratchRows = 16_384

// WorkTickScratch holds the record backing array for one synchronous Worker
// Tick. A caller owns it exclusively and must not copy it after first use.
// Reset releases all records after the Tick and before handing it to another
// Tick. The zero value needs no initialization.
type WorkTickScratch struct {
	records            []Record
	stampedColdEnabled bool
	stampedCold        *stampedColdPlan
}

// Reset invalidates borrowed Records and releases their nested references.
func (s *WorkTickScratch) Reset() {
	clear(s.records)
	s.records = s.records[:0]
}

// EnableStampedColdReuse allows one immutable, bounded layout to survive
// Reset. It is only reused with a fresh proof of the same marker array.
func (s *WorkTickScratch) EnableStampedColdReuse() {
	s.stampedColdEnabled = true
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
