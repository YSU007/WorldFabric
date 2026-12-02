package meshnode

import (
	"slices"

	"distributed_world_engine/internal/authority"
)

// tickPublicationRows carries the local Tick's classification across its write
// and publication boundary. A cold acknowledgement identifies the exact slot
// it replaced. An unknown outcome cannot authorize a partial reuse.
type tickPublicationRows struct {
	classified bool
	uncertain  bool
	dirty      []int
}

func tickRowsAfterMotion(work authority.WorkSnapshot, cold []tickVelocityCommit, err error) tickPublicationRows {
	if err != nil {
		return tickPublicationRows{uncertain: true}
	}
	if work.StampedColdPublication() == (authority.StampedColdPublication{}) {
		return tickPublicationRows{}
	}
	if len(cold) > maxTickVelocityClaim {
		return tickPublicationRows{uncertain: true}
	}
	var dirty []int
	if len(cold) != 0 {
		dirty = make([]int, 0, len(cold))
	}
	for _, commit := range cold {
		i := commit.recordIndex
		if i < 0 || i >= len(work.Records) || commit.request == nil ||
			work.Records[i].Authority != commit.owner || work.Indexed[i] != commit.owner.Entity ||
			commit.owner.Entity != commit.request.input.Command.Target {
			return tickPublicationRows{uncertain: true}
		}
		dirty = append(dirty, i)
	}
	slices.Sort(dirty)
	if len(slices.Compact(dirty)) != len(dirty) {
		return tickPublicationRows{uncertain: true}
	}
	return tickPublicationRows{classified: true, dirty: dirty}
}

// next includes both the original noncold spans and acknowledged dirty slots.
func (r tickPublicationRows) next(work *authority.WorkSnapshot, from int) (int, int) {
	if !r.classified {
		return from, len(work.Records)
	}
	start, end := work.NextPreMotionSpan(from)
	i, _ := slices.BinarySearch(r.dirty, from)
	if i < len(r.dirty) && r.dirty[i] < start {
		return r.dirty[i], r.dirty[i] + 1
	}
	return start, end
}
