package authority

import (
	"maps"

	"distributed_world_engine/engine/foundation"
)

const coldWorkShardCount = 128

type coldWorkShards struct {
	rows         [coldWorkShardCount]map[foundation.EntityID]cachedWorkRow
	encodedBytes [coldWorkShardCount]int
	shared       [coldWorkShardCount / 64]uint64
	count        int
	copied       int // Rows copied to detach shared buckets during admission.
}

func coldWorkShard(id foundation.EntityID) int {
	return int((id ^ id>>7 ^ id>>14) & (coldWorkShardCount - 1))
}

func (s *coldWorkShards) row(id foundation.EntityID) (cachedWorkRow, bool) {
	entry, found := s.rows[coldWorkShard(id)][id]
	return entry, found
}

func (s *coldWorkShards) add(id foundation.EntityID, entry cachedWorkRow) {
	shard := coldWorkShard(id)
	rows := s.rows[shard]
	if rows == nil {
		rows = make(map[foundation.EntityID]cachedWorkRow)
	} else if bit := uint64(1) << (shard % 64); s.shared[shard/64]&bit != 0 {
		s.copied += len(rows)
		rows = maps.Clone(rows)
		s.shared[shard/64] &^= bit
	}
	if _, exists := rows[id]; !exists {
		s.count++
	}
	rows[id], s.rows[shard] = entry, rows
	s.encodedBytes[shard] += entry.size
}

// retain shares only buckets whose every row independently passed the same
// sample's marker and lifecycle checks. Exact indices are sorted and include
// all misses, so the second pass copies only accepted rows in changed buckets.
func (s *coldWorkShards) retain(previous *coldWorkShards, accepted *[coldWorkShardCount]uint32,
	ids []foundation.EntityID, exact []int,
) (shared, copied, encodedBytes int) {
	var partial [coldWorkShardCount]bool
	for shard, count := range accepted {
		if count == 0 {
			continue
		}
		s.count += int(count)
		if int(count) == len(previous.rows[shard]) {
			s.rows[shard] = previous.rows[shard]
			s.encodedBytes[shard] = previous.encodedBytes[shard]
			encodedBytes += s.encodedBytes[shard]
			s.shared[shard/64] |= uint64(1) << (shard % 64)
			shared++
		} else {
			s.rows[shard] = make(map[foundation.EntityID]cachedWorkRow, int(count))
			partial[shard] = true
			copied += int(count)
		}
	}
	if copied != 0 {
		miss := 0
		for i, id := range ids {
			if miss < len(exact) && exact[miss] == i {
				miss++
				continue
			}
			if shard := coldWorkShard(id); partial[shard] {
				entry := previous.rows[shard][id]
				s.rows[shard][id] = entry
				s.encodedBytes[shard] += entry.size
				encodedBytes += entry.size
			}
		}
	}
	return shared, copied, encodedBytes
}
