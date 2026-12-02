package authority

import (
	"maps"

	"distributed_world_engine/engine/foundation"
)

const coldWorkShardCount = 128

type coldWorkShards struct {
	rows         [coldWorkShardCount]map[foundation.EntityID]*cachedWorkRow
	encodedBytes [coldWorkShardCount]int
	shared       [coldWorkShardCount / 64]uint64
	count        int
	copied       int // Rows copied to detach shared buckets during writes.
	admitted     int
}

func coldWorkShard(id foundation.EntityID) int {
	return int((id ^ id>>7 ^ id>>14) & (coldWorkShardCount - 1))
}

func (s *coldWorkShards) row(id foundation.EntityID) (cachedWorkRow, bool) {
	if entry := s.ref(id); entry != nil {
		return *entry, true
	}
	return cachedWorkRow{}, false
}

func (s *coldWorkShards) ref(id foundation.EntityID) *cachedWorkRow {
	return s.rows[coldWorkShard(id)][id]
}

func (s *coldWorkShards) add(id foundation.EntityID, entry cachedWorkRow) {
	shard := coldWorkShard(id)
	rows := s.detach(shard)
	if rows == nil {
		rows = make(map[foundation.EntityID]*cachedWorkRow)
	}
	if _, exists := rows[id]; !exists {
		s.count++
	}
	rows[id], s.rows[shard] = &entry, rows
	s.encodedBytes[shard] += entry.size
	s.admitted++
}

// remove requires a previously checked key in this private successor.
func (s *coldWorkShards) remove(id foundation.EntityID) {
	shard := coldWorkShard(id)
	rows := s.detach(shard)
	s.encodedBytes[shard] -= rows[id].size
	s.count--
	delete(rows, id)
	if len(rows) == 0 {
		s.rows[shard] = nil
	}
}

func (s *coldWorkShards) detach(shard int) map[foundation.EntityID]*cachedWorkRow {
	rows := s.rows[shard]
	bit := uint64(1) << (shard % 64)
	if s.shared[shard/64]&bit != 0 {
		s.copied += len(rows)
		rows = maps.Clone(rows)
		s.rows[shard] = rows
		s.shared[shard/64] &^= bit
	}
	return rows
}

// The layout only supplies columns from the exact same immutable cache.
// Future canonical admissions still use copy-on-write buckets.
func (s *coldWorkShards) share(previous *coldWorkShards) int {
	s.rows, s.encodedBytes, s.count = previous.rows, previous.encodedBytes, previous.count
	var shared int
	for i, rows := range s.rows {
		if rows != nil {
			s.shared[i/64] |= uint64(1) << (i % 64)
			shared++
		}
	}
	return shared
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
			s.rows[shard] = make(map[foundation.EntityID]*cachedWorkRow, int(count))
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
