package authority

import (
	"slices"
	"strings"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

const maxCommittedPopulationCells = 64

type CommittedCellPopulation struct {
	Cell               foundation.CellID
	Worker             foundation.NodeID
	Spatial, Authority uint64
	PersistentTimers   uint64
}

type committedCellCensus struct {
	layout   *partition.Fixed
	ordinals map[foundation.CellID]uint8
	counts   []CommittedCellPopulation // index zero represents no live placement
}

func newCommittedCellCensus(top topologySnapshot) *committedCellCensus {
	if len(top.Assignments) == 0 || len(top.Assignments) > maxCommittedPopulationCells {
		return nil
	}
	cells := make([]partition.Cell, 0, len(top.Assignments))
	workers := make(map[foundation.CellID]foundation.NodeID, len(top.Assignments))
	for _, assignment := range top.Assignments {
		if len(assignment.Cell) > 128 || !utf8.ValidString(string(assignment.Cell)) ||
			len(assignment.Node) > 256 || !utf8.ValidString(string(assignment.Node)) {
			return nil
		}
		cells = append(cells, partition.Cell{ID: assignment.Cell, Bounds: assignment.Bounds})
		workers[assignment.Cell] = assignment.Node
	}
	layout, err := partition.NewFixed(top.Bounds, cells)
	if err != nil {
		return nil
	}
	slices.SortFunc(cells, func(a, b partition.Cell) int { return strings.Compare(string(a.ID), string(b.ID)) })
	result := &committedCellCensus{layout: layout, ordinals: make(map[foundation.CellID]uint8, len(cells)),
		counts: make([]CommittedCellPopulation, 1, 1+len(cells))}
	for i, cell := range cells {
		result.ordinals[cell.ID] = uint8(i + 1)
		result.counts = append(result.counts, CommittedCellPopulation{Cell: cell.ID, Worker: workers[cell.ID]})
	}
	return result
}

func (p *committedCellCensus) change(before, after observedTileRecord) {
	if p == nil {
		return
	}
	if before.spatialOrdinal != after.spatialOrdinal {
		if before.spatialOrdinal != 0 {
			p.counts[before.spatialOrdinal].Spatial--
		}
		if after.spatialOrdinal != 0 {
			p.counts[after.spatialOrdinal].Spatial++
		}
	}
	if before.spatialOrdinal != after.spatialOrdinal || before.persistentTimers != after.persistentTimers {
		p.counts[before.spatialOrdinal].PersistentTimers -= uint64(before.persistentTimers)
		p.counts[after.spatialOrdinal].PersistentTimers += uint64(after.persistentTimers)
	}
	if before.authorityOrdinal != after.authorityOrdinal {
		if before.authorityOrdinal != 0 {
			p.counts[before.authorityOrdinal].Authority--
		}
		if after.authorityOrdinal != 0 {
			p.counts[after.authorityOrdinal].Authority++
		}
	}
}
