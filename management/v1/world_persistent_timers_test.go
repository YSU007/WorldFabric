package v1

import "testing"

func TestWorldPersistentTimerPopulationRequiresTheCommittedCellRoster(t *testing.T) {
	cells := []WorldCellPopulation{{Cell: "east", Worker: "east", SpatialCount: 1}, {Cell: "west", Worker: "west", AuthorityCount: 1}}
	cases := []struct {
		name       string
		persistent *WorldPersistentTimerPopulation
		local      *uint64
		valid      bool
	}{
		{name: "legacy sample", valid: true},
		{name: "exact", persistent: &WorldPersistentTimerPopulation{Total: 1, Cells: []WorldCellPersistentTimers{{Cell: "east", Count: 1}, {Cell: "west"}}}, valid: true},
		{name: "wrong total", persistent: &WorldPersistentTimerPopulation{Total: 2, Cells: []WorldCellPersistentTimers{{Cell: "east", Count: 1}, {Cell: "west"}}}},
		{name: "missing cell", persistent: &WorldPersistentTimerPopulation{Cells: []WorldCellPersistentTimers{{Cell: "east"}}}},
		{name: "wrong roster", persistent: &WorldPersistentTimerPopulation{Cells: []WorldCellPersistentTimers{{Cell: "west"}, {Cell: "east"}}}},
		{name: "dual semantic source", persistent: &WorldPersistentTimerPopulation{Cells: []WorldCellPersistentTimers{{Cell: "east"}, {Cell: "west"}}}, local: new(uint64)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sample := WorldSpaceSample{LogicalCount: 1, CellPopulations: cells, PersistentTimers: tc.persistent, PositionedTimers: tc.local}
			if got := sample.validCellPopulations(); got != tc.valid {
				t.Fatalf("validCellPopulations = %v; want %v", got, tc.valid)
			}
		})
	}
}
