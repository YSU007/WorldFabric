package v1

import (
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestWorldOverviewRequiresBoundedMoverCounts(t *testing.T) {
	zero, one, two := uint64(0), uint64(1), uint64(2)
	cases := []struct {
		name                          string
		revision                      uint64
		scheduled, planned, committed *uint64
		valid                         bool
	}{
		{name: "legacy Space", valid: true},
		{name: "empty local plan queue", planned: &zero, valid: true},
		{name: "one scheduled mover", scheduled: &one, valid: true},
		{name: "one committed planned mover", revision: 4, planned: &one, valid: true},
		{name: "one committed velocity mover", revision: 4, committed: &one, valid: true},
		{name: "scheduled exceeds logical", scheduled: &two},
		{name: "planned exceeds logical", planned: &two},
		{name: "committed exceeds logical", revision: 4, committed: &two},
		{name: "committed without revision", committed: &zero},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			report := WorldOverview{
				InstanceID: "instance", WorldID: "world", Consistency: WorldOverviewSamples,
				Coverage: TileCoverageComplete, KnownCount: 1,
				Spaces: []WorldSpaceSample{{
					SpaceID: "map", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 20, Y: 20}},
					TopologyVersion: 1, LogicalCount: 1, SampledAt: time.Now(), Revision: tc.revision,
					ScheduledMovers: tc.scheduled, PlannedMovers: tc.planned, CommittedMovers: tc.committed,
				}},
			}
			if got := report.Matches("world", "instance"); got != tc.valid {
				t.Fatalf("World overview validity = %v, want %v", got, tc.valid)
			}
		})
	}
}
