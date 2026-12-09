package v1

import (
	"encoding/json"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestSpatialTileAuthorityCountsWirePresence(t *testing.T) {
	const authorities = "authorityCounts"
	for _, test := range []struct {
		name   string
		counts []SpatialAuthorityCount
		want   string
	}{
		{name: "not requested"},
		{name: "requested empty", counts: []SpatialAuthorityCount{}, want: "[]"},
		{name: "requested with owners", counts: []SpatialAuthorityCount{{NodeID: "west", Count: 1}}, want: `[{"nodeId":"west","count":"1"}]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			next := uint32(7)
			page := SpatialTilePage{AuthorityCounts: test.counts, Tiles: []SpatialTile{}, Revision: 42}
			region := SpatialRegionPage{
				SpatialTilePage: page, RegionBounds: foundation.Bounds{Max: foundation.Vec2{X: 10, Y: 5}},
				TileDepth: 3, Offset: 1, Next: &next,
			}
			for _, value := range []any{page, region} {
				fields := objectWire(t, value)
				if got := string(fields[authorities]); got != test.want {
					t.Errorf("%T: authorityCounts = %q, want %q", value, got, test.want)
				}
				if string(fields["revision"]) != `"42"` || string(fields["tiles"]) != "[]" {
					t.Errorf("%T: tile fields were lost: %v", value, fields)
				}
			}
			wire, err := json.Marshal(region)
			if err != nil {
				t.Fatal(err)
			}
			var decoded SpatialRegionPage
			if err := json.Unmarshal(wire, &decoded); err != nil {
				t.Fatal(err)
			}
			if decoded.RegionBounds != region.RegionBounds || decoded.TileDepth != region.TileDepth ||
				decoded.Offset != region.Offset || decoded.Next == nil || *decoded.Next != next {
				t.Fatalf("region paging fields changed: %+v", decoded)
			}
			if (decoded.AuthorityCounts == nil) != (test.counts == nil) {
				t.Fatalf("round trip changed authorityCounts presence: %+v", decoded.AuthorityCounts)
			}
		})
	}
}

func TestDebugObserverOptionalTimesWirePresence(t *testing.T) {
	stamp := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	const encodedTime = `"2026-01-02T03:04:05Z"`
	for _, test := range []struct {
		name    string
		missing any
		present any
		fields  []string
	}{
		{"lease", DebugObserver{}, DebugObserver{LeaseExpiresAt: stamp}, []string{"leaseExpiresAt"}},
		{"attempt", DebugObserverSampling{}, DebugObserverSampling{LastAttemptAt: stamp}, []string{"lastAttemptAt"}},
		{"density", DebugObserverDensity{}, DebugObserverDensity{OldestSampleAt: stamp, NewestSampleAt: stamp},
			[]string{"oldestSampleAt", "newestSampleAt"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			missing, present := objectWire(t, test.missing), objectWire(t, test.present)
			for _, name := range test.fields {
				if raw, ok := missing[name]; ok {
					t.Errorf("%s must be absent for a zero time, got %s", name, raw)
				}
				if got := string(present[name]); got != encodedTime {
					t.Errorf("%s = %q, want %q", name, got, encodedTime)
				}
			}
		})
	}
}

func objectWire(t *testing.T, value any) map[string]json.RawMessage {
	t.Helper()
	wire, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(wire, &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}
