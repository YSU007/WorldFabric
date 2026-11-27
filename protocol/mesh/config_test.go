package mesh

import (
	"fmt"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestConfigBoundsDurableTickParallelism(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	for _, tc := range []struct {
		value int
		valid bool
	}{{-1, false}, {0, true}, {1, true}, {32, true}, {33, false}} {
		t.Run(fmt.Sprint(tc.value), func(t *testing.T) {
			checked := config
			checked.DurableTickParallelism = tc.value
			if _, err := checked.Layout(); (err == nil) != tc.valid {
				t.Fatalf("expected valid=%t, error=%v", tc.valid, err)
			}
		})
	}
}

func TestConfigBoundsDurableMotionBatchSize(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
	}
	for _, tc := range []struct {
		value, effective int
	}{
		{-1, 0}, {0, 64}, {63, 0}, {64, 64}, {80, 80}, {94, 94}, {95, 0},
	} {
		t.Run(fmt.Sprint(tc.value), func(t *testing.T) {
			config.DurableMotionBatchSize = tc.value
			if _, err := config.Layout(); (err == nil) != (tc.effective != 0) {
				t.Fatalf("effective limit should be %d, validation error = %v", tc.effective, err)
			}
			if tc.effective != 0 && config.MotionBatchSize() != tc.effective {
				t.Fatalf("effective limit %d, want %d", config.MotionBatchSize(), tc.effective)
			}
		})
	}
}

func TestTargetCommitRequiresDurableHandoffBatch(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		DurableTargetCommit: true,
	}
	if _, err := config.Layout(); err == nil {
		t.Fatal("target commit was admitted without durable batching")
	}
	config.DurableHandoffBatch = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
}

func TestFusedWorkTickReadRequiresRevisionedWorkIndex(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		ScopedWorkIndex: true, FusedWorkTickRead: true,
	}
	if _, err := config.Layout(); err == nil {
		t.Fatal("fused work read was admitted without the revisioned work index")
	}
	config.RevisionedWorkIndex = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}

	config.RevisionHintedWorkRead = true
	config.FusedWorkTickRead = false
	if _, err := config.Layout(); err == nil {
		t.Fatal("revision hints were admitted without fused work reads")
	}
	config.FusedWorkTickRead = true
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
}

func TestBalanceFailoverRequiresAutomaticBalanceAndMemberLeases(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []Assignment{{Cell: "cell", Node: "node", Bounds: bounds}},
		Secret:      "peer", ClientToken: "client", AdminToken: "admin", ChunkSize: 16, IndexSize: 16,
		TickInterval: time.Second, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		BalanceFailover: true,
	}
	if _, err := config.Layout(); err == nil {
		t.Fatal("balance failover was admitted without an automatic balance interval")
	}
	config.BalanceLeader = "node"
	config.BalanceInterval = time.Second
	if _, err := config.Layout(); err == nil {
		t.Fatal("balance failover was admitted without member leases")
	}
	config.MemberLeaseTTL = 3 * time.Second
	if _, err := config.Layout(); err != nil {
		t.Fatal(err)
	}
}
