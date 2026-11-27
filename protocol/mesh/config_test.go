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

func TestConfigBoundsDurableMotionParallelism(t *testing.T) {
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
	}{{-1, false}, {0, true}, {1, true}, {4, true}, {5, false}} {
		t.Run(fmt.Sprint(tc.value), func(t *testing.T) {
			checked := config
			checked.DurableMotionParallelism = tc.value
			if _, err := checked.Layout(); (err == nil) != tc.valid {
				t.Fatalf("expected valid=%t, error=%v", tc.valid, err)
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
