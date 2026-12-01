package meshnode

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

func TestWorkerMetricsIdentityEscapesLabels(t *testing.T) {
	node := &Node{
		config: mesh.Config{World: "world\"a", Space: "space\\b\n二"},
		member: mesh.Member{Node: "node-c", Cell: "cell-d", Incarnation: "incarnation-e"},
		cache:  meshreplica.NewCache(1, time.Second),
	}
	var output bytes.Buffer
	node.WriteMetrics(&output)
	want := `dwe_world_worker_info{world="world\"a",space="space\\b\n二",node="node-c",cell="cell-d",incarnation="incarnation-e"} 1`
	samples := 0
	for _, line := range strings.Split(output.String(), "\n") {
		if strings.HasPrefix(line, "dwe_world_worker_info") {
			samples++
			if line != want {
				t.Fatalf("Worker identity = %q, want %q", line, want)
			}
		}
	}
	if samples != 1 || !strings.Contains(output.String(), "\ndwe_world_ticks_total 0\n") {
		t.Fatalf("identity samples = %d, tick counter = %q", samples, output.String())
	}
}

func TestWorkerTickCatchupExportsOneSamplePerSeries(t *testing.T) {
	node := &Node{
		config: mesh.Config{WorkerTickCatchup: true},
		cache:  meshreplica.NewCache(1, time.Second),
	}
	var output bytes.Buffer
	node.WriteMetrics(&output)
	for _, sample := range []string{
		"\ndwe_world_tick_catchup_max_retained 2\n",
		"\ndwe_world_tick_catchup_deadlines_total{outcome=\"retained\"} 0\n",
		"\ndwe_world_tick_catchup_deadlines_total{outcome=\"skipped\"} 0\n",
	} {
		if count := strings.Count(output.String(), sample); count != 1 {
			t.Fatalf("sample %q exported %d times", sample, count)
		}
	}
}
