package meshnode

import (
	"fmt"
	"io"
	"sync/atomic"

	"distributed_world_engine/internal/authority"
)

type workTickSampleMetrics struct {
	marker, canonical, local                    durationHistogram
	markerRows, requests, requestedKeys, values atomic.Uint64
	topologyProof, topologyStore                atomic.Uint64
}

func (m *workTickSampleMetrics) observe(stats authority.WorkTickSampleStats, topologyAttempted, topologyFromProof bool) {
	m.marker.observe(stats.MarkerRead)
	m.canonical.observe(stats.CanonicalRead)
	m.local.observe(stats.DecodeMerge)
	m.markerRows.Add(uint64(stats.MarkerRows))
	m.requests.Add(uint64(stats.CanonicalRequests))
	m.requestedKeys.Add(uint64(stats.CanonicalRequestedKeys))
	m.values.Add(uint64(stats.CanonicalValues))
	if topologyAttempted {
		if topologyFromProof {
			m.topologyProof.Add(1)
		} else {
			m.topologyStore.Add(1)
		}
	}
}

func (m *workTickSampleMetrics) writeMetrics(out io.Writer) {
	const (
		durations = "dwe_world_work_tick_sample_stage_duration_seconds"
		items     = "dwe_world_work_tick_sample_items_total"
		topology  = "dwe_world_work_tick_sample_topology_total"
	)
	io.WriteString(out, "# HELP "+durations+" Store adapter and local processing time per revisioned work sample attempt. Canonical time sums the serial exact reads.\n# TYPE "+durations+" histogram\n")
	writeDurationHistogram(out, durations, "stage", "marker_range", &m.marker)
	writeDurationHistogram(out, durations, "stage", "canonical_read", &m.canonical)
	writeDurationHistogram(out, durations, "stage", "decode_merge", &m.local)

	io.WriteString(out, "# HELP "+items+" Marker rows and exact adapter request items, including controls fused into canonical batches.\n# TYPE "+items+" counter\n")
	fmt.Fprintf(out, "%s{kind=\"marker_rows\"} %d\n", items, m.markerRows.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_requests\"} %d\n", items, m.requests.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_requested_keys\"} %d\n", items, m.requestedKeys.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_values\"} %d\n", items, m.values.Load())

	io.WriteString(out, "# HELP "+topology+" Post-sample topology validation attempts by proof or separate store read.\n# TYPE "+topology+" counter\n")
	fmt.Fprintf(out, "%s{source=\"proof\"} %d\n", topology, m.topologyProof.Load())
	fmt.Fprintf(out, "%s{source=\"store\"} %d\n", topology, m.topologyStore.Load())
}
