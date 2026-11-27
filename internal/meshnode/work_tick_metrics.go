package meshnode

import (
	"fmt"
	"io"
	"sync/atomic"

	"distributed_world_engine/internal/authority"
)

type workTickSampleMetrics struct {
	marker, canonical, local, fused             durationHistogram
	markerRows, requests, requestedKeys, values atomic.Uint64
	topologyProof, topologyStore                atomic.Uint64
	fusionAttempted, fusionUsed                 atomic.Uint64
	fusionLimited, fusionMiss                   atomic.Uint64
	deltaAttempted, deltaProved                 atomic.Uint64
	deltaFallback, deltaRows                    atomic.Uint64
}

func (m *workTickSampleMetrics) observeFusion(stats authority.WorkTickSampleStats) {
	if stats.FusionAttempted {
		m.fusionAttempted.Add(1)
		m.fused.observe(stats.FusionRead)
	}
	if stats.FusionUsed {
		m.fusionUsed.Add(1)
	}
	if stats.FusionLimited {
		m.fusionLimited.Add(1)
	}
	if stats.FusionMiss {
		m.fusionMiss.Add(1)
	}
	if stats.DeltaAttempted {
		m.deltaAttempted.Add(1)
		m.deltaRows.Add(uint64(stats.DeltaRows))
	}
	if stats.DeltaProved {
		m.deltaProved.Add(1)
	}
	if stats.DeltaFallback {
		m.deltaFallback.Add(1)
	}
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
		fusion    = "dwe_world_work_tick_fusion_total"
		delta     = "dwe_world_work_tick_marker_delta_total"
		deltaRows = "dwe_world_work_tick_marker_delta_rows_total"
	)
	io.WriteString(out, "# HELP "+durations+" Store adapter and local processing time per revisioned work sample attempt. Canonical time sums the serial exact reads.\n# TYPE "+durations+" histogram\n")
	writeDurationHistogram(out, durations, "stage", "marker_range", &m.marker)
	writeDurationHistogram(out, durations, "stage", "canonical_read", &m.canonical)
	writeDurationHistogram(out, durations, "stage", "decode_merge", &m.local)
	writeDurationHistogram(out, durations, "stage", "fused_read", &m.fused)

	io.WriteString(out, "# HELP "+items+" Marker rows and exact adapter request items, including controls fused into canonical batches.\n# TYPE "+items+" counter\n")
	fmt.Fprintf(out, "%s{kind=\"marker_rows\"} %d\n", items, m.markerRows.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_requests\"} %d\n", items, m.requests.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_requested_keys\"} %d\n", items, m.requestedKeys.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_values\"} %d\n", items, m.values.Load())

	io.WriteString(out, "# HELP "+topology+" Post-sample topology validation attempts by proof or separate store read.\n# TYPE "+topology+" counter\n")
	fmt.Fprintf(out, "%s{source=\"proof\"} %d\n", topology, m.topologyProof.Load())
	fmt.Fprintf(out, "%s{source=\"store\"} %d\n", topology, m.topologyStore.Load())

	used, limited, miss := m.fusionUsed.Load(), m.fusionLimited.Load(), m.fusionMiss.Load()
	io.WriteString(out, "# HELP "+fusion+" Mixed work reads attempted, used, limited by the backend, or missing required canonical rows.\n# TYPE "+fusion+" counter\n")
	fmt.Fprintf(out, "%s{outcome=\"attempted\"} %d\n", fusion, m.fusionAttempted.Load())
	fmt.Fprintf(out, "%s{outcome=\"used\"} %d\n", fusion, used)
	fmt.Fprintf(out, "%s{outcome=\"limited\"} %d\n", fusion, limited)
	fmt.Fprintf(out, "%s{outcome=\"miss\"} %d\n", fusion, miss)
	io.WriteString(out, "# HELP "+delta+" Fused delta marker reads attempted, proved complete, or retried with a full marker read.\n# TYPE "+delta+" counter\n")
	fmt.Fprintf(out, "%s{outcome=\"attempted\"} %d\n", delta, m.deltaAttempted.Load())
	fmt.Fprintf(out, "%s{outcome=\"proved\"} %d\n", delta, m.deltaProved.Load())
	fmt.Fprintf(out, "%s{outcome=\"fallback\"} %d\n", delta, m.deltaFallback.Load())
	io.WriteString(out, "# HELP "+deltaRows+" Filtered marker rows returned in successful delta reads.\n# TYPE "+deltaRows+" counter\n")
	fmt.Fprintf(out, "%s %d\n", deltaRows, m.deltaRows.Load())
}
