package load

import (
	"encoding/csv"
	"io"
	"strconv"
	"strings"
)

func (r Report) WriteCSV(output io.Writer) error {
	writer := csv.NewWriter(output)
	header := []string{
		"schema_version", "runtime", "goos", "goarch", "go_version", "world_entities", "viewport_entities",
		"active_movers", "consumers", "duration_ms", "interval_ms", "seed", "phase", "setup_ns", "elapsed_ns",
		"engine_ticks", "tick_p50_ns", "tick_p95_ns", "tick_p99_ns", "successful_pages", "complete_view_samples",
		"api_p50_ns", "api_p95_ns", "api_p99_ns", "json_body_bytes", "go_heap_before_bytes", "go_heap_after_bytes",
		"ws_payload_bytes", "ws_payload_bytes_per_second", "ws_snapshots", "ws_deltas", "ws_sample_lag_p50_ns", "ws_sample_lag_p95_ns", "ws_sample_lag_p99_ns", "scope_limitations",
		"runtime_observers", "aoi_radius", "aoi_pulls", "aoi_enters", "aoi_updates", "aoi_leaves", "layout",
	}
	if r.Config.aggregatePhases || r.Config.observerPhases || r.Config.managedObserverPhase {
		header = append(header, "complete_tile_samples", "spatial_tile_depth", "tile_payload_bytes", "tile_payload_bytes_per_second",
			"tile_snapshots", "tile_deltas", "tile_lag_p50_ns", "tile_lag_p95_ns", "tile_lag_p99_ns",
			"tick_schedule_lag_p50_ns", "tick_schedule_lag_p95_ns", "tick_schedule_lag_p99_ns",
			"os_process_cpu_ns", "os_process_lifetime_peak_rss_bytes", "process_allocated_bytes", "process_allocation_count",
			"process_goroutines_before", "process_goroutines_after")
	}
	if r.Config.observerPhases || r.Config.managedObserverPhase {
		header = append(header, "debug_samples", "debug_configuration_updates", "debug_enters", "debug_leaves",
			"debug_membership_p50_ns", "debug_membership_p95_ns", "debug_membership_p99_ns",
			"debug_configuration_p50_ns", "debug_configuration_p95_ns", "debug_configuration_p99_ns")
	}
	if r.Config.managedObserverPhase {
		header = append(header, "debug_sampling_cadence_ms")
	}
	if r.Config.combinedObservation {
		header = append(header, "viewport_replacements")
	}
	if err := writer.Write(header); err != nil {
		return err
	}
	integer := func(value int64) string { return strconv.FormatInt(value, 10) }
	platform := []string{r.Version, r.Runtime, r.GOOS, r.GOARCH, r.GoVersion, strconv.Itoa(r.Config.Entities),
		strconv.Itoa(r.Config.Visible), strconv.Itoa(r.Config.Movers), strconv.Itoa(r.Config.Consumers),
		strconv.Itoa(r.Config.DurationMS), strconv.Itoa(r.Config.IntervalMS), integer(r.Config.Seed)}
	for _, phase := range r.Phases {
		apiP50, apiP95, apiP99, bytes := "", "", "", ""
		if api := phase.ManagementLatency; api != nil {
			apiP50, apiP95, apiP99 = integer(api.P50NS), integer(api.P95NS), integer(api.P99NS)
		}
		if phase.JSONBodyBytes != nil {
			bytes = strconv.FormatUint(*phase.JSONBodyBytes, 10)
		}
		streamBytes, throughput, snapshots, deltas, streamP50, streamP95, streamP99 := "", "", "", "", "", "", ""
		if phase.StreamBytes != nil {
			streamBytes = strconv.FormatUint(*phase.StreamBytes, 10)
			snapshots, deltas = strconv.Itoa(phase.StreamSnapshots), strconv.Itoa(phase.StreamDeltas)
		}
		if phase.StreamBytesPerSecond != nil {
			throughput = strconv.FormatUint(*phase.StreamBytesPerSecond, 10)
		}
		if lag := phase.StreamLag; lag != nil {
			streamP50, streamP95, streamP99 = integer(lag.P50NS), integer(lag.P95NS), integer(lag.P99NS)
		}
		row := append(append([]string{}, platform...), phase.Mode, integer(phase.SetupNS), integer(phase.ElapsedNS), strconv.Itoa(phase.EngineTicks),
			integer(phase.TickLatency.P50NS), integer(phase.TickLatency.P95NS), integer(phase.TickLatency.P99NS),
			strconv.Itoa(phase.PageRequests), strconv.Itoa(phase.ViewSamples), apiP50, apiP95, apiP99, bytes,
			strconv.FormatUint(phase.HeapBeforeBytes, 10), strconv.FormatUint(phase.HeapAfterBytes, 10),
			streamBytes, throughput, snapshots, deltas, streamP50, streamP95, streamP99, strings.Join(r.Limitations, " "))
		if aoi := phase.RuntimeObservers; aoi != nil {
			row = append(row, strconv.Itoa(aoi.Observers), strconv.Itoa(aoi.Radius), strconv.Itoa(aoi.Pulls),
				strconv.Itoa(aoi.Enters), strconv.Itoa(aoi.Updates), strconv.Itoa(aoi.Leaves))
		} else {
			row = append(row, "", "", "", "", "", "")
		}
		row = append(row, r.Config.Layout)
		if r.Config.aggregatePhases || r.Config.observerPhases || r.Config.managedObserverPhase {
			row = append(row, strconv.Itoa(phase.TileSamples), strconv.Itoa(int(phase.SpatialTileDepth)))
			if tiles := phase.TileStream; tiles != nil {
				row = append(row, strconv.FormatUint(tiles.PayloadBytes, 10), strconv.FormatUint(tiles.PayloadBytesPerSecond, 10),
					strconv.Itoa(tiles.Snapshots), strconv.Itoa(tiles.Deltas), integer(tiles.SampleLag.P50NS),
					integer(tiles.SampleLag.P95NS), integer(tiles.SampleLag.P99NS))
			} else {
				row = append(row, "", "", "", "", "", "", "")
			}
			if lag := phase.TickSchedulingLag; lag != nil {
				row = append(row, integer(lag.P50NS), integer(lag.P95NS), integer(lag.P99NS))
			} else {
				row = append(row, "", "", "")
			}
			if stats := phase.Process; stats != nil {
				cpu, rss := "", ""
				if stats.CPUTimeNS != nil {
					cpu = integer(*stats.CPUTimeNS)
				}
				if stats.LifetimePeakRSS > 0 {
					rss = strconv.FormatUint(stats.LifetimePeakRSS, 10)
				}
				row = append(row, cpu, rss, strconv.FormatUint(stats.AllocatedBytes, 10), strconv.FormatUint(stats.Allocations, 10),
					strconv.Itoa(stats.GoroutinesBefore), strconv.Itoa(stats.GoroutinesAfter))
			} else {
				row = append(row, "", "", "", "", "", "")
			}
		}
		if r.Config.observerPhases || r.Config.managedObserverPhase {
			if debug := phase.DebugObserver; debug != nil {
				writes := []string{"", "", ""}
				if measured := debug.Configuration; measured != nil {
					writes = []string{integer(measured.P50NS), integer(measured.P95NS), integer(measured.P99NS)}
				}
				row = append(row, strconv.Itoa(debug.Samples), strconv.Itoa(debug.Updates), strconv.Itoa(debug.Enters), strconv.Itoa(debug.Leaves),
					integer(debug.Reconciliation.P50NS), integer(debug.Reconciliation.P95NS), integer(debug.Reconciliation.P99NS))
				row = append(row, writes...)
			} else {
				row = append(row, make([]string, 10)...)
			}
		}
		if r.Config.managedObserverPhase {
			cadence := ""
			if debug := phase.DebugObserver; debug != nil && debug.CadenceMS != 0 {
				cadence = strconv.Itoa(debug.CadenceMS)
			}
			row = append(row, cadence)
		}
		if r.Config.combinedObservation {
			row = append(row, strconv.Itoa(phase.ViewportReplacements))
		}
		if err := writer.Write(row); err != nil {
			return err
		}
	}
	writer.Flush()
	return writer.Error()
}
