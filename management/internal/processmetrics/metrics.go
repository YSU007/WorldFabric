// Package processmetrics projects Go Runtime and operating system measurements into Management v1.
package processmetrics

import (
	"runtime/metrics"
	"strconv"
	"time"

	v1 "distributed_world_engine/management/v1"
)

const maxPauseBuckets = 20

var instruments = [...]struct {
	path string
	name string
	unit string
	kind string
}{
	{"/cpu/classes/total:cpu-seconds", v1.MetricGoCPUAvailable, "cpu-second", "counter"},
	{"/cpu/classes/idle:cpu-seconds", v1.MetricGoCPUIdle, "cpu-second", "counter"},
	{"/cpu/classes/user:cpu-seconds", "runtime.go.cpu.user_seconds", "cpu-second", "counter"},
	{"/memory/classes/total:bytes", "runtime.go.memory.mapped", "byte", "gauge"},
	{"/memory/classes/heap/released:bytes", "runtime.go.memory.heap_released", "byte", "gauge"},
	{"/gc/heap/live:bytes", "runtime.go.memory.heap_live", "byte", "gauge"},
	{"/sched/goroutines:goroutines", "runtime.go.goroutines", "goroutine", "gauge"},
	{"/gc/cycles/total:gc-cycles", "runtime.go.gc.cycles", "cycle", "counter"},
	{"/sched/pauses/total/gc:seconds", "runtime.go.gc.pauses", "second", "histogram"},
}

func Names() []string {
	names := make([]string, 0, len(instruments))
	for _, instrument := range instruments {
		names = append(names, instrument.name)
	}
	return append(names, osMetricNames()...)
}

func Append(out []v1.Metric, scope string) []v1.Metric {
	var samples [len(instruments)]metrics.Sample
	for i, instrument := range instruments {
		samples[i].Name = instrument.path
	}
	metrics.Read(samples[:])
	at := time.Now().UTC()
	for i, instrument := range instruments {
		value := samples[i].Value
		item := v1.Metric{Name: instrument.name, Scope: scope, Unit: instrument.unit, Type: instrument.kind,
			Source: "go.runtime.metrics", SampledAt: at}
		switch value.Kind() {
		case metrics.KindUint64:
			item.Value = strconv.FormatUint(value.Uint64(), 10)
		case metrics.KindFloat64:
			item.Value = strconv.FormatFloat(value.Float64(), 'g', -1, 64)
		case metrics.KindFloat64Histogram:
			item.Value, item.Buckets = compactHistogram(value.Float64Histogram())
			if len(item.Buckets) == 0 {
				continue
			}
		default:
			// Older runtimes may not implement every instrument.
			continue
		}
		out = append(out, item)
	}
	return appendOSMetrics(out, scope)
}

func compactHistogram(histogram *metrics.Float64Histogram) (string, []v1.MetricBucket) {
	if len(histogram.Counts) == 0 || len(histogram.Buckets) != len(histogram.Counts)+1 {
		return "", nil
	}
	stride := (len(histogram.Counts) + maxPauseBuckets - 1) / maxPauseBuckets
	out := make([]v1.MetricBucket, 0, maxPauseBuckets)
	var total uint64
	for start := 0; start < len(histogram.Counts); start += stride {
		end := min(start+stride, len(histogram.Counts))
		var count uint64
		for _, samples := range histogram.Counts[start:end] {
			count += samples
		}
		total += count
		out = append(out, v1.MetricBucket{
			From:  strconv.FormatFloat(histogram.Buckets[start], 'g', -1, 64),
			To:    strconv.FormatFloat(histogram.Buckets[end], 'g', -1, 64),
			Count: strconv.FormatUint(count, 10),
		})
	}
	return strconv.FormatUint(total, 10), out
}
