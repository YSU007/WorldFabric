//go:build darwin || linux

package processmetrics

import (
	"strconv"
	"time"

	"distributed_world_engine/internal/processusage"
	v1 "distributed_world_engine/management/v1"
)

const (
	processCPUUser   = "runtime.process.cpu.user_seconds"
	processCPUSystem = "runtime.process.cpu.system_seconds"
	processPeakRSS   = "runtime.process.memory.peak_rss"
	processRSS       = "runtime.process.memory.rss"
)

func osMetricNames() []string {
	names := []string{processCPUUser, processCPUSystem, v1.MetricProcessCPUTotal, processPeakRSS}
	if residentSource != "" {
		names = append(names, processRSS)
	}
	return names
}

func appendOSMetrics(out []v1.Metric, scope string) []v1.Metric {
	if usage, ok := processusage.Self(); ok {
		sampledAt := time.Now().UTC()
		user, system := usage.UserNS, usage.SystemNS
		for _, counter := range []struct {
			name  string
			nanos int64
		}{{processCPUUser, user}, {processCPUSystem, system}, {v1.MetricProcessCPUTotal, user + system}} {
			if counter.nanos < 0 {
				continue
			}
			out = append(out, v1.Metric{Name: counter.name, Scope: scope, Type: "counter", Unit: "cpu-second",
				Value:  strconv.FormatFloat(time.Duration(counter.nanos).Seconds(), 'f', 6, 64),
				Source: "os.getrusage", SampledAt: sampledAt})
		}
		if usage.PeakRSSBytes > 0 {
			out = append(out, v1.Metric{Name: processPeakRSS, Scope: scope, Type: "gauge", Unit: "byte",
				Value: strconv.FormatUint(usage.PeakRSSBytes, 10), Source: "os.getrusage", SampledAt: sampledAt})
		}
	}
	if rss, ok := residentBytes(); ok {
		out = append(out, v1.Metric{Name: processRSS, Scope: scope, Type: "gauge", Unit: "byte",
			Value: strconv.FormatUint(rss, 10), Source: residentSource, SampledAt: time.Now().UTC()})
	}
	return out
}
