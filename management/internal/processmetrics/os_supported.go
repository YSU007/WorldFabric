//go:build darwin || linux

package processmetrics

import (
	"runtime"
	"strconv"
	"syscall"
	"time"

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
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) == nil {
		sampledAt := time.Now().UTC()
		user, system := usage.Utime.Nano(), usage.Stime.Nano()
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
		if usage.Maxrss > 0 {
			peak := uint64(usage.Maxrss)
			if runtime.GOOS == "linux" {
				peak *= 1024
			}
			out = append(out, v1.Metric{Name: processPeakRSS, Scope: scope, Type: "gauge", Unit: "byte",
				Value: strconv.FormatUint(peak, 10), Source: "os.getrusage", SampledAt: sampledAt})
		}
	}
	if rss, ok := residentBytes(); ok {
		out = append(out, v1.Metric{Name: processRSS, Scope: scope, Type: "gauge", Unit: "byte",
			Value: strconv.FormatUint(rss, 10), Source: residentSource, SampledAt: time.Now().UTC()})
	}
	return out
}
