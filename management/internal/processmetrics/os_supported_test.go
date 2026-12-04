//go:build darwin || linux

package processmetrics

import (
	"os"
	"runtime"
	"strconv"
	"syscall"
	"testing"

	v1 "distributed_world_engine/management/v1"
)

func TestOSProcessSamplesMatchNativeCounters(t *testing.T) {
	var before, after syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &before); err != nil {
		t.Fatal(err)
	}
	metrics := Append(nil, "test-process")
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &after); err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]v1.Metric, len(metrics))
	for _, metric := range metrics {
		byName[metric.Name] = metric
	}
	cpu := byName[v1.MetricProcessCPUTotal]
	total, err := strconv.ParseFloat(cpu.Value, 64)
	if err != nil || cpu.Source != "os.getrusage" || cpu.Unit != "cpu-second" || cpu.Type != "counter" || cpu.Scope != "test-process" ||
		total < float64(before.Utime.Nano()+before.Stime.Nano())/1e9 || total > float64(after.Utime.Nano()+after.Stime.Nano())/1e9 {
		t.Fatalf("CPU sample is outside the native counter window: %+v", cpu)
	}
	peak := byName[processPeakRSS]
	maximum, err := strconv.ParseUint(peak.Value, 10, 64)
	scale := uint64(1)
	if runtime.GOOS == "linux" {
		scale = 1024
	}
	if err != nil || peak.Source != cpu.Source || peak.Unit != "byte" || peak.Type != "gauge" || maximum == 0 ||
		maximum < uint64(before.Maxrss)*scale || maximum > uint64(after.Maxrss)*scale {
		t.Fatalf("peak resident size is outside the native counter window: %+v", peak)
	}
	resident, supported := byName[processRSS]
	if residentSource != "" {
		bytes, err := strconv.ParseUint(resident.Value, 10, 64)
		if !supported || err != nil || bytes == 0 || bytes%uint64(os.Getpagesize()) != 0 || resident.Source != residentSource ||
			resident.Unit != "byte" || resident.Type != "gauge" || resident.Scope != cpu.Scope || resident.SampledAt.Before(peak.SampledAt) {
			t.Fatalf("invalid process resident size sample: %+v", resident)
		}
	} else if supported {
		t.Fatalf("resident size was advertised on %s without an OS provider", runtime.GOOS)
	}
}
