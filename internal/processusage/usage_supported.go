//go:build darwin || linux

package processusage

import (
	"runtime"
	"syscall"
)

// Self reports cumulative process CPU time and the operating system's
// lifetime peak resident memory. CPU time can exceed wall time.
func Self() (Sample, bool) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return Sample{}, false
	}
	user, system := usage.Utime.Nano(), usage.Stime.Nano()
	if user < 0 || system < 0 {
		return Sample{}, false
	}
	out := Sample{UserNS: user, SystemNS: system}
	if usage.Maxrss > 0 {
		out.PeakRSSBytes = uint64(usage.Maxrss)
		if runtime.GOOS == "linux" {
			out.PeakRSSBytes *= 1024
		}
	}
	return out, true
}
