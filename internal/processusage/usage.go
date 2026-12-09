// Package processusage measures operating system resources for the current process.
package processusage

type Sample struct {
	UserNS       int64
	SystemNS     int64
	PeakRSSBytes uint64
}
