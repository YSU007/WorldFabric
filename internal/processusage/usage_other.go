//go:build !darwin && !linux

package processusage

func Self() (Sample, bool) { return Sample{}, false }
