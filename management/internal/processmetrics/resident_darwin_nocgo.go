//go:build darwin && !cgo

package processmetrics

const residentSource = ""

func residentBytes() (uint64, bool) {
	return 0, false
}
