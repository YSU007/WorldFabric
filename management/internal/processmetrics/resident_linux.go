package processmetrics

import (
	"io"
	"os"
	"strconv"
	"strings"
)

const residentSource = "os.procfs.statm"

func residentBytes() (uint64, bool) {
	file, err := os.Open("/proc/self/statm")
	if err != nil {
		return 0, false
	}
	defer file.Close()
	const limit = 256
	raw, err := io.ReadAll(io.LimitReader(file, limit))
	if err != nil || len(raw) == limit {
		return 0, false
	}
	fields := strings.Fields(string(raw))
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	pageSize := uint64(os.Getpagesize())
	if err != nil || pages > ^uint64(0)/pageSize {
		return 0, false
	}
	return pages * pageSize, true
}
