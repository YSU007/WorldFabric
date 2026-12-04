//go:build darwin && cgo

package processmetrics

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

func TestDarwinResidentSizeAgainstProcessSnapshot(t *testing.T) {
	readPS := func() uint64 {
		t.Helper()
		out, err := exec.Command("/bin/ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
		if err != nil {
			t.Fatal(err)
		}
		kib, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
		if err != nil || kib == 0 {
			t.Fatal(fmt.Errorf("invalid process RSS from ps: %q, %v", out, err))
		}
		return kib * 1024
	}
	before := readPS()
	current, ok := residentBytes()
	after := readPS()
	// Running ps can itself cause the test process to fault in additional pages.
	const allowance = 2 << 20
	if !ok || current+allowance < min(before, after) || current > max(before, after)+allowance {
		t.Fatalf("libproc %d bytes, ps snapshots %d and %d bytes", current, before, after)
	}
	t.Logf("libproc %d bytes, ps snapshots %d and %d bytes", current, before, after)
}
