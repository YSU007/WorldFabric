package meshnode

import (
	"fmt"
	"io"
	"sync/atomic"
)

type eventProjectionMetrics struct {
	publications atomic.Uint64
	changes      atomic.Uint64
	rebuiltPages atomic.Uint64
	copiedRows   atomic.Uint64
}

func (m *eventProjectionMetrics) observe(changes, rebuiltPages, copiedRows int) {
	m.publications.Add(1)
	m.changes.Add(uint64(changes))
	m.rebuiltPages.Add(uint64(rebuiltPages))
	m.copiedRows.Add(uint64(copiedRows))
}

func (m *eventProjectionMetrics) writeMetrics(out io.Writer) {
	const metric = "dwe_world_event_projection_patch_total"
	io.WriteString(out, "# HELP "+metric+" V5 sparse replica patches and touched page copies. Full inventory refreshes and bootstrap are excluded.\n# TYPE "+metric+" counter\n")
	for _, item := range []struct {
		kind  string
		value *atomic.Uint64
	}{
		{"publications", &m.publications},
		{"changes", &m.changes},
		{"rebuilt_pages", &m.rebuiltPages},
		{"copied_rows", &m.copiedRows},
	} {
		fmt.Fprintf(out, "%s{kind=%q} %d\n", metric, item.kind, item.value.Load())
	}
}
