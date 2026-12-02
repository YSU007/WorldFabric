package meshnode

import (
	"fmt"
	"io"
	"sync/atomic"
)

type replicaSelectionCounters struct {
	scan  atomic.Uint64
	index atomic.Uint64
}

func (c *replicaSelectionCounters) record(indexed bool) {
	if indexed {
		c.index.Add(1)
		return
	}
	c.scan.Add(1)
}

func (c *loadCounters) writeReplicaSelectionMetrics(out io.Writer) {
	const name = "dwe_mesh_replica_selections_total"
	fmt.Fprintln(out, "# HELP "+name+" Public replica selection attempts by read path and selection method.")
	fmt.Fprintln(out, "# TYPE "+name+" counter")
	for _, row := range []struct {
		path     string
		counters *replicaSelectionCounters
	}{
		{"reset", &c.replicaResetSelection},
		{"local", &c.replicaLocalSelection},
	} {
		fmt.Fprintf(out, "%s{path=%q,mode=\"scan\"} %d\n", name, row.path, row.counters.scan.Load())
		fmt.Fprintf(out, "%s{path=%q,mode=\"index\"} %d\n", name, row.path, row.counters.index.Load())
	}
}
