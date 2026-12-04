package meshdir

import (
	"slices"

	"distributed_world_engine/engine/foundation"
)

type Inspection struct {
	Ready      bool
	Configured int
	Registered int
	Members    []foundation.NodeID
	Grants     int
}

// Inspect samples directory state without returning credentials or endpoints.
func (d *Directory) Inspect(memberLimit int) Inspection {
	d.mu.RLock()
	result := Inspection{Ready: !d.closed, Configured: len(d.nodes), Grants: len(d.authorities)}
	for id, entry := range d.nodes {
		if entry.current.Incarnation != "" {
			result.Registered++
			if len(result.Members) < memberLimit {
				result.Members = append(result.Members, id)
			}
		}
	}
	d.mu.RUnlock()
	slices.Sort(result.Members)
	return result
}
