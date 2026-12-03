// Package ghost stores versioned, read-only views of entities owned by other cells.
package ghost

import (
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
)

var (
	ErrInvalidReplica    = errors.New("invalid ghost replica")
	ErrAuthorityConflict = errors.New("different ghost owners at the same epoch")
)

type Replica struct {
	Owner foundation.CellID
	Epoch foundation.Epoch
	View  entity.View
}

// Table owns its spatial index and component copies. Its owning Cell
// serializes all operations. Subscription ordering and deletes across a
// transport belong to the caller.
type Table struct {
	index   spatial.Index
	entries map[foundation.EntityID]Replica
}

// New takes ownership of a dedicated, empty spatial index.
func New(index spatial.Index) *Table {
	return &Table{index: index, entries: make(map[foundation.EntityID]Replica)}
}

// Upsert installs a complete public view. A higher epoch supersedes the
// current baseline. Within an epoch only the owner's newer views can advance it.
func (t *Table) Upsert(replica Replica) (bool, error) {
	if !replica.Valid() {
		return false, ErrInvalidReplica
	}

	id := replica.View.ID
	previous, exists := t.entries[id]
	if exists {
		if replica.Epoch < previous.Epoch {
			return false, nil
		}
		if replica.Epoch == previous.Epoch {
			if replica.Owner != previous.Owner {
				return false, ErrAuthorityConflict
			}
			if replica.View.Version <= previous.View.Version {
				return false, nil
			}
		}
		if replica.View.Position != previous.View.Position {
			if err := t.index.Move(id, replica.View.Position); err != nil {
				return false, err
			}
		}
	} else if err := t.index.Insert(id, replica.View.Position); err != nil {
		return false, err
	}

	t.entries[id] = replica.Clone()
	return true, nil
}

// Remove removes only the named authority's current replica.
func (t *Table) Remove(id foundation.EntityID, owner foundation.CellID, epoch foundation.Epoch) (bool, error) {
	if id == 0 || owner == "" || epoch == 0 {
		return false, ErrInvalidReplica
	}
	current, exists := t.entries[id]
	if !exists || current.Owner != owner || current.Epoch != epoch {
		return false, nil
	}
	if err := t.index.Remove(id); err != nil {
		return false, err
	}
	delete(t.entries, id)
	return true, nil
}

func (t *Table) Get(id foundation.EntityID) (Replica, bool) {
	replica, exists := t.entries[id]
	return replica.Clone(), exists
}

// Query appends matching entity IDs in unspecified order.
func (t *Table) Query(dst []foundation.EntityID, bounds foundation.Bounds) []foundation.EntityID {
	return t.index.Query(dst, bounds)
}

// Valid reports whether the public replica satisfies the wire constraints.
func (r Replica) Valid() bool {
	view := r.View
	if r.Owner == "" || r.Epoch == 0 || view.ID == 0 || view.Version == 0 ||
		view.Kind == "" || len(view.Kind) > 128 || !view.Position.Valid() {
		return false
	}
	for key, value := range view.Components {
		if key == "" || len(key) > 128 || len(value) > entity.MaxComponentBytes {
			return false
		}
	}
	return true
}

// Clone returns a replica with an independent copy of its components.
func (r Replica) Clone() Replica {
	r.View = r.View.Clone()
	return r
}

// Metadata returns the replica identity and kinematics without component data.
func (t *Table) Metadata(id foundation.EntityID) (Replica, bool) {
	replica, ok := t.entries[id]
	replica.View.Components = nil
	return replica, ok
}

func (t *Table) Len() int { return len(t.entries) }
