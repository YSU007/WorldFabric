// Package meshdir implements the Phase 3 in-memory authority directory.
package meshdir

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrInvalid     = errors.New("invalid directory request")
	ErrNotFound    = errors.New("authority not found")
	ErrUnavailable = errors.New("authority unavailable")
	ErrConflict    = errors.New("directory conflict")
)

type node struct {
	cell    foundation.CellID
	current mesh.Member
	retired map[string]struct{}
}

// Directory registers one active process incarnation per assigned Cell. Grants
// are scoped to that incarnation and are never reassigned by registration.
type Directory struct {
	mu               sync.RWMutex
	nodes            map[foundation.NodeID]*node
	authorities      map[foundation.EntityID]mesh.Authority
	next             foundation.EntityID
	recoveredThrough foundation.EntityID
	sequence         *idFile
	closed           bool

	secret string
	routes *http.ServeMux
}

func New(assignments []mesh.Assignment, secret string) (*Directory, error) {
	if len(assignments) == 0 || secret == "" {
		return nil, fmt.Errorf("%w: assignments and secret are required", ErrInvalid)
	}
	nodes := make(map[foundation.NodeID]*node, len(assignments))
	cells := make(map[foundation.CellID]struct{}, len(assignments))
	for _, assignment := range assignments {
		if assignment.Node == "" || assignment.Cell == "" {
			return nil, fmt.Errorf("%w: empty assignment", ErrInvalid)
		}
		if _, ok := nodes[assignment.Node]; ok {
			return nil, fmt.Errorf("%w: duplicate node %q", ErrConflict, assignment.Node)
		}
		if _, ok := cells[assignment.Cell]; ok {
			return nil, fmt.Errorf("%w: duplicate cell %q", ErrConflict, assignment.Cell)
		}
		nodes[assignment.Node] = &node{cell: assignment.Cell}
		cells[assignment.Cell] = struct{}{}
	}
	dir := &Directory{
		nodes:       nodes,
		authorities: make(map[foundation.EntityID]mesh.Authority),
		secret:      secret,
	}
	dir.routes = dir.newRoutes()
	return dir, nil
}

func (d *Directory) register(member mesh.Member) error {
	if member.Node == "" || member.Cell == "" || member.Incarnation == "" || !mesh.ValidEndpoint(member.Endpoint) {
		return ErrInvalid
	}
	member.Endpoint = strings.TrimRight(member.Endpoint, "/")
	d.mu.Lock()
	defer d.mu.Unlock()
	n := d.nodes[member.Node]
	if n == nil || n.cell != member.Cell {
		return fmt.Errorf("%w: unassigned node or cell", ErrConflict)
	}
	if _, retired := n.retired[member.Incarnation]; retired {
		return fmt.Errorf("%w: retired incarnation", ErrConflict)
	}
	if n.current.Incarnation == member.Incarnation {
		if n.current.Endpoint != member.Endpoint {
			return fmt.Errorf("%w: endpoint change requires a new incarnation", ErrConflict)
		}
		return nil
	}
	n.retireCurrent()
	n.current = member
	return nil
}

func (d *Directory) unregister(identity mesh.Identity) error {
	if identity.Node == "" || identity.Incarnation == "" {
		return ErrInvalid
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := d.nodes[identity.Node]; n != nil && n.current.Incarnation == identity.Incarnation {
		n.retireCurrent()
	}
	return nil
}

func (n *node) retireCurrent() {
	if n.current.Incarnation == "" {
		return
	}
	if n.retired == nil {
		n.retired = make(map[string]struct{})
	}
	n.retired[n.current.Incarnation] = struct{}{}
	n.current = mesh.Member{}
}

func (d *Directory) members() []mesh.Member {
	d.mu.RLock()
	members := make([]mesh.Member, 0, len(d.nodes))
	for _, n := range d.nodes {
		if n.current.Incarnation != "" {
			members = append(members, n.current)
		}
	}
	d.mu.RUnlock()
	slices.SortFunc(members, func(a, b mesh.Member) int { return cmp.Compare(a.Node, b.Node) })
	return members
}

func (d *Directory) allocate(identity mesh.Identity) (mesh.Authority, error) {
	if identity.Node == "" || identity.Incarnation == "" {
		return mesh.Authority{}, ErrInvalid
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	n := d.nodes[identity.Node]
	if d.closed || n == nil || n.current.Incarnation != identity.Incarnation {
		return mesh.Authority{}, ErrUnavailable
	}
	if d.next == math.MaxUint64 {
		return mesh.Authority{}, fmt.Errorf("%w: entity IDs exhausted", ErrUnavailable)
	}
	next := d.next + 1
	if d.sequence != nil {
		if err := d.sequence.store(next); err != nil {
			return mesh.Authority{}, errors.Join(ErrUnavailable, err)
		}
	}
	d.next = next
	authority := mesh.Authority{
		Entity: d.next, Node: identity.Node, Cell: n.cell, Epoch: 1,
		Incarnation: identity.Incarnation, Endpoint: n.current.Endpoint,
	}
	d.authorities[authority.Entity] = authority
	return authority, nil
}

func (d *Directory) resolve(id foundation.EntityID) (mesh.Authority, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	authority, ok := d.authorities[id]
	if !ok {
		if id != 0 && id <= d.recoveredThrough {
			return mesh.Authority{}, ErrUnavailable
		}
		return mesh.Authority{}, ErrNotFound
	}
	if d.nodes[authority.Node].current.Incarnation != authority.Incarnation {
		return mesh.Authority{}, ErrUnavailable
	}
	return authority, nil
}

func (d *Directory) release(identity mesh.Identity, id foundation.EntityID) error {
	if identity.Node == "" || identity.Incarnation == "" || id == 0 {
		return ErrInvalid
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	n := d.nodes[identity.Node]
	if n == nil || n.current.Incarnation != identity.Incarnation {
		return ErrUnavailable
	}
	authority, exists := d.authorities[id]
	if !exists {
		return nil
	}
	if authority.Node != identity.Node || authority.Incarnation != identity.Incarnation {
		return ErrConflict
	}
	delete(d.authorities, id)
	return nil
}
