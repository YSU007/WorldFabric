// Package entity implements components and versioned entity records.
package entity

import (
	"bytes"
	"errors"
	"math"

	"distributed_world_engine/engine/foundation"
)

const MaxComponentBytes = 64 << 10

var (
	ErrInvalid         = errors.New("invalid entity input")
	ErrNotFound        = errors.New("entity not found")
	ErrExhausted       = errors.New("entity version exhausted")
	ErrVersionConflict = errors.New("entity version no longer matches")
)

type Component struct {
	Public bool
	Data   []byte
}

type Spec struct {
	Kind       string
	Position   foundation.Vec2
	Velocity   foundation.Vec2
	Components map[string]Component
}

type CommandKind uint8

const (
	Move CommandKind = iota + 1
	SetVelocity
	SetComponent
	DeleteComponent
	Despawn
	MoveAndSetComponent
)

type Command struct {
	Target              foundation.EntityID
	Kind                CommandKind
	Vector              foundation.Vec2    // Position for movement, velocity for SetVelocity.
	Key                 string             // Component key for SetComponent or DeleteComponent.
	Component           Component          // Component for the two set operations.
	ExpectedVersion     foundation.Version `json:",omitempty"`
	ExpectedViewVersion foundation.Version `json:",omitempty"`
}

// Moves reports whether Vector supplies a new authoritative position.
func (c Command) Moves() bool { return c.Kind == Move || c.Kind == MoveAndSetComponent }

func (c Command) Validate() error {
	if c.Target == 0 {
		return ErrInvalid
	}
	switch c.Kind {
	case Move, SetVelocity:
		if !c.Vector.Valid() {
			return ErrInvalid
		}
	case SetComponent, MoveAndSetComponent:
		if (c.Moves() && !c.Vector.Valid()) || !validComponent(c.Key, c.Component) {
			return ErrInvalid
		}
	case DeleteComponent:
		if c.Key == "" || len(c.Key) > 128 {
			return ErrInvalid
		}
	case Despawn:
	default:
		return ErrInvalid
	}
	return nil
}

type View struct {
	ID         foundation.EntityID
	Kind       string
	Position   foundation.Vec2
	Version    foundation.Version
	Components map[string][]byte
}

// Clone detaches the public component payloads from the source view.
func (v View) Clone() View {
	if v.Components == nil {
		return v
	}
	components := make(map[string][]byte, len(v.Components))
	for key, value := range v.Components {
		components[key] = bytes.Clone(value)
	}
	v.Components = components
	return v
}

type Snapshot struct {
	ID          foundation.EntityID
	Version     foundation.Version
	ViewVersion foundation.Version
	Spec
}

// ApplyKinematics applies a position or velocity command to a validated
// snapshot without copying or modifying its component data.
func (s *Snapshot) ApplyKinematics(c Command) error {
	if c.Kind != Move && c.Kind != SetVelocity {
		return ErrInvalid
	}
	if s.Version == 0 || s.ViewVersion == 0 || s.ViewVersion > s.Version {
		return ErrInvalid
	}
	record := Record{state: *s}
	if err := record.Apply(c); err != nil {
		return err
	}
	*s = record.state
	return nil
}

// Record requires a single writer. It owns all component bytes and returns copies.
type Record struct {
	state Snapshot
}

func (spec Spec) Validate() error {
	if spec.Kind == "" || len(spec.Kind) > 128 || !spec.Position.Valid() || !spec.Velocity.Valid() {
		return ErrInvalid
	}
	for key, c := range spec.Components {
		if !validComponent(key, c) {
			return ErrInvalid
		}
	}
	return nil
}

func NewRecord(id foundation.EntityID, spec Spec) (*Record, error) {
	if id == 0 {
		return nil, ErrInvalid
	}
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	spec.Components = cloneComponents(spec.Components)
	return &Record{state: Snapshot{ID: id, Version: 1, ViewVersion: 1, Spec: spec}}, nil
}

func (s Snapshot) validate() error {
	if s.ID == 0 || s.Version == 0 || s.ViewVersion == 0 || s.ViewVersion > s.Version {
		return ErrInvalid
	}
	return s.Spec.Validate()
}

// Restore rebuilds an independent record from a trusted persistent snapshot.
func Restore(snapshot Snapshot) (*Record, error) {
	if err := snapshot.validate(); err != nil {
		return nil, err
	}
	snapshot.Components = cloneComponents(snapshot.Components)
	return &Record{state: snapshot}, nil
}

func (r *Record) Kind() string { return r.state.Kind }

func (r *Record) Position() foundation.Vec2 { return r.state.Position }
func (r *Record) Velocity() foundation.Vec2 { return r.state.Velocity }

func (r *Record) Version() foundation.Version { return r.state.Version }

func (r *Record) ViewVersion() foundation.Version { return r.state.ViewVersion }

func (r *Record) Snapshot() Snapshot {
	out := r.state
	out.Components = cloneComponents(out.Components)
	return out
}

func (r *Record) View() View { return r.state.publicView() }

// PublicView validates the snapshot and returns a detached view of its public state.
func (s Snapshot) PublicView() (View, error) {
	if err := s.validate(); err != nil {
		return View{}, err
	}
	return s.publicView(), nil
}

func (s Snapshot) publicView() View {
	out := View{ID: s.ID, Kind: s.Kind, Position: s.Position, Version: s.ViewVersion}
	for key, c := range s.Components {
		if c.Public {
			if out.Components == nil {
				out.Components = make(map[string][]byte)
			}
			out.Components[key] = bytes.Clone(c.Data)
		}
	}
	return out
}

// CheckVersion evaluates optional optimistic mutation preconditions.
func (r *Record) CheckVersion(c Command) error {
	if (c.ExpectedVersion != 0 && c.ExpectedVersion != r.state.Version) ||
		(c.ExpectedViewVersion != 0 && c.ExpectedViewVersion != r.state.ViewVersion) {
		return ErrVersionConflict
	}
	return nil
}

// Apply mutates record fields. The owning registry handles Despawn and indexes.
func (r *Record) Apply(c Command) error {
	if c.Target != r.state.ID || c.Kind == Despawn {
		return ErrInvalid
	}
	if err := c.Validate(); err != nil {
		return err
	}
	if err := r.CheckVersion(c); err != nil {
		return err
	}
	s := &r.state
	switch c.Kind {
	case Move:
		if c.Vector != s.Position {
			if err := r.bump(true); err != nil {
				return err
			}
			s.Position = c.Vector
		}
	case SetVelocity:
		if c.Vector != s.Velocity {
			if err := r.bump(false); err != nil {
				return err
			}
			s.Velocity = c.Vector
		}
	case SetComponent, MoveAndSetComponent:
		old, exists := s.Components[c.Key]
		moved := c.Moves() && c.Vector != s.Position
		changed := !exists || old.Public != c.Component.Public || !bytes.Equal(old.Data, c.Component.Data)
		if !moved && !changed {
			return nil
		}
		if err := r.bump(moved || old.Public || c.Component.Public); err != nil {
			return err
		}
		if moved {
			s.Position = c.Vector
		}
		if changed {
			if s.Components == nil {
				s.Components = make(map[string]Component)
			}
			s.Components[c.Key] = Component{Public: c.Component.Public, Data: bytes.Clone(c.Component.Data)}
		}
	case DeleteComponent:
		if old, exists := s.Components[c.Key]; exists {
			if err := r.bump(old.Public); err != nil {
				return err
			}
			delete(s.Components, c.Key)
		}
	}
	return nil
}

func (r *Record) bump(public bool) error {
	if r.state.Version == math.MaxUint64 {
		return ErrExhausted
	}
	r.state.Version++
	if public {
		r.state.ViewVersion++
	}
	return nil
}

func validComponent(key string, c Component) bool {
	return key != "" && len(key) <= 128 && len(c.Data) <= MaxComponentBytes
}

func cloneComponents(source map[string]Component) map[string]Component {
	if len(source) == 0 {
		return nil
	}
	out := make(map[string]Component, len(source))
	for key, c := range source {
		out[key] = Component{Public: c.Public, Data: bytes.Clone(c.Data)}
	}
	return out
}

// InspectPublicComponents returns a detached public projection bounded by the
// number of inspected keys and payload bytes. If any limit is exceeded, no
// partial component data is returned.
func (r *Record) InspectPublicComponents(maxKeys, maxBytes int) (map[string][]byte, bool) {
	return r.state.InspectPublicComponents(maxKeys, maxBytes)
}

// InspectPublicComponents is the bounded public projection of a stored snapshot.
func (s Snapshot) InspectPublicComponents(maxKeys, maxBytes int) (map[string][]byte, bool) {
	if len(s.Components) > maxKeys {
		return nil, true
	}
	var data map[string][]byte
	for key, c := range s.Components {
		if !c.Public {
			continue
		}
		maxBytes -= len(key) + len(c.Data)
		if maxBytes < 0 {
			return nil, true
		}
		if data == nil {
			data = make(map[string][]byte)
		}
		data[key] = bytes.Clone(c.Data)
	}
	return data, false
}
