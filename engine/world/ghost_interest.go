package world

import (
	"context"
	"errors"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
)

var (
	ErrGhostInterestDisabled = errors.New("additional ghost interest sources are disabled")
	ErrGhostInterestCapacity = errors.New("ghost interest capacity exhausted")
)

// GhostLease retains one read-only interest source until Close, entity removal
// (for explicit leases), or removal of its target Cell. It does not retain the
// entity, change ownership, or grant access to projected fields.
type GhostLease struct {
	space        *Space
	registration *ghostRegistration
}

type ghostRegistration struct {
	target foundation.CellID
	entity foundation.EntityID // A zero ID selects the region instead.
	region interest.Region
}

// The Space lock owns all registrations and prediction expiries.
type ghostInterest struct {
	limit    int
	leases   map[*ghostRegistration]struct{}
	regions  map[*ghostRegistration]struct{}
	expiry   *simulation.Queue[foundation.EntityID]
	forecast int
}

func newGhostInterest(limit int) (*ghostInterest, error) {
	if limit == 0 {
		return nil, nil
	}
	expiry, err := simulation.NewQueue[foundation.EntityID](limit)
	if err != nil {
		return nil, err
	}
	return &ghostInterest{limit: limit, leases: make(map[*ghostRegistration]struct{}),
		regions: make(map[*ghostRegistration]struct{}), expiry: expiry}, nil
}

func (g *ghostInterest) full() bool { return len(g.leases) >= g.limit-g.forecast }

// RetainGhost creates an independent interest in an entity at a target Cell.
// Retaining the owner's Cell keeps the reason dormant until authority leaves.
// Context cancellation is checked before acquisition. Callers own the lease
// thereafter and close it independently of the acquisition context.
func (s *Space) RetainGhost(ctx context.Context, target foundation.CellID, id foundation.EntityID) (*GhostLease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkGhostLeaseLocked(ctx, target); err != nil {
		return nil, err
	}
	p := s.entities[id]
	if p == nil {
		return nil, entity.ErrNotFound
	}
	reg := &ghostRegistration{target: target, entity: id}
	if p.explicitGhosts == nil {
		p.explicitGhosts = make(map[*ghostRegistration]struct{})
	}
	p.explicitGhosts[reg] = struct{}{}
	s.ghostInterest.leases[reg] = struct{}{}
	s.refreshHauntsLocked(id, p, p.authority())
	return &GhostLease{space: s, registration: reg}, nil
}

// SubscribeGhostRegion retains public projections of Reals whose current
// positions match the region. The same handle also tracks future spawns and
// movement. Separate handles give overlapping callers independent lifetimes.
func (s *Space) SubscribeGhostRegion(ctx context.Context, target foundation.CellID, region interest.Region) (*GhostLease, error) {
	if !region.Valid() {
		return nil, interest.ErrRegion
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkGhostLeaseLocked(ctx, target); err != nil {
		return nil, err
	}
	reg := &ghostRegistration{target: target, region: region}
	var matches []foundation.EntityID
	if err := s.visitGhostRegionLocked(ctx, reg, func(id foundation.EntityID, _ *placement) { matches = append(matches, id) }); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.ghostInterest.leases[reg] = struct{}{}
	s.ghostInterest.regions[reg] = struct{}{}
	for _, id := range matches {
		p := s.entities[id]
		s.refreshHauntsLocked(id, p, p.authority())
	}
	return &GhostLease{space: s, registration: reg}, nil
}

func (s *Space) checkGhostLeaseLocked(ctx context.Context, target foundation.CellID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.ghostInterest == nil {
		return ErrGhostInterestDisabled
	}
	if s.cells[target] == nil {
		return ErrCell
	}
	if s.ghostInterest.full() {
		return ErrGhostInterestCapacity
	}
	return nil
}

// Close releases this source and is safe to repeat or call concurrently.
func (l *GhostLease) Close() {
	if l == nil || l.space == nil {
		return
	}
	s, reg := l.space, l.registration
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, found := s.ghostInterest.leases[reg]; !found {
		return
	}
	p := s.entities[reg.entity]
	s.ghostInterest.remove(reg, p)
	if p != nil {
		s.refreshHauntsLocked(reg.entity, p, p.authority())
	} else if reg.entity == 0 {
		_ = s.visitGhostRegionLocked(context.Background(), reg, func(id foundation.EntityID, p *placement) {
			s.refreshHauntsLocked(id, p, p.authority())
		})
	}
}

func (s *Space) visitGhostRegionLocked(ctx context.Context, reg *ghostRegistration, visit func(foundation.EntityID, *placement)) error {
	bounds := reg.region.Bounds()
	var ids []foundation.EntityID
	for _, cell := range s.topology.layout.Intersect(nil, bounds) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if cell == reg.target && s.config.OwnershipPolicy == nil {
			continue
		}
		ids = s.cells[cell].real.Query(ids[:0], bounds)
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			p := s.entities[id]
			if p.owner != reg.target && reg.region.Contains(p.record.Position()) {
				visit(id, p)
			}
		}
	}
	return nil
}

func (g *ghostInterest) remove(reg *ghostRegistration, p *placement) {
	delete(g.leases, reg)
	if p != nil {
		delete(p.explicitGhosts, reg)
		if len(p.explicitGhosts) == 0 {
			p.explicitGhosts = nil
		}
	} else {
		delete(g.regions, reg)
	}
}

func (g *ghostInterest) retire(p *placement) {
	for reg := range p.explicitGhosts {
		g.remove(reg, p)
	}
	g.cancelPrediction(p)
}

func (s *Space) pruneGhostLeasesLocked() {
	for reg := range s.ghostInterest.leases {
		if s.cells[reg.target] == nil {
			s.ghostInterest.remove(reg, s.entities[reg.entity])
		}
	}
}

func (g *ghostInterest) appendTargets(targets []foundation.CellID, layout *partition.Fixed, p *placement) []foundation.CellID {
	previous := len(targets)
	for reg := range p.explicitGhosts {
		if _, exists := layout.BoundsOf(reg.target); exists {
			targets = append(targets, reg.target)
		}
	}
	for reg := range g.regions {
		if _, exists := layout.BoundsOf(reg.target); exists && reg.region.Contains(p.record.Position()) {
			targets = append(targets, reg.target)
		}
	}
	if p.prediction != nil {
		targets = append(targets, p.prediction.targets...)
	}
	if len(targets) != previous {
		slices.Sort(targets)
		targets = slices.Compact(targets)
	}
	return targets
}
