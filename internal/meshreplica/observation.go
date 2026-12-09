package meshreplica

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrObservationStale = errors.New("region observation is stale")
	ErrObservationLimit = errors.New("region observation capacity exhausted")
)

const (
	// The hold is local and renewed only on a successful observer query.
	ObservationTTL      = 15 * time.Second
	SupplierRequestLife = 8 * time.Second
	observationPeers    = 32
	retainedReplicas    = 1024
	retainedBytes       = 512 << 10
)

// RegionSource scopes a cursor to both the topology's exact revision and the
// current producer incarnation. Key includes the cell assignment.
type RegionSource struct {
	Key              string
	Peer             mesh.Identity
	Version          uint64
	Revision         int64
	SupplierEndpoint string
}

type ObservationTransition struct {
	ID     string
	Kind   string
	Reason string
}

const (
	ObservationEstablished = "established"
	ObservationReleased    = "released"
	ObservationResynced    = "resynced"
)

// ObservationCache holds a small separate budget for retained regions so
// explicit references and their fetches cannot pin the anonymous LRU.
type ObservationCache struct {
	mu          sync.Mutex
	cache       *Cache
	maxObserver int
	now         func() time.Time
	closed      bool
	nextExpiry  time.Time
	onRelease   func(RegionSource, string)
	onLifecycle func(context.Context, ObservationTransition)
	observers   map[string]*observerState
	regions     map[regionKey]*retainedRegion

	replicaEntities []foundation.EntityID
	onReplica       func(context.Context, ReplicaTransition)
}

type observerState struct {
	serial      uint64
	expires     time.Time
	closed      bool
	current     map[regionKey]*retainedRegion
	pending     *Observation
	eventID     string
	established bool
	needsResync bool
}

type retainedRegion struct {
	source    RegionSource
	entry     *cacheEntry
	refs      int
	leaseID   string
	contacted bool
	reported  map[foundation.EntityID]ReplicaRevision
}

// Observation holds tentative references while assembling one routed query.
// The caller must call Abort even if transport or merge fails.
type Observation struct {
	owner    *ObservationCache
	observer *observerState
	desired  map[regionKey]*retainedRegion
}

// NewObservationCache calls onRelease only after the last reference to a
// supplier lease drops. The callback runs under the cache lock and must
// enqueue work without blocking.
func NewObservationCache(maxObservers, maxRegions int, maxAge time.Duration, onRelease func(RegionSource, string)) *ObservationCache {
	return &ObservationCache{
		cache: NewCache(maxRegions, min(maxAge, ObservationTTL/3)), maxObserver: maxObservers, now: time.Now, onRelease: onRelease,
		observers: make(map[string]*observerState), regions: make(map[regionKey]*retainedRegion),
	}
}

// CaptureLifecycle sets a diagnostic sink before the cache is shared. The sink
// runs under the cache lock and must return without waiting.
func (c *ObservationCache) CaptureLifecycle(sink func(context.Context, ObservationTransition)) {
	c.onLifecycle = sink
}

func (c *ObservationCache) liveOperation(op mesh.ObserverOperation, now time.Time) bool {
	deadline := time.UnixMilli(op.ValidUntilUnixMS)
	return !c.closed && op.ValidIdentity() && deadline.After(now) && !deadline.After(now.Add(ObservationTTL))
}

func (c *ObservationCache) Begin(op mesh.ObserverOperation) (*Observation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if !c.liveOperation(op, now) {
		return nil, ErrObservationStale
	}
	state, err := c.observer(op, now)
	if err != nil {
		return nil, err
	}
	if op.Serial <= state.serial {
		return nil, ErrObservationStale
	}
	c.abort(state)
	state.serial, state.closed = op.Serial, false
	attempt := &Observation{owner: c, observer: state, desired: make(map[regionKey]*retainedRegion)}
	state.pending = attempt
	return attempt, nil
}

func (c *ObservationCache) Release(ctx context.Context, op mesh.ObserverOperation) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if !c.liveOperation(op, now) {
		return ErrObservationStale
	}
	state, err := c.observer(op, now)
	if err != nil {
		return err
	}
	if op.Serial < state.serial {
		return ErrObservationStale
	}
	if state.closed && op.Serial == state.serial {
		return nil
	}
	c.releaseDiagnostic(ctx, state, "explicit_release")
	c.dropObserver(state)
	// Keep the serial barrier through the lifetime of any earlier issued
	// request, including one delayed in transit and not seen by this Worker.
	state.serial, state.closed, state.expires = op.Serial, true, now.Add(ObservationTTL)
	return nil
}

func (c *ObservationCache) observer(op mesh.ObserverOperation, now time.Time) (*observerState, error) {
	if !c.nextExpiry.IsZero() && !now.Before(c.nextExpiry) {
		c.sweep(now, nil)
	}
	if state := c.observers[op.ID]; state != nil {
		return state, nil
	}
	if len(c.observers) >= c.maxObserver {
		return nil, ErrObservationLimit
	}
	state := &observerState{expires: now.Add(ObservationTTL)}
	if c.onLifecycle != nil {
		state.eventID = op.ID
	}
	c.observers[op.ID] = state
	c.recordExpiry(state.expires)
	return state, nil
}

// PullSelected holds the exact existing cursor for this observation. Different
// observers can join the same in-flight fetch without sharing session state.
func (o *Observation) PullSelected(ctx context.Context, source RegionSource, selection mesh.ReplicaRequest,
	fetch func(context.Context, string, int64, mesh.ReplicaRequest) (mesh.ReplicaFrame, error),
) ([]ghost.Replica, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !selection.ValidSelection() || source.Key == "" || fetch == nil {
		return nil, ErrInvalidRequest
	}
	key := selectedRegionKey(source.Key, selection)
	region, err := o.hold(key, source)
	if err != nil {
		return nil, err
	}
	return o.owner.cache.pullSelected(ctx, key, selection, region.entry, func(ctx context.Context, request mesh.ReplicaRequest) (mesh.ReplicaFrame, error) {
		var validUntil int64
		if region.leaseID != "" {
			validUntil = o.owner.startSupplierRead(key, region)
			if validUntil == 0 {
				return mesh.ReplicaFrame{}, ErrObservationStale
			}
		}
		return fetch(ctx, region.leaseID, validUntil, request)
	})
}

func (c *ObservationCache) startSupplierRead(key regionKey, region *retainedRegion) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.regions[key] != region {
		return 0
	}
	// Snapshot the deadline before a release can get ahead of the request.
	// A lost response also requires release of the potential supplier hold.
	region.contacted = true
	return c.now().Add(SupplierRequestLife).UnixMilli()
}

func (o *Observation) hold(key regionKey, source RegionSource) (*retainedRegion, error) {
	c := o.owner
	c.mu.Lock()
	defer c.mu.Unlock()
	if o.observer.pending != o || !c.now().Before(o.observer.expires) {
		return nil, ErrObservationStale
	}
	if region := o.desired[key]; region != nil {
		return region, nil
	}
	if len(o.desired) >= observationPeers {
		return nil, ErrObservationLimit
	}
	region := c.regions[key]
	if region == nil {
		if len(c.regions) >= c.cache.limit {
			return nil, ErrObservationLimit
		}
		var leaseID string
		if source.SupplierEndpoint != "" && c.onRelease != nil {
			var random [16]byte
			if _, err := rand.Read(random[:]); err != nil {
				return nil, err
			}
			leaseID = hex.EncodeToString(random[:])
		}
		c.cache.mu.Lock()
		entry, err := c.cache.lookup(key)
		c.cache.mu.Unlock()
		if err != nil {
			return nil, err
		}
		region = &retainedRegion{source: source, entry: entry, leaseID: leaseID}
		c.regions[key] = region
	}
	region.refs++
	o.desired[key] = region
	return region, nil
}

// Commit replaces the previous set if the source generations are still live.
func (o *Observation) Commit(ctx context.Context, valid func(RegionSource) bool) error {
	c := o.owner
	c.mu.Lock()
	defer c.mu.Unlock()
	state := o.observer
	if state.pending != o {
		return ErrObservationStale
	}
	if !c.now().Before(state.expires) {
		c.releaseDiagnostic(context.Background(), state, "expired")
		c.dropObserver(state)
		return ErrObservationStale
	}
	for _, region := range o.desired {
		if !valid(region.source) {
			c.abort(state)
			return ErrObservationStale
		}
	}
	if err := ctx.Err(); err != nil {
		c.abort(state)
		return err
	}
	if state.established && !state.needsResync {
		for _, region := range state.current {
			if !valid(region.source) {
				state.needsResync = true
				break
			}
		}
	}
	if c.onReplica != nil {
		for _, region := range o.desired {
			c.publishReplicas(ctx, region)
		}
	}
	c.drop(state.current)
	state.current, state.pending = o.desired, nil
	state.expires = c.now().Add(ObservationTTL)
	if c.onLifecycle != nil {
		switch {
		case !state.established:
			c.onLifecycle(ctx, ObservationTransition{ID: state.eventID, Kind: ObservationEstablished})
			state.established = true
		case state.needsResync:
			c.onLifecycle(ctx, ObservationTransition{ID: state.eventID, Kind: ObservationResynced, Reason: "supplier_scope_changed"})
		}
		state.needsResync = false
	}
	return nil
}

// Abort removes only this attempt's tentative references.
func (o *Observation) Abort() {
	c := o.owner
	c.mu.Lock()
	defer c.mu.Unlock()
	if o.observer.pending == o {
		c.abort(o.observer)
	}
}

func (c *ObservationCache) releaseDiagnostic(ctx context.Context, state *observerState, reason string) {
	if c.onLifecycle != nil && state.established {
		c.onLifecycle(ctx, ObservationTransition{ID: state.eventID, Kind: ObservationReleased, Reason: reason})
		state.established, state.needsResync = false, false
	}
}

func (c *ObservationCache) dropObserver(state *observerState) {
	c.abort(state)
	c.drop(state.current)
	state.current = nil
}

func (c *ObservationCache) abort(state *observerState) {
	if state.pending != nil {
		c.drop(state.pending.desired)
		state.pending = nil
	}
}

func (c *ObservationCache) drop(regions map[regionKey]*retainedRegion) {
	for key, region := range regions {
		c.release(key, region)
	}
}

func (c *ObservationCache) release(key regionKey, region *retainedRegion) {
	region.refs--
	if region.refs != 0 {
		return
	}
	delete(c.regions, key)
	for _, id := range c.replicaEntities {
		if replica, reported := region.reported[id]; reported {
			c.publishReplica(context.Background(), region, ReplicaRemoved, id, replica)
		}
	}
	c.cache.mu.Lock()
	if element := c.cache.entries[key]; element != nil {
		delete(c.cache.entries, key)
		c.cache.use.Remove(element)
	}
	c.cache.mu.Unlock()
	if region.contacted {
		c.onRelease(region.source, region.leaseID)
	}
}

// FreshRectangle reads a complete contribution covered by a committed,
// fresh rectangular hold. The returned replicas are caller-owned copies.
func (c *ObservationCache) FreshRectangle(observer string, source RegionSource, retained, want foundation.Bounds) ([]ghost.Replica, bool) {
	if !want.Valid() || !retained.Contains(want.Min) || !retained.Contains(want.Max) {
		return nil, false
	}
	view := c.freshRectangleView(observer, source, retained)
	if view == nil {
		return nil, false
	}
	var replicas []ghost.Replica
	for _, row := range view.views {
		if want.Contains(row.View.Position) {
			replicas = append(replicas, row.Clone())
		}
	}
	return replicas, true
}

// FreshEntity reads a single replica from a fresh committed rectangular hold.
// ready reports whether the hold can answer the query, independently of presence.
func (c *ObservationCache) FreshEntity(observer string, source RegionSource, retained foundation.Bounds,
	id foundation.EntityID,
) (replica ghost.Replica, found, ready bool) {
	view := c.freshRectangleView(observer, source, retained)
	if view == nil {
		return ghost.Replica{}, false, false
	}
	row, found := view.views[id]
	return row.Clone(), found, true
}

// FreshRectangleCount reports the retained row count without reading the
// individual replicas. Zero with ready=true represents a sampled empty hold.
func (c *ObservationCache) FreshRectangleCount(observer string, source RegionSource, retained foundation.Bounds) (int, bool) {
	view := c.freshRectangleView(observer, source, retained)
	if view == nil {
		return 0, false
	}
	return len(view.views), true
}

func (c *ObservationCache) freshRectangleView(observer string, source RegionSource, retained foundation.Bounds) *regionView {
	key := selectedRegionKey(source.Key, mesh.ReplicaRequest{Bounds: retained})
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.observers[observer]
	now := c.now()
	if state == nil || state.closed || !now.Before(state.expires) {
		return nil
	}
	region := state.current[key]
	if region == nil || region.source != source {
		return nil
	}
	c.cache.mu.Lock()
	defer c.cache.mu.Unlock()
	entry := region.entry
	element := c.cache.entries[key]
	age := now.Sub(entry.refreshed)
	if element == nil || element.Value != entry || entry.view == nil ||
		entry.view.generation != source.Peer.Incarnation || entry.forceReset || c.cache.maxAge <= 0 || age < 0 || age >= c.cache.maxAge {
		return nil
	}
	return entry.view
}

// Sweep reclaims local state by TTL and by confirmed source generation.
func (c *ObservationCache) Sweep(valid func(RegionSource) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweep(c.now(), valid)
}

func (c *ObservationCache) sweep(now time.Time, valid func(RegionSource) bool) {
	c.nextExpiry = time.Time{}
	for id, state := range c.observers {
		if !now.Before(state.expires) {
			c.releaseDiagnostic(context.Background(), state, "expired")
			c.dropObserver(state)
			delete(c.observers, id)
			continue
		}
		c.recordExpiry(state.expires)
		if valid == nil {
			continue
		}
		for key, region := range state.current {
			if !valid(region.source) {
				c.release(key, region)
				delete(state.current, key)
				state.needsResync = state.established
			}
		}
		if state.pending != nil {
			for _, region := range state.pending.desired {
				if !valid(region.source) {
					c.abort(state)
					break
				}
			}
		}
	}
}

func (c *ObservationCache) recordExpiry(expires time.Time) {
	if c.nextExpiry.IsZero() || expires.Before(c.nextExpiry) {
		c.nextExpiry = expires
	}
}

func (c *ObservationCache) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for _, state := range c.observers {
		c.releaseDiagnostic(context.Background(), state, "worker_shutdown")
		c.dropObserver(state)
	}
	clear(c.observers)
}

// Counts reports shared region entries and established observer references.
func (c *ObservationCache) Counts() (int, int) {
	regions, refs, _ := c.HeldRegions()
	return regions, refs
}

// HeldRegions samples retained entries, committed references and the number
// of observers holding at least one committed reference under the same lock.
func (c *ObservationCache) HeldRegions() (regions, refs, observers int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, state := range c.observers {
		if count := len(state.current); count != 0 {
			observers++
			refs += count
		}
	}
	return len(c.regions), refs, observers
}

func (r *regionView) retainedSizeOK() bool {
	if len(r.views) > retainedReplicas {
		return false
	}
	var bytes int
	for _, item := range r.views {
		bytes += len(item.Owner) + len(item.View.Kind)
		for key, value := range item.View.Components {
			bytes += len(key) + len(value)
		}
		if bytes > retainedBytes {
			return false
		}
	}
	return true
}

func (s RegionSource) SameMember(member mesh.Member) bool {
	return s.Peer == (mesh.Identity{Node: member.Node, Incarnation: member.Incarnation})
}
