// Package profilemesh connects a game profile to a durable mesh.
package profilemesh

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/protocol/mesh"
)

var ErrUnavailable = profile.ErrUnavailable

type Runtime struct {
	// Keep this sampler separate from the command path.
	ingressHealthProbe   sync.Mutex
	ingressHealth        atomic.Pointer[IngressHealth]
	supplierReads        atomic.Uint64
	supplierSnapshot     bool
	supplierDelta        *supplierDeltaState
	worldBounds          foundation.Bounds
	world                foundation.WorldID
	space                foundation.SpaceID
	endpoints            []string
	guardedEndpoints     []string
	internal             string
	clientKey            string
	client               *http.Client
	ownerHints           ownerHintCache
	stickyGuardRouteHint bool
	guardClient          *http.Client
	guardRetry           []atomic.Int64
	relayRetry           []atomic.Int64
	guardedBackupAcks    atomic.Uint64
	setupSpawnCells      map[foundation.NodeID]foundation.CellID
	setupAdmin           string
}

var (
	_ profile.CandidateRuntime      = (*Runtime)(nil)
	_ profile.ChunkCandidateRuntime = (*Runtime)(nil)
)

func New(config mesh.Config, endpoints []string, client *http.Client) (*Runtime, error) {
	if config.Secret == "" || config.ClientToken == "" || len(endpoints) == 0 {
		return nil, world.ErrConfig
	}
	for _, endpoint := range endpoints {
		if !mesh.ValidEndpoint(endpoint) {
			return nil, world.ErrConfig
		}
	}
	if err := config.ValidateGuardedInputEndpoints(endpoints); err != nil {
		return nil, fmt.Errorf("%w: %w", world.ErrConfig, err)
	}
	if client == nil {
		client = mesh.NewHTTPClient()
	}
	stickyGuardRouteHint := config.StickyMotionGuardedRouteHint && config.DurableStickyOwnership
	hints := ownerHintSlots
	if stickyGuardRouteHint {
		hints = stickyGuardHintSlots
	}
	guardClient := *client
	guardClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	ingress := slices.Clone(endpoints)
	guardedEndpoints := ingress
	if len(config.GuardedInputEndpoints) != 0 {
		guardedEndpoints = slices.Concat(ingress, config.GuardedInputEndpoints)
	}
	var setupSpawnCells map[foundation.NodeID]foundation.CellID
	var setupAdmin string
	if config.DurableSetupSpawnBatch {
		setupAdmin = config.AdminToken
		setupSpawnCells = make(map[foundation.NodeID]foundation.CellID, len(config.Assignments))
		for _, assignment := range config.Assignments {
			setupSpawnCells[assignment.Node] = assignment.Cell
		}
	}
	var supplierDelta *supplierDeltaState
	if config.ReplicaSupplierSnapshot && config.DurableStickyOwnership && config.ReplicaSupplierSnapshotDelta {
		supplierDelta = &supplierDeltaState{gate: make(chan struct{}, 1)}
	}
	return &Runtime{
		world: config.World, space: config.Space,
		supplierSnapshot: config.ReplicaSupplierSnapshot && config.DurableStickyOwnership, supplierDelta: supplierDelta, worldBounds: config.Bounds,
		endpoints: ingress, guardedEndpoints: guardedEndpoints,
		internal: config.Secret, clientKey: config.ClientToken, client: client,
		ownerHints: make(ownerHintCache, hints), guardClient: &guardClient,
		stickyGuardRouteHint: stickyGuardRouteHint,
		guardRetry:           make([]atomic.Int64, len(guardedEndpoints)), relayRetry: make([]atomic.Int64, len(ingress)),
		setupSpawnCells: setupSpawnCells, setupAdmin: setupAdmin,
	}, nil
}

// GuardedBackupAcknowledgements counts direct guarded calls acknowledged by
// the same endpoint with a complete authority identity outside ordinary ingress.
func (r *Runtime) GuardedBackupAcknowledgements() uint64 { return r.guardedBackupAcks.Load() }

// SupplierSnapshots counts complete and revalidated full-world supplier snapshots.
func (r *Runtime) SupplierSnapshots() uint64 { return r.supplierReads.Load() }

func (r *Runtime) Spawn(ctx context.Context, spec entity.Spec) (foundation.EntityID, error) {
	return r.spawn(ctx, spec, false)
}

// SpawnPlayer keeps the confirmed admission route as a guarded input hint.
func (r *Runtime) SpawnPlayer(ctx context.Context, spec entity.Spec) (foundation.EntityID, error) {
	return r.spawn(ctx, spec, true)
}

func (r *Runtime) spawn(ctx context.Context, spec entity.Spec, player bool) (foundation.EntityID, error) {
	member, err := r.spawnMember(ctx, spec.Position)
	if err != nil {
		return 0, err
	}
	var result mesh.Authority
	err = mesh.Call(ctx, r.client, member.Endpoint, "/v1/spawn", r.clientKey, spec, &result)
	if err == nil && player && result.Epoch != 0 && result.Node == member.Node && result.Cell == member.Cell &&
		result.Incarnation != "" && result.Incarnation == member.Incarnation && result.Endpoint == member.Endpoint {
		r.rememberAdmittedOwner(result.Entity, result.Endpoint)
	}
	// Legacy spawn has no external CommandID, so its result is ambiguous
	// if this response is lost.
	return result.Entity, mapError(err)
}

// discover returns the Router/Worker discovery contract for this Runtime's scope.
func (r *Runtime) discover(ctx context.Context) (mesh.Discovery, error) {
	var discovered mesh.Discovery
	err := r.call(ctx, "/internal/v3/discover", r.internal, mesh.Empty{}, &discovered)
	return discovered, err
}

// ObservationTopology reads the current live spatial routing layout.
func (r *Runtime) ObservationTopology(ctx context.Context) (mesh.Topology, error) {
	discovered, err := r.discover(ctx)
	if err != nil {
		return mesh.Topology{}, err
	}
	if discovered.Topology.Version == 0 || discovered.Topology.Bounds != r.worldBounds {
		return mesh.Topology{}, ErrUnavailable
	}
	return discovered.Topology, nil
}

func (r *Runtime) spawnMember(ctx context.Context, pos foundation.Vec2) (mesh.Member, error) {
	discovered, err := r.discover(ctx)
	if err != nil {
		return mesh.Member{}, err
	}
	layout, err := discovered.Topology.Layout()
	if err != nil {
		return mesh.Member{}, err
	}
	cell, found := layout.Locate(pos)
	if !found {
		return mesh.Member{}, world.ErrOutOfWorld
	}
	var target foundation.NodeID
	for _, assignment := range discovered.Topology.Assignments {
		if assignment.Cell == cell {
			target = assignment.Node
			break
		}
	}
	for _, member := range discovered.Members {
		if member.Node == target && member.Cell == cell {
			return member, nil
		}
	}
	return mesh.Member{}, ErrUnavailable
}

func (r *Runtime) Apply(ctx context.Context, id string, command entity.Command) error {
	first := 0
	if command.Kind == entity.SetVelocity {
		first = r.preferredOwner(command.Target)
	}
	request := mesh.CommandRequest{ID: id, Command: command}
	return r.eachEndpoint(ctx, first, func(endpoint string) error {
		return mesh.Call(ctx, r.client, endpoint, "/v2/command", r.clientKey, request, nil)
	})
}

func (r *Runtime) ApplyGuardedVelocity(ctx context.Context, id string, command entity.Command, condition entity.PublicUintCondition) (bool, error) {
	var route guardedVelocityRoute
	if hint := r.cachedGuardedOwner(command.Target); hint != nil && !r.backupGuardSuppressed(hint.endpoint) {
		route = guardedVelocityRoute{endpoint: hint.endpoint, hint: hint}
	} else {
		if r.ownerHints == nil {
			return false, nil
		}
		var err error
		route, err = r.refreshGuardedOwner(ctx, command.Target)
		if err != nil {
			return true, err
		}
	}
	request := mesh.GuardedVelocityRequest{CommandRequest: mesh.CommandRequest{ID: id, Command: command}, Condition: condition}
	var routeFailure error
	for _, delay := range [...]time.Duration{0, 10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond} {
		if delay > 0 {
			if err := waitRetry(ctx, delay); err != nil {
				return true, err
			}
			r.rememberOwner(command.Target, "")
			var err error
			route, err = r.refreshGuardedOwner(ctx, command.Target)
			if err != nil {
				return true, err
			}
		}
		if route.endpoint < 0 {
			break
		}
		path, retryAfter := mesh.GuardedVelocityPath, &r.guardRetry[route.endpoint]
		directBackup := !route.relay && route.endpoint >= len(r.endpoints)
		if route.relay {
			path, retryAfter = mesh.RoutedGuardedVelocityPath, &r.relayRetry[route.endpoint]
		}
		if time.Now().UnixNano() < retryAfter.Load() {
			if directBackup {
				continue
			}
			break
		}
		var current mesh.Authority
		endpoint := r.guardedEndpoints[route.endpoint]
		err := mesh.Call(ctx, r.guardClient, endpoint, path, r.internal, request, &current)
		if err == nil {
			if current.Entity != command.Target {
				return true, ErrUnavailable
			}
			r.rememberOwner(current.Entity, current.Endpoint)
			if directBackup && current.Endpoint == endpoint && current.Epoch != 0 && current.Node != "" && current.Incarnation != "" {
				r.guardedBackupAcks.Add(1)
			}
			return true, nil
		}
		var status *mesh.HTTPError
		if !errors.As(err, &status) {
			// The write may already have committed. A future command can
			// resolve again without discarding a concurrently refreshed hint.
			if r.stickyGuardRouteHint && route.hint != nil {
				r.ownerHints.slot(command.Target).CompareAndSwap(route.hint, nil)
			}
			return true, mapError(err)
		}
		if status.MissingRoute() {
			retryAfter.Store(time.Now().Add(time.Minute).UnixNano())
			if directBackup {
				// Only a confirmed missing route is safe to resolve again.
				// The trusted ingress performs the guarded relay on refresh.
				continue
			}
			break
		}
		if route.relay && status.Status == http.StatusNotImplemented && status.Code == mesh.GuardedVelocityUnsupported {
			break
		}
		if status.Status != http.StatusConflict {
			return true, mapError(err)
		}
		switch status.Code {
		case mesh.InvalidPublicUintCode:
			return true, entity.ErrInvalidPublicUint
		case mesh.ZeroPublicUintCode:
			return true, entity.ErrZeroPublicUint
		case mesh.GuardedVelocityNotOwner, "stale_authority", "authority_migrating":
			// These status codes guarantee the Worker did not apply this
			// attempt. Refresh before sending the original guarded command.
			routeFailure = status
		default:
			return true, mapError(err)
		}
	}
	if routeFailure != nil {
		// A temporary route loss is unavailable, not an operation ID conflict.
		return true, fmt.Errorf("%w: %w", ErrUnavailable, routeFailure)
	}
	return false, nil
}

func (r *Runtime) backupGuardSuppressed(endpoint int) bool {
	return endpoint >= len(r.endpoints) && time.Now().UnixNano() < r.guardRetry[endpoint].Load()
}

func waitRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func (r *Runtime) View(ctx context.Context, id foundation.EntityID) (entity.View, error) {
	var view entity.View
	if r.ownerHints == nil {
		err := r.call(ctx, mesh.ProfileEntityPath, r.internal, mesh.EntityRequest{ID: id}, &view)
		return view, err
	}
	err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		reply, owner, err := mesh.ReadEntityView(ctx, r.client, endpoint, r.internal, id)
		if err == nil {
			view = reply
			if view.ID == id {
				r.rememberOwner(id, owner)
			}
		}
		return err
	})
	return view, err
}

func (r *Runtime) SystemView(ctx context.Context, id foundation.EntityID) (entity.View, foundation.Version, error) {
	var reply mesh.SystemView
	err := r.call(ctx, "/internal/v3/system/view", r.internal, mesh.EntityRequest{ID: id}, &reply)
	return reply.View, reply.Version, err
}

func (r *Runtime) ApplySystem(ctx context.Context, command entity.Command) error {
	return r.call(ctx, "/internal/v3/system/apply", r.internal, command, nil)
}

func (r *Runtime) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	return r.query(ctx, region, false)
}

// QuerySnapshot reads a complete shared frame. Ordinary regions try paged
// queries first. A disjoint region can use the candidate protocol and its paging.
func (r *Runtime) QuerySnapshot(ctx context.Context, region interest.Region) ([]entity.View, error) {
	return r.query(ctx, region, true)
}

func (r *Runtime) query(ctx context.Context, region interest.Region, pagedFirst bool) ([]entity.View, error) {
	if !region.Valid() {
		return nil, interest.ErrRegion
	}
	if request, ok := regionCandidateRequest(region); ok {
		candidates, err := r.queryCandidates(ctx, request)
		if !errors.Is(err, profile.ErrCandidateQueryUnsupported) {
			return filterRegion(candidates, region), err
		}
	}
	var views []entity.View
	bounds := region.Bounds()
	err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		if pagedFirst {
			var err error
			if r.supplierSnapshot && bounds == r.worldBounds {
				views, err = r.querySupplierSnapshot(ctx, endpoint, bounds)
				if err == nil {
					r.supplierReads.Add(1)
				}
				if !errors.Is(err, errSupplierSnapshotUnsupported) {
					return err
				}
			}
			views, err = r.queryPages(ctx, endpoint, bounds)
			if !mesh.ObservationUnsupported(err) {
				return err
			}
		}
		var complete []entity.View
		err := mesh.Call(ctx, r.client, endpoint, "/v1/query", r.clientKey, bounds, &complete)
		if !pagedFirst && mesh.ResponseLimited(err) {
			page, pageErr := r.queryPages(ctx, endpoint, bounds)
			if !mesh.ObservationUnsupported(pageErr) {
				complete, err = page, pageErr
			}
		}
		if err == nil {
			views = complete
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return filterRegion(views, region), nil
}

func regionCandidateRequest(region interest.Region) (mesh.CandidatePageRequest, bool) {
	request := mesh.CandidatePageRequest{Bounds: region.Bounds(),
		Regions: region.CandidateBounds(profile.MaxCandidateRegions)}
	if len(request.Regions) == 0 {
		request.ChunkCoverage = region.ChunkCoverage()
	}
	return request, len(request.Regions) != 0 || request.ChunkCoverage != nil
}

func filterRegion(views []entity.View, region interest.Region) []entity.View {
	return slices.DeleteFunc(views, func(view entity.View) bool { return !region.Contains(view.Position) })
}

func (r *Runtime) queryPages(ctx context.Context, endpoint string, bounds foundation.Bounds) ([]entity.View, error) {
	page, err := mesh.ReadObservation[entity.View](ctx, r.client, endpoint, mesh.QueryPagePath, r.clientKey,
		mesh.QueryPageRequest{Bounds: bounds})
	if err != nil {
		return nil, err
	}
	if page.Replica != nil {
		return nil, mesh.ErrObservationLimits
	}
	return page.Items, nil
}

// QueryCandidates reads trusted observations for a profile's projected scene.
func (r *Runtime) QueryCandidates(ctx context.Context, regions []foundation.Bounds, globalKind string) ([]entity.View, error) {
	request, err := regionCandidates(regions, globalKind)
	if err != nil {
		return nil, err
	}
	return r.queryCandidates(ctx, request)
}

func regionCandidates(regions []foundation.Bounds, globalKind string) (mesh.CandidatePageRequest, error) {
	if len(regions) == 0 || len(regions) > profile.MaxCandidateRegions {
		return mesh.CandidatePageRequest{}, interest.ErrRegion
	}
	bounds := regions[0]
	for _, region := range regions[1:] {
		bounds.Min.X, bounds.Min.Y = min(bounds.Min.X, region.Min.X), min(bounds.Min.Y, region.Min.Y)
		bounds.Max.X, bounds.Max.Y = max(bounds.Max.X, region.Max.X), max(bounds.Max.Y, region.Max.Y)
	}
	request := mesh.CandidatePageRequest{Bounds: bounds, Regions: regions, GlobalKind: globalKind}
	if !request.Selection().ValidSelection() {
		return mesh.CandidatePageRequest{}, interest.ErrRegion
	}
	return request, nil
}

// QueryChunkCandidates reads a coarse stable-chunk coverage and a global kind.
func (r *Runtime) QueryChunkCandidates(ctx context.Context, bounds foundation.Bounds,
	coverage *interest.ChunkCoverage, globalKind string,
) ([]entity.View, error) {
	request := mesh.CandidatePageRequest{Bounds: bounds, ChunkCoverage: coverage, GlobalKind: globalKind}
	if coverage == nil || !request.Selection().ValidSelection() {
		return nil, interest.ErrRegion
	}
	return r.queryCandidates(ctx, request)
}

func (r *Runtime) queryCandidates(ctx context.Context, request mesh.CandidatePageRequest) ([]entity.View, error) {
	var views []entity.View
	err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		var complete []entity.View
		err := mesh.Call(ctx, r.client, endpoint, mesh.CandidateQueryPath, r.internal, request, &complete)
		if mesh.ResponseLimited(err) {
			page, pageErr := mesh.ReadObservation[entity.View](ctx, r.client, endpoint, mesh.CandidatePagePath, r.internal, request)
			if pageErr == nil && page.Replica != nil {
				return mesh.ErrObservationLimits
			}
			complete, err = page.Items, pageErr
		}
		if err != nil {
			var status *mesh.HTTPError
			isLegacy := errors.As(err, &status) && (status.Code == mesh.CandidateUnsupported ||
				(request.ChunkCoverage != nil && status.Status == http.StatusBadRequest && status.Code == "invalid_request"))
			if mesh.ObservationUnsupported(err) || isLegacy {
				// Older candidate endpoints reject the new coverage field.
				return &mesh.HTTPError{Status: http.StatusBadRequest, Code: mesh.CandidateUnsupported}
			}
			return err
		}
		views = complete
		return nil
	})
	return views, err
}

func (r *Runtime) Schedule(ctx context.Context, id string, at time.Time, command entity.Command) error {
	return r.call(ctx, "/v2/timer", r.clientKey, mesh.TimerRequest{ID: id, At: at, Command: command}, nil)
}

func (r *Runtime) SubmitPlan(ctx context.Context, plan simulation.Plan) error {
	return r.eachEndpoint(ctx, r.preferredOwner(plan.Command.Target), func(endpoint string) error {
		return mesh.Call(ctx, r.client, endpoint, "/v3/plan", r.clientKey, plan, nil)
	})
}

// Advance leaves pacing to the connected worldd workers.
func (r *Runtime) Advance(ctx context.Context) error { return ctx.Err() }

func (r *Runtime) call(ctx context.Context, path, token string, request, response any) error {
	return r.eachEndpoint(ctx, 0, func(endpoint string) error {
		return mesh.Call(ctx, r.client, endpoint, path, token, request, response)
	})
}

func (r *Runtime) eachEndpoint(ctx context.Context, first int, invoke func(string) error) error {
	var failure error
	for _, delay := range [...]time.Duration{0, 10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond} {
		if delay > 0 {
			if err := waitRetry(ctx, delay); err != nil {
				return err
			}
		}
		retry := false
		for i := range r.endpoints {
			index := i
			switch {
			case i == 0:
				index = first
			case i <= first:
				index = i - 1
			}
			err := invoke(r.endpoints[index])
			if err == nil {
				return nil
			}
			var status *mesh.HTTPError
			if errors.As(err, &status) && status.Status < http.StatusInternalServerError {
				if status.Code != "stale_authority" && status.Code != "authority_migrating" && status.Code != "page_stale" {
					return mapError(err)
				}
				retry = true
			}
			failure = err
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		if !retry {
			break
		}
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, failure)
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	var status *mesh.HTTPError
	if !errors.As(err, &status) {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	switch {
	case status.Code == mesh.CandidateUnsupported:
		return profile.ErrCandidateQueryUnsupported
	case status.Status == http.StatusGone && status.Code == mesh.JoinExpiredCode:
		return profile.ErrJoinExpired
	case status.Status == http.StatusNotFound:
		return entity.ErrNotFound
	case status.Code == "version_conflict":
		return entity.ErrVersionConflict
	case status.Status == http.StatusConflict:
		return profile.ErrConflict
	case status.Status == http.StatusBadRequest:
		return profile.ErrInput
	case status.Status == http.StatusTooManyRequests:
		return profile.ErrCapacity
	case status.Status >= http.StatusInternalServerError:
		return fmt.Errorf("%w: %w", ErrUnavailable, status)
	default:
		return status
	}
}
