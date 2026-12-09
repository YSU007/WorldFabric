// Package meshnode hosts one simulation cell and serves the mesh data plane.
package meshnode

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrPeerUnavailable = errors.New("required peer unavailable")
	ErrStaleAuthority  = errors.New("stale authority")
)

type Node struct {
	config            mesh.Config
	member            mesh.Member
	directory         *meshdir.Client
	http              *http.Client
	space             *world.Space
	topology          atomic.Pointer[meshTopology]
	projectedTopology atomic.Int64
	loaded            atomic.Bool
	authorityRecovery atomic.Pointer[time.Time]
	motionLifecycle   atomic.Bool
	topologyHydration sync.Mutex
	public            interest.Region
	feed              *meshreplica.Feed
	cache             *meshreplica.Cache
	observed          atomic.Pointer[meshreplica.ObservationCache]
	observationsClose atomic.Bool
	boundaryGhosts    *boundaryGhosts
	supplierLeases    atomic.Pointer[supplierLeaseTable]
	supplierReleases  chan supplierRelease
	pages             observationPages
	observationBudget time.Duration
	writes            sync.Mutex // ephemeral mutation and publication
	tickMu            sync.Mutex
	tickScratch       authority.WorkTickScratch // exclusive to runTick under tickMu
	motionMu          sync.RWMutex
	motionGeneration  atomic.Uint64 // protected write exits before releasing motionMu
	velocityProofs    motionVelocityProofs
	tickVelocity      *tickVelocityQueue
	motionConstraint  movement.Constraint
	authorityWrites   [authorityWriteStripes]sync.Mutex
	load              loadCounters
	peerActivity      atomic.Pointer[peerActivityJournal]
	store             *authority.Store
	storageClient     *authoritykv.Etcd
	leaderReadStore   *authoritykv.Etcd
	nativeKVStore     *authoritykv.Etcd
	chunkCache        *chunkCache
	membership        *leaseMembership
	workIndex         *authority.WorkIndex
	scopeRevision     int64 // protected by projectionMu
	projectionMu      sync.Mutex
	known             map[foundation.EntityID]knownProjection
	projectionUndo    []projectionUndo                 // protected by projectionMu
	projectionBits    []uint64                         // inventory scratch, protected by projectionMu
	projectedCold     authority.StampedColdPublication // protected by projectionMu
	projection        atomic.Pointer[publishedProjection]

	projectionExceptions  projectionScopeExceptions // protected by projectionMu
	scopeExceptionScratch projectionScopeExceptions // spare map for atomic staging

	membersMu sync.Mutex
	members   atomic.Pointer[peerSnapshot]
	routesMu  sync.Mutex
	routes    map[foundation.EntityID]route

	replicaEventEntities []foundation.EntityID

	supplierSnapshotCluster uint64 // Immutable authority lineage, pinned when this incarnation attaches.

	setupProjectedRevision atomic.Int64 // Successful complete setup projection watermark.
}

func (n *Node) cadence() mesh.CellCadence {
	return n.config.CadenceFor(n.member.Cell)
}

func New(ctx context.Context, config mesh.Config, id foundation.NodeID, endpoint, directoryURL string, client *http.Client) (*Node, error) {
	return NewWithAuthorityClient(ctx, config, id, endpoint, directoryURL, client, nil)
}

// NewWithAuthorityClient keeps storage-only credentials out of peer requests.
// A nil authority client preserves the shared-client deployment behavior.
func NewWithAuthorityClient(ctx context.Context, config mesh.Config, id foundation.NodeID, endpoint, directoryURL string, client, authorityClient *http.Client) (*Node, error) {
	return NewWithAuthorityClientTLS(ctx, config, id, endpoint, directoryURL, client, authorityClient, nil, false)
}

// NewWithAuthorityClientTLS shares authority-only TLS settings with the
// optional native KV transport, even when HTTP tracing wraps the transport.
// captureLifecycle enables the bounded source before the Worker can serve.
func NewWithAuthorityClientTLS(ctx context.Context, config mesh.Config, id foundation.NodeID, endpoint, directoryURL string,
	client, authorityClient *http.Client, authorityTLS *tls.Config, captureLifecycle bool,
) (*Node, error) {
	if _, err := config.Layout(); err != nil {
		return nil, err
	}
	if !mesh.ValidEndpoint(endpoint) {
		return nil, world.ErrConfig
	}
	if config.EtcdNativeKV && len(config.StoreEndpoints) == 0 {
		return nil, fmt.Errorf("%w: etcd_native_kv requires an authority store", ErrPersistentMode)
	}
	if config.StickyMotionPages && len(config.StoreEndpoints) == 0 {
		return nil, fmt.Errorf("%w: sticky_motion_pages requires an authority store", ErrPersistentMode)
	}
	local, found := configuredAssignment(config, id)
	if !found && len(config.StoreEndpoints) == 0 {
		return nil, world.ErrConfig
	}
	if len(config.StoreEndpoints) == 0 {
		if config.WorkerTickCatchup {
			return nil, fmt.Errorf("%w: worker_tick_catchup requires an authority store", ErrPersistentMode)
		}
		if config.DurableStickyOwnership {
			return nil, fmt.Errorf("%w: durable_sticky_ownership requires an authority store", ErrPersistentMode)
		}
		if config.BoundaryGhostMargin != 0 {
			return nil, fmt.Errorf("%w: boundary_ghost_margin requires an authority store", ErrPersistentMode)
		}
		if config.DurableMotionAckVelocity {
			return nil, fmt.Errorf("%w: durable_motion_ack_velocity requires an authority store", ErrPersistentMode)
		}
		if config.EtcdLeaderReadPreference {
			return nil, fmt.Errorf("%w: etcd_leader_read_preference requires an authority store", ErrPersistentMode)
		}
		if config.CadenceFor(local.Cell).HybridEventInterval != 0 {
			return nil, fmt.Errorf("%w: hybrid_event_interval requires an authority store", ErrPersistentMode)
		}
		if config.DurableEventTimerTransfer {
			return nil, fmt.Errorf("%w: durable_event_timer_transfer requires an authority store", ErrPersistentMode)
		}
		if config.EventDeadlineWorkIndex {
			return nil, fmt.Errorf("%w: event_deadline_work_index requires an authority store", ErrPersistentMode)
		}
		if config.EventSettledWorkCache {
			return nil, fmt.Errorf("%w: event_settled_work_cache requires an authority store", ErrPersistentMode)
		}
		if config.EventAnchoredPlans {
			return nil, fmt.Errorf("%w: event_anchored_plans requires an authority store", ErrPersistentMode)
		}
		if len(config.MotionBarriers) != 0 {
			return nil, fmt.Errorf("%w: motion_barriers requires an authority store", ErrPersistentMode)
		}
		if config.MemberLeaseTTL != 0 || config.ScopedWorkIndex || config.DurableHandoffBatch || config.ChunkCacheBytes != 0 {
			return nil, ErrPersistentMode
		}
		active := false
		for _, assignment := range config.Assignments {
			active = active || assignment.Node == id
		}
		if !active {
			return nil, ErrPersistentMode
		}
	}
	if client == nil {
		client = mesh.NewHTTPClient()
	}
	if config.EtcdNativeKV && authorityTLS == nil && authorityClient != nil {
		if transport, ok := authorityClient.Transport.(*http.Transport); ok {
			authorityTLS = transport.TLSClientConfig
		}
	}
	if authorityClient == nil {
		// Shared HTTP transport settings do not imply an authority-only TLS policy.
		authorityClient = client
	}
	var kv *authoritykv.Etcd
	var store *authority.Store
	nativeAttached := false
	if len(config.StoreEndpoints) > 0 {
		var err error
		kv, err = authoritykv.NewEtcd(config.StoreEndpoints, authorityClient)
		if err != nil {
			return nil, err
		}
		if config.EtcdNativeKV {
			if err := kv.EnableNativeKV(authorityTLS); err != nil {
				return nil, err
			}
			defer func() {
				if !nativeAttached {
					_ = kv.CloseNativeKV()
				}
			}()
		}
		if config.EtcdLeaderReadPreference {
			if err := kv.ValidateLeaderReadPreference(); err != nil {
				return nil, err
			}
		}
		store, err = authority.New(kv, authority.Namespace(config.World, config.Space))
		if err != nil {
			return nil, err
		}
		if !found {
			admission, err := store.NodeAdmission(ctx, id)
			if errors.Is(err, authority.ErrNotFound) {
				return nil, world.ErrConfig
			}
			if err != nil {
				return nil, err
			}
			if admission.Retired {
				return nil, authority.ErrFenced
			}
			local = mesh.Assignment{Node: id, Cell: admission.Cell, Zone: admission.Zone, Bounds: config.Bounds}
		}
	}
	var constraint movement.Constraint
	if len(config.MotionBarriers) != 0 {
		barriers, err := movement.NewBarriers(config.Bounds, config.MotionBarriers)
		if err != nil {
			return nil, err
		}
		constraint, config.MotionBarriers = barriers, barriers.Bounds()
	}
	config.CellCadences = maps.Clone(config.CellCadences)
	if config.StandbyFailureProbeGrace != 0 {
		config.Assignments = slices.Clone(config.Assignments)
		config.Standby = slices.Clone(config.Standby)
	}
	w, err := world.New(world.Config{ID: config.World, Spaces: []world.SpaceConfig{{
		ID: config.Space, Cell: local.Cell, Bounds: local.Bounds, ChunkSize: config.ChunkSize, IndexSize: config.IndexSize,
		Mode: config.SimulationMode, TickInterval: config.CadenceFor(local.Cell).TickInterval, EventLimit: config.EventLimit,
		CaptureLifecycle: captureLifecycle && store == nil,
	}}})
	if err != nil {
		return nil, err
	}
	space, _ := w.Space(config.Space)
	public, err := interest.Rectangle(local.Bounds)
	if err != nil {
		return nil, err
	}
	boot, err := randomID()
	if err != nil {
		return nil, err
	}
	member := mesh.Member{Node: local.Node, Cell: local.Cell, Endpoint: endpoint, Incarnation: boot}
	var feed *meshreplica.Feed
	if config.ReplicaSpatialIndex {
		feed, err = meshreplica.NewIndexedFeed(member.Incarnation, config.HistoryLimit, config.IndexSize)
		if err != nil {
			return nil, err
		}
	} else {
		feed = meshreplica.NewFeed(member.Incarnation, config.HistoryLimit)
	}
	if config.SpatialTileDepth != 0 {
		if err := feed.EnableTileIndex(config.Bounds, config.SpatialTileDepth); err != nil {
			return nil, err
		}
	}
	node := &Node{
		config: config, member: member, http: client, space: space, motionConstraint: constraint,
		store: store, storageClient: kv,
		public: public, routes: make(map[foundation.EntityID]route),
		supplierReleases: make(chan supplierRelease, 64),
		feed:             feed,
		cache:            meshreplica.NewCache(config.CacheLimit, config.CacheMaxAge),
	}
	if config.StickyMotionTickVelocity {
		node.tickVelocity = newTickVelocityQueue(config.TickVelocityAdmissionLimit())
	}
	if config.BoundaryGhostMargin != 0 {
		node.boundaryGhosts = newBoundaryGhosts(config.CacheMaxAge, node.enqueueSupplierRelease)
	}
	initial, err := newTopology(mesh.Topology{Version: 1, Bounds: config.Bounds, Assignments: config.Assignments,
		MotionBarriers: config.MotionBarriers, StickyOwnership: config.DurableStickyOwnership})
	if err != nil {
		return nil, err
	}
	node.topology.Store(initial)
	if store != nil {
		if config.EtcdLeaderReadPreference {
			node.leaderReadStore = kv
		}
		if config.ChunkCacheBytes != 0 {
			node.chunkCache = newChunkCache(config.ChunkCacheBytes)
		}
		node.known = make(map[foundation.EntityID]knownProjection)
		namespace := authority.Namespace(config.World, config.Space)
		switch {
		case config.StickyMotionLosslessPages:
			node.store, err = authority.OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx, kv, namespace, initial.value, config.Standby)
		case config.StickyMotionCompactVelocityReceipts:
			node.store, err = authority.OpenStickyMotionPageGuardTopologyV2WideWithCompactReceipts(ctx, kv, namespace, initial.value, config.Standby)
		case config.StickyMotionRosterStamp:
			node.store, err = authority.OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx, kv, namespace, initial.value, config.Standby)
		case config.StickyMotionWidePages:
			node.store, err = authority.OpenStickyMotionPageGuardTopologyV2Wide(ctx, kv, namespace, initial.value, config.Standby)
		case config.StickyMotionPageWireV2 && len(config.Standby) != 0:
			node.store, err = authority.OpenStickyMotionPageGuardTopologyV2WithStandbys(ctx, kv, namespace, initial.value, config.Standby)
		case config.StickyMotionPageWireV2:
			node.store, err = authority.OpenStickyMotionPageGuardTopologyV2(ctx, kv, namespace, initial.value)
		case config.StickyMotionPageGuards:
			node.store, err = authority.OpenStickyMotionPageGuardTopology(ctx, kv, namespace, initial.value)
		case config.StickyMotionPages && len(config.Standby) != 0:
			node.store, err = authority.OpenStickyMotionPageTopologyWithStandbys(ctx, kv, namespace, initial.value, config.Standby)
		case config.StickyMotionPages:
			node.store, err = authority.OpenStickyMotionPageTopology(ctx, kv, namespace, initial.value)
		case config.DurableStickyBalance:
			node.store, err = authority.OpenStickyBalanceTopology(ctx, kv, namespace, initial.value, config.Standby)
		case config.DurableStickyResize:
			node.store, err = authority.OpenStickyResizeTopology(ctx, kv, namespace, initial.value, config.Standby)
		case config.DurableStickyGeometry && len(config.Standby) != 0:
			node.store, err = authority.OpenStickyGeometryTopologyWithStandbys(ctx, kv, namespace, initial.value, config.Standby)
		case config.DurableStickyGeometry:
			node.store, err = authority.OpenStickyGeometryTopology(ctx, kv, namespace, initial.value)
		case config.DurableStickyOwnership && len(config.Standby) != 0:
			node.store, err = authority.OpenStickyTopologyWithStandbys(ctx, kv, namespace, initial.value, config.Standby)
		case config.DurableStickyOwnership:
			node.store, err = authority.OpenStickyTopology(ctx, kv, namespace, initial.value)
		default:
			_, err = store.EnsureTopologyWithMotion(ctx, config.Bounds, config.Assignments, config.MotionBarriers)
		}
		if err != nil {
			return nil, err
		}
		if config.StickyMotionTickVelocityLimit == mesh.ExtendedWideTickVelocityLimit {
			if err := node.store.EnableExtendedTickVelocityLimit(); err != nil {
				return nil, err
			}
		}
		if _, err := node.currentTopology(ctx); err != nil {
			return nil, err
		}
		switch {
		case config.EventDeadlineWorkIndex:
			node.workIndex, err = node.store.EnsureEventDeadlineWorkIndex(ctx, config.WorkCacheRows)
		case config.EventSettledWorkCache:
			node.workIndex, err = node.store.EnsureEventSettledWorkIndex(ctx, config.WorkCacheRows)
		case config.EventTimerWorkCache:
			node.workIndex, err = node.store.EnsureEventTimerWorkIndex(ctx, config.WorkCacheRows)
		case config.RevisionedWorkIndex:
			node.workIndex, err = node.store.EnsureRevisionedWorkIndexWithCacheRows(ctx, config.WorkCacheRows)
		case config.ScopedWorkIndex:
			node.workIndex, err = node.store.EnsureWorkIndex(ctx)
		}
		if err != nil {
			return nil, err
		}
		if config.StickyMotionAckRosterStamp && node.workIndex != nil {
			node.workIndex.EnableRosterWriteAcknowledgements()
		}
		if config.StickyMotionColdStopProof && node.workIndex != nil {
			node.workIndex.EnableColdVelocityStopProof()
		}
		if config.StickyMotionShardedColdRoster && node.workIndex != nil {
			node.workIndex.EnableShardedColdRoster()
		}
		if err := node.attach(ctx, kv); err != nil {
			return nil, err
		}
		if config.ReplicaSupplierSnapshot || config.DurableSetupSpawnBatch {
			_, clusterID, suppliers, err := node.store.ReadSnapshotSuppliers(ctx, []foundation.NodeID{node.member.Node})
			if err == nil && suppliers[0].Member != node.member {
				err = ErrStaleAuthority
			}
			if err != nil {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
				defer cancel()
				return nil, errors.Join(err, node.store.Detach(cleanup, node.identity()))
			}
			node.supplierSnapshotCluster = clusterID
		}
		if kv.NativeKVEnabled() {
			node.nativeKVStore = kv
			nativeAttached = true
		}
		if captureLifecycle {
			node.EnableLifecycleEvents()
		}
		return node, nil
	}
	node.directory, err = meshdir.NewClient(directoryURL, config.Secret, client)
	if err != nil {
		return nil, err
	}
	if err := node.directory.Register(ctx, member); err != nil {
		return nil, err
	}
	return node, nil
}

func randomID() (string, error) {
	var data [16]byte
	if _, err := rand.Read(data[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(data[:]), nil
}

func (n *Node) identity() mesh.Identity {
	return mesh.Identity{Node: n.member.Node, Incarnation: n.member.Incarnation}
}

func (n *Node) Close(ctx context.Context) error {
	if n.tickVelocity != nil {
		n.tickVelocity.close()
	}
	n.pages.clear()
	if n.boundaryGhosts != nil {
		n.boundaryGhosts.close()
	}
	n.observationsClose.Store(true)
	if observed := n.observed.Load(); observed != nil {
		observed.Close()
	}
	if supplier := n.supplierLeases.Load(); supplier != nil {
		supplier.close()
	}
	n.flushSupplierReleases(ctx)
	if n.store != nil {
		err := n.store.Detach(ctx, n.identity())
		if n.nativeKVStore != nil {
			err = errors.Join(err, n.nativeKVStore.CloseNativeKV())
		}
		return err
	}
	return n.directory.Unregister(ctx, n.identity())
}

func (n *Node) Run(ctx context.Context) (terminal error) {
	if events := n.lifecycleJournal(); events != nil {
		n.recordWorkerEvent(ctx, events, runtimeevents.WorkerStarted, "", "", "", 0)
		defer func() {
			reason := "loop_exited"
			switch {
			case errors.Is(terminal, authoritykv.ErrLeaseExpired):
				reason = "membership_lost"
			case errors.Is(terminal, context.Canceled):
				reason = "shutdown"
			case terminal != nil:
				reason = "runtime_error"
			}
			n.recordWorkerEvent(ctx, events, runtimeevents.WorkerStopped, reason, "", "", 0)
		}()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel(nil)
		workers.Wait()
		// Close flushes these releases with its shutdown context, after
		// the canceled release consumer can no longer drain the queue.
		if n.boundaryGhosts != nil {
			n.boundaryGhosts.close()
		}
	}()
	start := func(run func(context.Context)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			run(ctx)
		}()
	}
	if n.store != nil {
		start(n.runTopologyRecovery)
	}
	if n.leaderReadStore != nil {
		runPreference := n.leaderReadStore.RunLeaderReadPreference
		if n.config.EtcdLeaderWritePreference {
			runPreference = n.leaderReadStore.RunLeaderReadWritePreference
		}
		start(func(ctx context.Context) {
			if err := runPreference(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("etcd leader read preference stopped", "node", n.member.Node, "error", err)
			}
		})
	}
	timing := n.cadence()
	if n.workIndex != nil && (n.config.EventWorkMarkerWatch || n.config.StickyMotionMarkerWatch) {
		budget := max(time.Millisecond, min(25*time.Millisecond, timing.TickInterval/2))
		startWatch := n.workIndex.StartEventMarkerWatch
		if n.config.StickyMotionMarkerWatch {
			startWatch = n.workIndex.StartStickyMarkerWatch
		}
		if n.config.StickyMotionRosterWatchFloor {
			startWatch = n.workIndex.StartStickyMarkerWatchWithRosterFloor
		}
		stop := startWatch(ctx, n.member.Node, budget)
		defer stop()
	}
	if n.config.EventDeadlineWorkIndex {
		start(n.runEventInventory)
	}
	if n.supplierReleases != nil {
		start(n.runSupplierReleases)
	}
	if n.boundaryGhosts != nil {
		start(n.runBoundaryGhosts)
	}
	if n.store != nil && n.config.BalanceInterval > 0 &&
		(n.member.Node == n.config.BalanceLeader || n.config.BalanceFailover) {
		start(n.runBalance)
	}
	if n.membership != nil {
		start(func(ctx context.Context) {
			if err := n.runMembership(ctx); err != nil {
				cancel(err)
			}
		})
		if n.configuredStandby() {
			start(n.runStandby)
		}
	}
	var pulse, eventPulse <-chan time.Time
	var hybridTimer *time.Timer
	var cadence hybridCadence
	var fixedTimer *time.Timer
	var fixedSchedule fixedTickSchedule
	if n.config.WorkerTickCatchup {
		fixedSchedule = newFixedTickSchedule(time.Now(), timing.TickInterval)
		fixedTimer = time.NewTimer(time.Until(fixedSchedule.next))
		defer fixedTimer.Stop()
		pulse = fixedTimer.C
	} else if n.config.HybridCoalesceDue {
		cadence = newHybridCadence(time.Now(), timing.TickInterval, timing.HybridEventInterval)
		hybridTimer = time.NewTimer(time.Until(cadence.next()))
		defer hybridTimer.Stop()
		pulse = hybridTimer.C
	} else {
		ticker := time.NewTicker(timing.TickInterval)
		defer ticker.Stop()
		pulse = ticker.C
		if timing.HybridEventInterval > 0 {
			eventTicker := time.NewTicker(timing.HybridEventInterval)
			defer eventTicker.Stop()
			eventPulse = eventTicker.C
		}
	}
	var warned, sweptObservations time.Time
	for {
		var due tickDeadlines
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case due.motion = <-pulse:
		case due.events = <-eventPulse:
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		started := time.Now()
		var retained bool
		var skipped uint64
		if fixedTimer != nil {
			// The pulse only wakes the Worker. The absolute phase provides
			// deadlines for dispatch and lag. The Tick samples real time.
			due.motion, retained, skipped = fixedSchedule.take(started)
			fixedTimer.Reset(time.Until(fixedSchedule.next))
			if due.motion.IsZero() {
				continue
			}
		} else if hybridTimer != nil {
			// Select all deadlines that have matured at dispatch. The timer
			// token can predate dispatch if the Worker was still busy.
			due = cadence.take(started)
			hybridTimer.Reset(time.Until(cadence.next()))
			if due.motion.IsZero() && due.events.IsZero() {
				continue
			}
		}
		motion, events := !due.motion.IsZero(), !due.events.IsZero()
		pass := tickCombined
		switch {
		case !motion:
			pass = tickEvents
		case !events && timing.HybridEventInterval > 0:
			pass = tickMotion
		}
		supplier := n.supplierLeases.Load()
		if (supplier != nil || n.observed.Load() != nil) && started.Sub(sweptObservations) >= time.Second {
			n.sweepObservations()
			if supplier != nil {
				supplier.sweep(n.topology.Load())
			}
			sweptObservations = started
		}
		span := "world.tick"
		if motion {
			n.load.movementTick.lag.Store(int64(started.Sub(due.motion)))
		} else {
			span = "world.event_poll"
		}
		if events {
			n.load.eventPoll.lag.Store(int64(started.Sub(due.events)))
		}
		if fixedTimer != nil {
			if retained {
				n.load.tickCatchupRetained.Add(1)
			}
			if skipped != 0 {
				n.load.tickCatchupSkipped.Add(skipped)
			}
		}
		tickCtx, endTick := telemetry.StartWorkerSpan(ctx, span)
		err := n.runTick(tickCtx, pass)
		endTick(err)
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if errors.Is(err, ErrInactiveCell) || errors.Is(err, errFrozenCell) {
			n.loaded.Store(false)
			continue
		}
		completedAt := time.Now()
		n.load.finishCadence(motion, events, completedAt.Sub(started), completedAt, err)
		if err == nil {
			if !n.config.EventDeadlineWorkIndex {
				n.loaded.Store(true)
			}
			continue
		}
		if n.store == nil {
			return err
		}
		if time.Since(warned) >= time.Second {
			slog.Warn("durable tick deferred", "node", n.member.Node, "pass", span, "error", err)
			warned = time.Now()
		}
	}
}

func (n *Node) tick(ctx context.Context) error {
	return n.runTick(ctx, tickCombined)
}

func (n *Node) runTick(ctx context.Context, pass tickPass) error {
	if n.store != nil {
		n.tickMu.Lock()
		defer n.tickMu.Unlock()
		var scratch *authority.WorkTickScratch
		if n.config.StickyMotionScalarColdInventory && pass&tickMotion != 0 {
			scratch = &n.tickScratch
			if n.config.StickyMotionStampedColdReuse {
				scratch.EnableStampedColdReuse()
			}
		}
		return n.durableTick(ctx, pass, scratch)
	}
	n.writes.Lock()
	defer n.writes.Unlock()
	if _, err := n.space.Step(ctx); err != nil {
		return err
	}
	return n.publish()
}

func (n *Node) Spawn(ctx context.Context, spec entity.Spec) (mesh.Authority, error) {
	if err := spec.Validate(); err != nil {
		return mesh.Authority{}, err
	}
	top, err := n.currentTopology(ctx)
	if err != nil {
		return mesh.Authority{}, err
	}
	assignment, err := n.activeAssignment(top)
	if err != nil {
		return mesh.Authority{}, err
	}
	if !assignment.Bounds.Owns(spec.Position) {
		return mesh.Authority{}, world.ErrOutOfWorld
	}
	if n.store != nil {
		record, err := n.store.Create(ctx, n.identity(), spec)
		if err != nil && record.Authority.Entity != 0 && record.Fencing != "" {
			check, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			verified, readErr := n.store.Get(check, record.Authority.Entity)
			cancel()
			if readErr == nil && verified.Fencing == record.Fencing {
				record, err = verified, nil
			}
		}
		if err != nil {
			return mesh.Authority{}, err
		}
		return record.Authority, n.install(record)
	}
	n.writes.Lock()
	defer n.writes.Unlock()
	a, err := n.directory.Allocate(ctx, n.identity())
	if err != nil {
		return mesh.Authority{}, err
	}
	if err := n.space.SpawnAssigned(ctx, a.Entity, spec); err != nil {
		n.release(ctx, a.Entity)
		return mesh.Authority{}, err
	}
	return a, n.publish()
}

func (n *Node) Apply(ctx context.Context, command entity.Command) error {
	if n.store != nil {
		id, err := randomID()
		if err != nil {
			return err
		}
		_, err = n.Command(ctx, mesh.CommandRequest{ID: id, Command: command})
		return err
	}
	if err := command.Validate(); err != nil {
		return err
	}
	if local, ok := n.space.Owner(command.Target); ok {
		return n.applyLocal(ctx, mesh.RoutedCommand{
			Authority: mesh.Authority{Entity: command.Target, Node: n.member.Node, Cell: local.Cell,
				Epoch: local.Epoch, Incarnation: n.member.Incarnation},
			Command: command,
		})
	}
	a, err := n.resolve(ctx, command.Target)
	if err != nil {
		return err
	}
	req := mesh.RoutedCommand{Authority: a, Command: command}
	if a.Node == n.member.Node {
		return n.applyLocal(ctx, req)
	}
	n.load.noteCross(a.Cell)
	err = mesh.Call(ctx, n.http, a.Endpoint, "/internal/v1/apply", n.config.Secret, req, nil)
	if err != nil {
		n.forget(command.Target)
	}
	if err != nil {
		return peerCommandError(err)
	}
	return nil
}

func (n *Node) applyLocal(ctx context.Context, request mesh.RoutedCommand) error {
	a := request.Authority
	reject := func() error {
		n.recordAuthorityRejection(ctx, a, request.Command.Target, runtimeevents.Event{Reason: authorityRejectionReason(ErrStaleAuthority)})
		return ErrStaleAuthority
	}
	if a.Node != n.member.Node || a.Cell != n.member.Cell || a.Incarnation != n.member.Incarnation ||
		a.Entity != request.Command.Target || a.Epoch == 0 {
		return reject()
	}
	n.writes.Lock()
	defer n.writes.Unlock()
	local, exists := n.space.Owner(a.Entity)
	if !exists {
		return entity.ErrNotFound
	}
	if local.Epoch != a.Epoch {
		return reject()
	}
	if err := n.space.Apply(ctx, request.Command); err != nil {
		return err
	}
	if request.Command.Kind == entity.Despawn {
		n.release(ctx, a.Entity)
	}
	return n.publish()
}

func (n *Node) release(ctx context.Context, id foundation.EntityID) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if err := n.directory.Release(cleanup, n.identity(), id); err != nil {
		slog.Warn("failed to remove inactive directory route", "entity", id, "error", err)
	}
}

// publish runs within writes and creates a boundary-filterable snapshot for
// the source's bounded delta feed. Fixed ownership starts at epoch one.
func (n *Node) publish() error {
	views, err := n.space.Query(n.public)
	if err != nil {
		return err
	}
	replicas := make([]ghost.Replica, len(views))
	for i, view := range views {
		replicas[i] = ghost.Replica{Owner: n.member.Cell, Epoch: 1, View: view}
	}
	n.load.localReal.Store(int64(len(views)))
	return n.feed.Publish(replicas)
}
