// Package mesh defines the versioned JSON mesh transport contracts.
package mesh

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/balance"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/spatial"
)

const (
	maxDurableTickParallelism  = 32
	maxReplicaQueryParallelism = 16
	maxGuardedInputEndpoints   = 16
	maxGuardedEndpointBytes    = 512

	// DefaultDurableMotionBatchSize preserves the original same-cell batch size.
	DefaultDurableMotionBatchSize = 64
	// MaxDurableMotionBatchSize leaves two shared fences in the 96-operation comparison list.
	MaxDurableMotionBatchSize = 94
	// DefaultTickVelocityLimit is the shared per-Worker admission limit per Tick.
	DefaultTickVelocityLimit = 16
	// WideTickVelocityLimit is the optional shared limit for wide guarded V2 pages.
	WideTickVelocityLimit = 24
	// ExtendedWideTickVelocityLimit raises queue admission without raising any transaction budget.
	ExtendedWideTickVelocityLimit = 28
	// CohortTickVelocityLimit shares admission across independently bounded physical cohorts.
	CohortTickVelocityLimit = 48
	// MaxWorkCacheRows bounds the revisioned work index's optional cache limit.
	MaxWorkCacheRows = 131_072
)

type Assignment struct {
	Cell   foundation.CellID `json:"cell"`
	Node   foundation.NodeID `json:"node"`
	Bounds foundation.Bounds `json:"bounds"`
	Zone   string            `json:"zone,omitempty"`
}

type Member struct {
	Node        foundation.NodeID `json:"node"`
	Cell        foundation.CellID `json:"cell"`
	Endpoint    string            `json:"endpoint"`
	Incarnation string            `json:"incarnation"`
}

type Identity struct {
	Node        foundation.NodeID `json:"node"`
	Incarnation string            `json:"incarnation"`
}

type Authority struct {
	Entity      foundation.EntityID `json:"entity"`
	Node        foundation.NodeID   `json:"node"`
	Cell        foundation.CellID   `json:"cell"`
	Epoch       foundation.Epoch    `json:"epoch"`
	Incarnation string              `json:"incarnation"`
	Endpoint    string              `json:"endpoint"`
}

// CellCadence specifies a Cell's Tick period and optional independent event period.
// Durations are encoded in nanoseconds. A zero event interval uses a combined Tick.
type CellCadence struct {
	TickInterval        time.Duration `json:"tick_interval"`
	HybridEventInterval time.Duration `json:"hybrid_event_interval,omitempty"`
}

type Config struct {
	World                  foundation.WorldID `json:"world"`
	Space                  foundation.SpaceID `json:"space"`
	Bounds                 foundation.Bounds  `json:"bounds"`
	Assignments            []Assignment       `json:"assignments"`
	Secret                 string             `json:"secret"`
	ClientToken            string             `json:"client_token"`
	ChunkSize              float64            `json:"chunk_size"`
	ChunkCacheBytes        int                `json:"chunk_cache_bytes,omitempty"`
	IndexSize              float64            `json:"index_size"`
	SimulationMode         simulation.Mode    `json:"simulation_mode,omitempty"`
	TickInterval           time.Duration      `json:"tick_interval"`                   // nanoseconds
	WorkerTickCatchup      bool               `json:"worker_tick_catchup,omitempty"`   // Preserve up to two older slots on a single durable Tick cadence.
	HybridEventInterval    time.Duration      `json:"hybrid_event_interval,omitempty"` // nanoseconds, zero uses the legacy cadence
	HybridCoalesceDue      bool               `json:"hybrid_coalesce_due,omitempty"`   // Share one pass when both independent cadences are due.
	EventLimit             int                `json:"event_limit"`
	HistoryLimit           int                `json:"history_limit"`
	CacheLimit             int                `json:"cache_limit"`
	Standby                []Standby          `json:"standby,omitempty"`
	AdminToken             string             `json:"admin_token,omitempty"`
	BalanceLeader          foundation.NodeID  `json:"balance_leader,omitempty"`
	BalanceInterval        time.Duration      `json:"balance_interval,omitempty"`
	BalanceFailover        bool               `json:"balance_failover,omitempty"`
	BalancePolicy          *balance.Policy    `json:"balance_policy,omitempty"`
	StoreEndpoints         []string           `json:"store_endpoints,omitempty"`
	MemberLeaseTTL         time.Duration      `json:"member_lease_ttl,omitempty"` // Nanoseconds, in whole seconds.
	ScopedWorkIndex        bool               `json:"scoped_work_index,omitempty"`
	RevisionedWorkIndex    bool               `json:"revisioned_work_index,omitempty"`
	WorkCacheRows          int                `json:"work_cache_rows,omitempty"` // Zero uses the default cold row limit. Larger limits reserve more Worker memory.
	EventWorkMarkerDelta   bool               `json:"event_work_marker_delta,omitempty"`
	FusedWorkTickRead      bool               `json:"fused_work_tick_read,omitempty"`
	RevisionHintedWorkRead bool               `json:"revision_hinted_work_tick_read,omitempty"`
	DurableTickParallelism int                `json:"durable_tick_parallelism,omitempty"`
	DurableMotionBatchSize int                `json:"durable_motion_batch_size,omitempty"`
	DurableHandoffBatch    bool               `json:"durable_handoff_batch,omitempty"`
	DurableTargetCommit    bool               `json:"durable_target_commit,omitempty"`
	CacheMaxAge            time.Duration      `json:"cache_max_age"` // nanoseconds

	// StandbyFailureProbeGrace is the minimum elapsed time between failed source probes.
	StandbyFailureProbeGrace time.Duration `json:"standby_failure_probe_grace,omitempty"`

	// CellCadences can override both periods for active, standby or future Cells.
	CellCadences map[foundation.CellID]CellCadence `json:"cell_cadences,omitempty"`

	EventTimerWorkCache       bool `json:"event_timer_work_cache,omitempty"`
	EventSettledWorkCache     bool `json:"event_settled_work_cache,omitempty"`
	EventDeadlineWorkIndex    bool `json:"event_deadline_work_index,omitempty"`
	EventWorkMarkerDepartures bool `json:"event_work_marker_departures,omitempty"`
	EventWorkMarkerWatch      bool `json:"event_work_marker_watch,omitempty"`
	DurableEventTimerTransfer bool `json:"durable_event_timer_transfer,omitempty"`
	EtcdNativeKV              bool `json:"etcd_native_kv,omitempty"`
	EtcdLeaderReadPreference  bool `json:"etcd_leader_read_preference,omitempty"`
	EtcdLeaderWritePreference bool `json:"etcd_leader_write_preference,omitempty"`
	EventAnchoredPlans        bool `json:"event_anchored_plans,omitempty"`
	DurableMotionAckVelocity  bool `json:"durable_motion_ack_velocity,omitempty"`

	// EventDeadlinePagedProjection reuses unchanged public projection pages during sparse V5 publications.
	EventDeadlinePagedProjection bool `json:"event_deadline_paged_projection,omitempty"`

	// ReplicaSpatialIndex accelerates selective snapshots and replica resets.
	ReplicaSpatialIndex bool `json:"replica_spatial_index,omitempty"`
	// SpatialTileDepth maintains optional sparse counts in the Worker publication.
	SpatialTileDepth uint8 `json:"spatial_tile_depth,omitempty"`
	// CommittedSpatialTileKinds indexes these types in the optional durable tile observer.
	CommittedSpatialTileKinds []string `json:"committed_spatial_tile_kinds,omitempty"`
	// ReplicaQueryParallelism limits concurrent Cell pulls in stateless queries.
	ReplicaQueryParallelism int `json:"replica_query_parallelism,omitempty"`
	// ReplicaSupplierSnapshot enables full-world reads from explicitly configured sticky Workers.
	ReplicaSupplierSnapshot bool `json:"replica_supplier_snapshot,omitempty"`
	// ReplicaSupplierSnapshotDelta enables retained, fenced full-world supplier deltas.
	ReplicaSupplierSnapshotDelta bool `json:"replica_supplier_snapshot_delta,omitempty"`

	// BoundaryGhostMargin extends each durable Worker's replica interest outside its Cell.
	BoundaryGhostMargin float64 `json:"boundary_ghost_margin,omitempty"`

	// DurableEventTimerActivation publishes committed timer transfers without a forwarding write.
	DurableEventTimerActivation bool `json:"durable_event_timer_activation,omitempty"`
	// DurableEventTimerTargetFinalize delegates freshly sealed V5 timer transfers.
	DurableEventTimerTargetFinalize bool `json:"durable_event_timer_target_finalize,omitempty"`
	// DurableEventTimerTopologyHint routes V5 moving timers using the latest observed topology.
	DurableEventTimerTopologyHint bool `json:"durable_event_timer_topology_hint,omitempty"`
	// DurableSparseProjection publishes bounded durable replica changes without rebuilding the feed.
	DurableSparseProjection bool `json:"durable_sparse_projection,omitempty"`

	// MotionBarriers fixes the velocity collision geometry of a new durable world.
	MotionBarriers []foundation.Bounds `json:"motion_barriers,omitempty"`

	// DurableStickyOwnership configures authority to stay with its worker as entities move.
	DurableStickyOwnership bool `json:"durable_sticky_ownership,omitempty"`
	// DurableSetupSpawnBatch enables trusted ordered stationary setup in a fixed world.
	DurableSetupSpawnBatch bool `json:"durable_setup_spawn_batch,omitempty"`
	// StickyMotionMarkerDelta opts sticky motion into a proved work inventory.
	StickyMotionMarkerDelta bool `json:"sticky_motion_marker_delta,omitempty"`
	// StickyMotionMarkerWatch uses a revisioned Watch to avoid reading marker ranges on each motion Tick.
	StickyMotionMarkerWatch bool `json:"sticky_motion_marker_watch,omitempty"`
	// StickyMotionMarkerPrefetch adds bounded canonical reads to an identified marker delta.
	StickyMotionMarkerPrefetch bool `json:"sticky_motion_marker_prefetch,omitempty"`
	// StickyMotionPages opts a new fixed sticky namespace into compact durable motion records.
	StickyMotionPages bool `json:"sticky_motion_pages,omitempty"`
	// StickyMotionPageGuards pins the opt-in page-level base write fence in a new namespace.
	StickyMotionPageGuards bool `json:"sticky_motion_page_guards,omitempty"`
	// StickyMotionPageWireV2 pins lossless compressed guarded motion pages in a new namespace.
	StickyMotionPageWireV2 bool `json:"sticky_motion_page_wire_v2,omitempty"`
	// StickyMotionLargePageGuardBatch uses the V2 transaction budgets to batch more motion rows.
	StickyMotionLargePageGuardBatch bool `json:"sticky_motion_large_page_guard_batch,omitempty"`
	// StickyMotionSampledPageGuardBudget optionally sizes wide cohorts from complete sampled pages.
	StickyMotionSampledPageGuardBudget bool `json:"sticky_motion_sampled_page_guard_budget,omitempty"`
	// StickyMotionGuardedStopBatch applies kinematic stops in guarded V2 batches.
	StickyMotionGuardedStopBatch bool `json:"sticky_motion_guarded_stop_batch,omitempty"`
	// StickyMotionGuardedOverlayPrune discards superseded rows when rewriting a guarded V2 page.
	StickyMotionGuardedOverlayPrune bool `json:"sticky_motion_guarded_overlay_prune,omitempty"`
	// StickyMotionGuardedVelocityPrecheck releases incompatible per-entity inputs before a guarded batch.
	StickyMotionGuardedVelocityPrecheck bool `json:"sticky_motion_guarded_velocity_precheck,omitempty"`
	// StickyMotionGuardedVelocityPlanReuse retains encoded warm plans for one Tick.
	StickyMotionGuardedVelocityPlanReuse bool `json:"sticky_motion_guarded_velocity_plan_reuse,omitempty"`
	// StickyMotionWidePages pins 512-ID V2 cohorts in a new guarded namespace.
	StickyMotionWidePages bool `json:"sticky_motion_wide_pages,omitempty"`
	// StickyMotionRosterStamp pins atomic per-worker work revisions in a new wide namespace.
	StickyMotionRosterStamp bool `json:"sticky_motion_roster_stamp,omitempty"`
	// StickyMotionCompactVelocityReceipts pins the binary velocity receipt format.
	StickyMotionCompactVelocityReceipts bool `json:"sticky_motion_compact_velocity_receipts,omitempty"`
	// StickyMotionLosslessPages pins the V3 page codec with wide V2 fallback in a new namespace.
	StickyMotionLosslessPages bool `json:"sticky_motion_lossless_pages,omitempty"`
	// StickyMotionAckRosterStamp advances the WorkIndex after confirmed guarded writes.
	StickyMotionAckRosterStamp bool `json:"sticky_motion_ack_roster_stamp,omitempty"`
	// StickyMotionShardedColdRoster shares unchanged buckets of proved stationary work rows.
	StickyMotionShardedColdRoster bool `json:"sticky_motion_sharded_cold_roster,omitempty"`
	// StickyMotionRosterWatchFloor reuses a missed stamp's exact snapshot for the marker watch.
	StickyMotionRosterWatchFloor bool `json:"sticky_motion_roster_watch_floor,omitempty"`
	// StickyMotionGuardReuse uses current page guards to authorize cached physical bases.
	StickyMotionGuardReuse bool `json:"sticky_motion_guard_reuse,omitempty"`
	// StickyMotionGuardReuseRebase carries confirmed local base writes into the cache.
	StickyMotionGuardReuseRebase bool `json:"sticky_motion_guard_reuse_rebase,omitempty"`
	// StandbyColdReadParallelism bounds exact reads in a successor's first cold motion inventory.
	StandbyColdReadParallelism int `json:"standby_cold_read_parallelism,omitempty"`
	// StickyMotionScalarColdInventory defers copying stationary fields until projection needs them.
	StickyMotionScalarColdInventory bool `json:"sticky_motion_scalar_cold_inventory,omitempty"`
	// StickyMotionStampedColdReuse reuses bounded immutable cold Tick layouts after a fresh roster proof.
	StickyMotionStampedColdReuse bool `json:"sticky_motion_stamped_cold_reuse,omitempty"`
	// StickyMotionStampedScopeReuse rechecks only changed projection membership after the same stamped roster.
	StickyMotionStampedScopeReuse bool `json:"sticky_motion_stamped_scope_reuse,omitempty"`
	// StickyMotionTickVelocity admits guarded input into the durable motion commit.
	StickyMotionTickVelocity bool `json:"sticky_motion_tick_velocity,omitempty"`
	// StickyMotionTickVelocityLimit optionally raises shared Tick admission to 24 or 28 on wide V2 or V3 pages.
	StickyMotionTickVelocityLimit int `json:"sticky_motion_tick_velocity_limit,omitempty"`
	// StickyMotionTickVelocityCohorts admits up to 48 requests across disjoint pages.
	StickyMotionTickVelocityCohorts bool `json:"sticky_motion_tick_velocity_cohorts,omitempty"`
	// StickyMotionColdVelocityBatch batches guarded starts from stationary V2 records.
	StickyMotionColdVelocityBatch bool `json:"sticky_motion_cold_velocity_batch,omitempty"`
	// StickyMotionColdGuardRebase preserves proved bases of siblings after a confirmed cold start.
	StickyMotionColdGuardRebase bool `json:"sticky_motion_cold_guard_rebase,omitempty"`
	// StickyMotionFuseColdVelocity lets a single guarded motion batch share its write with a proved cold cohort.
	StickyMotionFuseColdVelocity bool `json:"sticky_motion_fuse_cold_velocity,omitempty"`
	// StickyMotionColdStopProof reuses exact confirmed-Stop witnesses for cold velocity CAS.
	StickyMotionColdStopProof bool `json:"sticky_motion_cold_stop_proof,omitempty"`
	// StickyMotionTickVelocityMaxWait permits a still-unclaimed input at the front
	// of its entity queue to enter the original scalar path once the wait elapses.
	StickyMotionTickVelocityMaxWait time.Duration `json:"sticky_motion_tick_velocity_max_wait,omitempty"`
	// StickyMotionGuardedRouteHint lets fenced writes try an older configured owner endpoint.
	StickyMotionGuardedRouteHint bool `json:"sticky_motion_guarded_route_hint,omitempty"`
	// GuardedInputEndpoints adds explicitly trusted standby URLs for direct guarded input only.
	GuardedInputEndpoints []string `json:"guarded_input_endpoints,omitempty"`
	// StickyMotionBaseHints proves unchanged compact bases during each page sample.
	StickyMotionBaseHints bool `json:"sticky_motion_base_hints,omitempty"`
	// StickyMotionPrelockRead samples the compact work inventory before taking the motion lock.
	StickyMotionPrelockRead bool `json:"sticky_motion_prelock_read,omitempty"`
	// StickyMotionCompactReadFusion combines the marker proof and first compact work batch.
	StickyMotionCompactReadFusion bool `json:"sticky_motion_compact_read_fusion,omitempty"`
	// DurableStickyGeometry opts a new sticky namespace into owner-preserving boundary edits.
	DurableStickyGeometry bool `json:"durable_sticky_geometry,omitempty"`
	// DurableStickyResize enables owner-preserving split and drained merge plans in a fresh namespace.
	DurableStickyResize bool `json:"durable_sticky_resize,omitempty"`
	// DurableStickyBalance enables measured resizing and fenced authority redistribution.
	DurableStickyBalance bool `json:"durable_sticky_balance,omitempty"`
}

func LoadConfig(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, MaxBody+1))
	if err != nil {
		return Config{}, err
	}
	if len(data) > MaxBody {
		return Config{}, errors.New("mesh configuration exceeds decoding limits")
	}
	var config Config
	if err := decodeJSON(bytes.NewReader(data), &config); err != nil {
		return Config{}, fmt.Errorf("decode mesh configuration: %w", err)
	}
	if _, err := config.Layout(); err != nil {
		return Config{}, err
	}
	return config, nil
}

// CadenceFor returns the explicit Cell cadence or the world's default periods.
func (c Config) CadenceFor(cell foundation.CellID) CellCadence {
	if cadence, ok := c.CellCadences[cell]; ok {
		return cadence
	}
	return CellCadence{TickInterval: c.TickInterval, HybridEventInterval: c.HybridEventInterval}
}

// MotionBatchSize returns the effective same-cell durable motion limit in a valid configuration.
func (c Config) MotionBatchSize() int {
	if c.DurableMotionBatchSize == 0 {
		return DefaultDurableMotionBatchSize
	}
	return c.DurableMotionBatchSize
}

// TickVelocityLimit returns the original admission and storage-cohort limit.
func (c Config) TickVelocityLimit() int {
	if c.StickyMotionTickVelocityLimit == 0 {
		return DefaultTickVelocityLimit
	}
	return c.StickyMotionTickVelocityLimit
}

// TickVelocityAdmissionLimit returns the total requests a Tick can claim.
func (c Config) TickVelocityAdmissionLimit() int {
	if c.StickyMotionTickVelocityCohorts {
		return CohortTickVelocityLimit
	}
	return c.TickVelocityLimit()
}

// ValidateGuardedInputEndpoints checks the explicit guard-only extension to a
// caller's ingress list. A nil ingress checks the standalone mesh config.
func (c Config) ValidateGuardedInputEndpoints(ingress []string) error {
	extra := c.GuardedInputEndpoints
	if len(extra) == 0 {
		return nil
	}
	if !c.StickyMotionGuardedRouteHint || !c.DurableStickyOwnership || len(c.Standby) == 0 {
		return errors.New("guarded_input_endpoints requires sticky guarded route hints and configured standbys")
	}
	if len(extra) > min(maxGuardedInputEndpoints, len(c.Standby)) {
		return errors.New("too many guarded input endpoints")
	}
	configured := make(map[string]bool, len(ingress)+len(extra))
	for _, endpoint := range ingress {
		if key, ok := guardedEndpointKey(endpoint); ok {
			configured[key] = true
		}
	}
	for _, endpoint := range extra {
		if len(endpoint) > maxGuardedEndpointBytes {
			return errors.New("guarded input endpoint exceeds length limit")
		}
		key, ok := guardedEndpointKey(endpoint)
		if !ok {
			return errors.New("invalid guarded input endpoint")
		}
		if configured[key] {
			return errors.New("duplicate guarded input endpoint")
		}
		configured[key] = true
	}
	return nil
}

func guardedEndpointKey(endpoint string) (string, bool) {
	if !ValidEndpoint(endpoint) {
		return "", false
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", false
	}
	host := strings.ToLower(u.Host)
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return "", false
		}
		host = strings.TrimSuffix(host, ":"+port)
		if !(u.Scheme == "http" && n == 80 || u.Scheme == "https" && n == 443) {
			host += ":" + strconv.FormatUint(n, 10)
		}
	} else if strings.HasSuffix(host, ":") {
		return "", false
	}
	return u.Scheme + "://" + host, true
}

func (c Config) Layout() (*partition.Fixed, error) {
	if (c.SimulationMode != "" && !c.SimulationMode.Valid()) || c.World == "" || c.Space == "" || c.Secret == "" || c.ClientToken == "" || c.Secret == c.ClientToken ||
		!foundation.ValidGridSize(c.ChunkSize) || !foundation.ValidGridSize(c.IndexSize) ||
		c.TickInterval <= 0 || c.EventLimit <= 0 || c.HistoryLimit <= 0 ||
		c.CacheLimit <= 0 || c.CacheMaxAge <= 0 || c.ChunkCacheBytes < 0 || c.ChunkCacheBytes > maxChunkCacheBytes {
		return nil, errors.New("invalid mesh configuration")
	}
	if c.SpatialTileDepth != 0 && !spatial.ValidTileGrid(c.Bounds, c.SpatialTileDepth) {
		return nil, errors.New("spatial_tile_depth exceeds the supported bounds or depth")
	}
	if len(c.CommittedSpatialTileKinds) > 0 {
		if c.SpatialTileDepth == 0 || len(c.CommittedSpatialTileKinds) > spatial.MaxTileKinds {
			return nil, errors.New("committed_spatial_tile_kinds requires a bounded spatial_tile_depth")
		}
		seen := make(map[string]bool, len(c.CommittedSpatialTileKinds))
		for _, kind := range c.CommittedSpatialTileKinds {
			if seen[kind] || !spatial.ValidTileKind(kind) {
				return nil, errors.New("committed_spatial_tile_kinds must contain distinct valid entity types")
			}
			seen[kind] = true
		}
	}
	if c.BoundaryGhostMargin < 0 || math.IsNaN(c.BoundaryGhostMargin) || math.IsInf(c.BoundaryGhostMargin, 0) {
		return nil, errors.New("boundary_ghost_margin must be finite and nonnegative")
	}
	if c.HybridEventInterval < 0 || (c.HybridEventInterval > 0 && c.SimulationMode != simulation.Hybrid) {
		return nil, errors.New("hybrid_event_interval must be positive and requires simulation_mode hybrid when set")
	}
	if c.EtcdLeaderWritePreference && !c.EtcdLeaderReadPreference {
		return nil, errors.New("etcd_leader_write_preference requires etcd_leader_read_preference")
	}
	if c.HybridCoalesceDue && c.HybridEventInterval == 0 {
		return nil, errors.New("hybrid_coalesce_due requires a positive hybrid_event_interval")
	}
	if c.WorkerTickCatchup && (c.HybridEventInterval != 0 || c.HybridCoalesceDue ||
		(c.SimulationMode == simulation.EventDriven && !c.EventDeadlineWorkIndex)) {
		return nil, errors.New("worker_tick_catchup requires a single Tick cadence and the deadline index for EventDriven simulation")
	}
	for cell, cadence := range c.CellCadences {
		if cell == "" || len(cell) > 256 || !utf8.ValidString(string(cell)) {
			return nil, fmt.Errorf("invalid Cell ID %q in cell_cadences", cell)
		}
		if cadence.TickInterval <= 0 {
			return nil, fmt.Errorf("cell_cadences[%q].tick_interval must be positive", cell)
		}
		if cadence.HybridEventInterval < 0 || (cadence.HybridEventInterval > 0 && c.SimulationMode != simulation.Hybrid) {
			return nil, fmt.Errorf("cell_cadences[%q].hybrid_event_interval must be nonnegative and requires simulation_mode hybrid when positive", cell)
		}
		if c.HybridCoalesceDue && cadence.HybridEventInterval == 0 {
			return nil, fmt.Errorf("hybrid_coalesce_due requires a positive hybrid_event_interval for Cell %q", cell)
		}
		if c.WorkerTickCatchup && cadence.HybridEventInterval > 0 {
			return nil, fmt.Errorf("worker_tick_catchup requires a single Tick cadence for Cell %q", cell)
		}
	}
	if c.StickyMotionPages {
		switch {
		case !c.DurableStickyOwnership || !c.ScopedWorkIndex || c.SimulationMode == simulation.EventDriven:
			return nil, errors.New("sticky_motion_pages requires fixed or hybrid motion, durable_sticky_ownership and scoped_work_index")
		case c.DurableStickyGeometry || c.DurableStickyResize || c.DurableStickyBalance || c.BalanceInterval != 0:
			return nil, errors.New("sticky_motion_pages requires a fixed sticky layout without automatic balance")
		case c.FusedWorkTickRead || c.RevisionHintedWorkRead || c.StickyMotionMarkerPrefetch:
			return nil, errors.New("sticky_motion_pages disallows revision hints, fused reads and marker prefetch")
		case c.EventWorkMarkerDelta || c.EventWorkMarkerDepartures || c.EventWorkMarkerWatch ||
			c.EventTimerWorkCache || c.EventSettledWorkCache || c.EventDeadlineWorkIndex || c.EventAnchoredPlans:
			return nil, errors.New("sticky_motion_pages does not support specialized event-driven work or plan modes")
		case c.DurableHandoffBatch || c.DurableTargetCommit || c.DurableEventTimerTransfer || c.DurableEventTimerActivation:
			return nil, errors.New("sticky_motion_pages requires scalar authority handoff")
		}
	}
	if c.DurableMotionAckVelocity && c.SimulationMode == simulation.EventDriven {
		return nil, errors.New("durable_motion_ack_velocity requires fixed or hybrid motion")
	}
	if c.DurableTargetCommit && !c.DurableHandoffBatch {
		return nil, errors.New("durable_target_commit requires durable_handoff_batch")
	}
	if c.RevisionedWorkIndex && !c.ScopedWorkIndex {
		return nil, errors.New("revisioned_work_index requires scoped_work_index")
	}
	if c.DurableSetupSpawnBatch && (!c.DurableStickyOwnership || !c.RevisionedWorkIndex ||
		c.SimulationMode == simulation.EventDriven || c.DurableStickyGeometry || c.DurableStickyResize ||
		c.DurableStickyBalance || len(c.Standby) != 0 || c.AdminToken == "") {
		return nil, errors.New("durable_setup_spawn_batch requires fixed sticky ownership, revisioned Tick work indexing and a distinct admin token")
	}
	if c.WorkCacheRows < 0 || c.WorkCacheRows > MaxWorkCacheRows || (c.WorkCacheRows != 0 && !c.RevisionedWorkIndex) {
		return nil, fmt.Errorf("work_cache_rows must be zero or 1 to %d with revisioned_work_index enabled", MaxWorkCacheRows)
	}
	if c.EventWorkMarkerDelta && (!c.RevisionedWorkIndex || c.SimulationMode != simulation.EventDriven) {
		return nil, errors.New("event_work_marker_delta requires EventDriven simulation and revisioned_work_index")
	}
	if c.EventWorkMarkerDepartures && !c.EventWorkMarkerDelta {
		return nil, errors.New("event_work_marker_departures requires event_work_marker_delta")
	}
	if c.EventWorkMarkerWatch && !c.EventWorkMarkerDelta {
		return nil, errors.New("event_work_marker_watch requires event_work_marker_delta")
	}
	if c.EventTimerWorkCache && !c.EventWorkMarkerDelta {
		return nil, errors.New("event_timer_work_cache requires event_work_marker_delta")
	}
	if c.EventSettledWorkCache && !c.EventTimerWorkCache {
		return nil, errors.New("event_settled_work_cache requires event_timer_work_cache")
	}
	if c.EventDeadlineWorkIndex && (!c.EventSettledWorkCache || c.SimulationMode != simulation.EventDriven) {
		return nil, errors.New("event_deadline_work_index requires EventDriven simulation and event_settled_work_cache")
	}
	if c.EventDeadlinePagedProjection && !c.EventDeadlineWorkIndex {
		return nil, errors.New("event_deadline_paged_projection requires event_deadline_work_index")
	}
	if c.DurableEventTimerTransfer && c.SimulationMode != simulation.EventDriven {
		return nil, errors.New("durable_event_timer_transfer requires EventDriven simulation")
	}
	if c.DurableEventTimerActivation && !c.DurableEventTimerTransfer {
		return nil, errors.New("durable_event_timer_activation requires durable_event_timer_transfer")
	}
	if c.DurableEventTimerTargetFinalize && (!c.DurableEventTimerTransfer || !c.EventDeadlineWorkIndex) {
		return nil, errors.New("durable_event_timer_target_finalize requires durable_event_timer_transfer and event_deadline_work_index")
	}
	if c.DurableSparseProjection && c.EventDeadlinePagedProjection {
		return nil, errors.New("durable_sparse_projection and event_deadline_paged_projection cannot be combined")
	}
	if c.DurableEventTimerTargetFinalize && c.DurableStickyOwnership {
		return nil, errors.New("durable_event_timer_target_finalize requires spatially coupled ownership")
	}
	if c.DurableEventTimerTopologyHint && !c.DurableEventTimerTargetFinalize {
		return nil, errors.New("durable_event_timer_topology_hint requires durable_event_timer_target_finalize")
	}
	if c.EventAnchoredPlans && c.SimulationMode != simulation.EventDriven {
		return nil, errors.New("event_anchored_plans requires EventDriven simulation")
	}
	if c.FusedWorkTickRead && !c.RevisionedWorkIndex {
		return nil, errors.New("fused_work_tick_read requires revisioned_work_index")
	}
	if c.RevisionHintedWorkRead && !c.FusedWorkTickRead {
		return nil, errors.New("revision_hinted_work_tick_read requires fused_work_tick_read")
	}
	if c.StickyMotionMarkerDelta {
		if c.StickyMotionPages && !c.RevisionedWorkIndex {
			return nil, errors.New("sticky_motion_marker_delta with sticky_motion_pages requires revisioned_work_index")
		}
		if !c.StickyMotionPages && (!c.DurableStickyOwnership || !c.RevisionHintedWorkRead || c.SimulationMode == simulation.EventDriven) {
			return nil, errors.New("sticky_motion_marker_delta requires sticky authority, revision_hinted_work_tick_read, and fixed or hybrid motion")
		}
	}
	if c.StickyMotionGuardReuse && (!c.StickyMotionPageGuards || !c.StickyMotionBaseHints) {
		return nil, errors.New("sticky_motion_guard_reuse requires sticky_motion_page_guards and sticky_motion_base_hints")
	}
	if c.StickyMotionGuardReuseRebase && (!c.StickyMotionGuardReuse || !c.StickyMotionTickVelocity) {
		return nil, errors.New("sticky_motion_guard_reuse_rebase requires sticky_motion_guard_reuse and sticky_motion_tick_velocity")
	}
	if c.StandbyColdReadParallelism != 0 && (c.StandbyColdReadParallelism < 2 || c.StandbyColdReadParallelism > 4 ||
		len(c.Standby) == 0 || !c.StickyMotionPageWireV2 || !c.StickyMotionGuardReuseRebase || c.StickyMotionScalarColdInventory) {
		return nil, errors.New("standby_cold_read_parallelism requires 2 to 4 parallel reads, a configured standby and guarded V2 rebase without scalar cold inventory")
	}
	if c.StickyMotionScalarColdInventory && (!c.StickyMotionPageWireV2 || !c.StickyMotionGuardReuse) {
		return nil, errors.New("sticky_motion_scalar_cold_inventory requires sticky_motion_page_wire_v2 and sticky_motion_guard_reuse")
	}
	if c.StickyMotionStampedColdReuse && (!c.StickyMotionScalarColdInventory || !c.StickyMotionRosterStamp || !c.StickyMotionShardedColdRoster || !c.DurableSparseProjection) {
		return nil, errors.New("sticky_motion_stamped_cold_reuse requires the scalar, stamped, sharded cold inventory and durable sparse projection")
	}
	if c.StickyMotionStampedScopeReuse && !c.StickyMotionStampedColdReuse {
		return nil, errors.New("sticky_motion_stamped_scope_reuse requires sticky_motion_stamped_cold_reuse")
	}
	if c.StickyMotionGuardedRouteHint && !c.DurableStickyOwnership {
		return nil, errors.New("sticky_motion_guarded_route_hint requires durable_sticky_ownership")
	}
	if err := c.ValidateGuardedInputEndpoints(nil); err != nil {
		return nil, err
	}
	if c.StickyMotionTickVelocity && !c.StickyMotionPageGuards {
		return nil, errors.New("sticky_motion_tick_velocity requires sticky_motion_page_guards")
	}
	switch c.StickyMotionTickVelocityLimit {
	case 0:
	case WideTickVelocityLimit, ExtendedWideTickVelocityLimit:
		if !c.StickyMotionTickVelocity || !c.StickyMotionPageWireV2 || !c.StickyMotionWidePages {
			return nil, errors.New("sticky_motion_tick_velocity_limit requires sticky_motion_tick_velocity, sticky_motion_page_wire_v2 and sticky_motion_wide_pages")
		}
	default:
		return nil, fmt.Errorf("sticky_motion_tick_velocity_limit must be %d or %d when set", WideTickVelocityLimit, ExtendedWideTickVelocityLimit)
	}
	if c.StickyMotionTickVelocityCohorts &&
		(c.StickyMotionTickVelocityLimit != ExtendedWideTickVelocityLimit || !c.StickyMotionLargePageGuardBatch ||
			!c.StickyMotionGuardedStopBatch || !c.StickyMotionColdVelocityBatch) {
		return nil, errors.New("sticky_motion_tick_velocity_cohorts requires wide 28-input guarded motion with batching, stops and cold starts")
	}
	if c.StickyMotionColdVelocityBatch && (!c.StickyMotionTickVelocity || !c.StickyMotionPageWireV2) {
		return nil, errors.New("sticky_motion_cold_velocity_batch requires sticky_motion_tick_velocity and sticky_motion_page_wire_v2")
	}
	if c.StickyMotionColdGuardRebase && (!c.StickyMotionColdVelocityBatch || !c.StickyMotionGuardReuseRebase || !c.StickyMotionAckRosterStamp) {
		return nil, errors.New("sticky_motion_cold_guard_rebase requires sticky_motion_cold_velocity_batch, sticky_motion_guard_reuse_rebase and sticky_motion_ack_roster_stamp")
	}
	if c.StickyMotionFuseColdVelocity && (!c.StickyMotionColdGuardRebase || !c.StickyMotionGuardedStopBatch) {
		return nil, errors.New("sticky_motion_fuse_cold_velocity requires sticky_motion_cold_guard_rebase and sticky_motion_guarded_stop_batch")
	}
	if c.StickyMotionColdStopProof && (!c.StickyMotionColdGuardRebase || !c.StickyMotionGuardedStopBatch) {
		return nil, errors.New("sticky_motion_cold_stop_proof requires sticky_motion_cold_guard_rebase and sticky_motion_guarded_stop_batch")
	}
	if c.StickyMotionPageWireV2 && !c.StickyMotionPageGuards {
		return nil, errors.New("sticky_motion_page_wire_v2 requires sticky_motion_page_guards")
	}
	if c.StickyMotionLargePageGuardBatch && !c.StickyMotionPageWireV2 {
		return nil, errors.New("sticky_motion_large_page_guard_batch requires sticky_motion_page_wire_v2")
	}
	if c.StickyMotionGuardedStopBatch && !c.StickyMotionLargePageGuardBatch {
		return nil, errors.New("sticky_motion_guarded_stop_batch requires sticky_motion_large_page_guard_batch")
	}
	if c.StickyMotionGuardedOverlayPrune && !c.StickyMotionPageWireV2 {
		return nil, errors.New("sticky_motion_guarded_overlay_prune requires sticky_motion_page_wire_v2")
	}
	if c.StickyMotionGuardedVelocityPrecheck && (!c.StickyMotionLargePageGuardBatch || !c.StickyMotionTickVelocity) {
		return nil, errors.New("sticky_motion_guarded_velocity_precheck requires sticky_motion_large_page_guard_batch and sticky_motion_tick_velocity")
	}
	if c.StickyMotionGuardedVelocityPlanReuse && !c.StickyMotionGuardedVelocityPrecheck {
		return nil, errors.New("sticky_motion_guarded_velocity_plan_reuse requires sticky_motion_guarded_velocity_precheck")
	}
	if c.StickyMotionWidePages && !c.StickyMotionLargePageGuardBatch {
		return nil, errors.New("sticky_motion_wide_pages requires sticky_motion_large_page_guard_batch")
	}
	if c.StickyMotionSampledPageGuardBudget && !c.StickyMotionWidePages {
		return nil, errors.New("sticky_motion_sampled_page_guard_budget requires sticky_motion_wide_pages")
	}
	if c.StickyMotionRosterStamp && !c.StickyMotionWidePages {
		return nil, errors.New("sticky_motion_roster_stamp requires sticky_motion_wide_pages")
	}
	if c.StickyMotionCompactVelocityReceipts && (!c.StickyMotionRosterStamp || !c.StickyMotionTickVelocity) {
		return nil, errors.New("sticky_motion_compact_velocity_receipts requires sticky_motion_roster_stamp and sticky_motion_tick_velocity")
	}
	if c.StickyMotionLosslessPages && !c.StickyMotionCompactVelocityReceipts {
		return nil, errors.New("sticky_motion_lossless_pages requires sticky_motion_compact_velocity_receipts")
	}
	if c.StickyMotionAckRosterStamp && !c.StickyMotionRosterStamp {
		return nil, errors.New("sticky_motion_ack_roster_stamp requires sticky_motion_roster_stamp")
	}
	if c.StickyMotionShardedColdRoster && !c.StickyMotionRosterStamp {
		return nil, errors.New("sticky_motion_sharded_cold_roster requires sticky_motion_roster_stamp")
	}
	if c.StickyMotionRosterWatchFloor && (!c.StickyMotionRosterStamp || !c.StickyMotionMarkerWatch) {
		return nil, errors.New("sticky_motion_roster_watch_floor requires sticky_motion_roster_stamp and sticky_motion_marker_watch")
	}
	if c.StickyMotionTickVelocityMaxWait < 0 {
		return nil, errors.New("sticky_motion_tick_velocity_max_wait must be nonnegative")
	}
	if c.StickyMotionTickVelocityMaxWait > 0 && !c.StickyMotionTickVelocity {
		return nil, errors.New("sticky_motion_tick_velocity_max_wait requires sticky_motion_tick_velocity")
	}
	if c.StickyMotionPageGuards {
		switch {
		case !c.StickyMotionPages || !c.StickyMotionMarkerDelta:
			return nil, errors.New("sticky_motion_page_guards requires sticky_motion_pages and sticky_motion_marker_delta")
		case len(c.Standby) != 0 && !c.StickyMotionPageWireV2:
			return nil, errors.New("sticky_motion_page_guards with standby workers requires sticky_motion_page_wire_v2")
		case c.StickyMotionCompactReadFusion || c.StickyMotionPrelockRead:
			return nil, errors.New("sticky_motion_page_guards requires the standard compact sampling path")
		}
	}
	if c.StickyMotionCompactReadFusion && !c.StickyMotionBaseHints {
		return nil, errors.New("sticky_motion_compact_read_fusion requires sticky_motion_base_hints")
	}
	if c.StickyMotionBaseHints && (!c.StickyMotionPages || !c.StickyMotionMarkerDelta) {
		return nil, errors.New("sticky_motion_base_hints requires sticky_motion_pages and sticky_motion_marker_delta")
	}
	if c.StickyMotionPrelockRead && (!c.StickyMotionPages || !c.StickyMotionMarkerDelta) {
		return nil, errors.New("sticky_motion_prelock_read requires sticky_motion_pages and sticky_motion_marker_delta")
	}
	if c.StickyMotionMarkerPrefetch && !c.StickyMotionMarkerDelta {
		return nil, errors.New("sticky_motion_marker_prefetch requires sticky_motion_marker_delta")
	}
	if c.StickyMotionMarkerWatch && !c.StickyMotionMarkerDelta {
		return nil, errors.New("sticky_motion_marker_watch requires sticky_motion_marker_delta")
	}
	if c.MemberLeaseTTL < 0 || c.MemberLeaseTTL%time.Second != 0 {
		return nil, errors.New("membership lease TTL must be a positive whole number of seconds or zero")
	}
	if c.StandbyFailureProbeGrace != 0 {
		if c.StandbyFailureProbeGrace < 750*time.Millisecond || c.StandbyFailureProbeGrace >= c.MemberLeaseTTL {
			return nil, errors.New("standby_failure_probe_grace must be at least 750ms and less than the membership lease TTL")
		}
		if len(c.StoreEndpoints) == 0 || len(c.Standby) == 0 || !c.DurableStickyOwnership || !c.StickyMotionPageWireV2 {
			return nil, errors.New("standby_failure_probe_grace requires an authority store, guarded compact sticky motion and a configured standby")
		}
	}
	if c.DurableTickParallelism < 0 || c.DurableTickParallelism > maxDurableTickParallelism {
		return nil, fmt.Errorf("durable tick parallelism must be between 1 and %d or zero", maxDurableTickParallelism)
	}
	if c.ReplicaSupplierSnapshot && (!c.DurableStickyOwnership || len(c.StoreEndpoints) == 0) {
		return nil, errors.New("replica_supplier_snapshot requires durable sticky ownership")
	}
	if c.ReplicaSupplierSnapshotDelta && !c.ReplicaSupplierSnapshot {
		return nil, errors.New("replica_supplier_snapshot_delta requires replica_supplier_snapshot")
	}
	if c.ReplicaQueryParallelism < 0 || c.ReplicaQueryParallelism > maxReplicaQueryParallelism {
		return nil, fmt.Errorf("replica query parallelism must be between 1 and %d or zero", maxReplicaQueryParallelism)
	}
	if size := c.MotionBatchSize(); size < DefaultDurableMotionBatchSize || size > MaxDurableMotionBatchSize {
		return nil, fmt.Errorf("durable motion batch size must be between %d and %d or zero",
			DefaultDurableMotionBatchSize, MaxDurableMotionBatchSize)
	}
	for _, endpoint := range c.StoreEndpoints {
		if !ValidEndpoint(endpoint) {
			return nil, errors.New("invalid authority store endpoint")
		}
	}
	if c.AdminToken != "" && (c.AdminToken == c.ClientToken || c.AdminToken == c.Secret) {
		return nil, errors.New("mesh admin token must be distinct")
	}
	if c.BalanceInterval < 0 || (c.BalanceLeader != "" && (c.BalanceInterval == 0 || c.AdminToken == "")) ||
		(c.BalanceLeader == "" && c.BalanceInterval > 0) {
		return nil, errors.New("automatic balance requires an interval, designated node and admin token")
	}
	if c.BalanceFailover && (c.BalanceInterval == 0 || c.MemberLeaseTTL == 0) {
		return nil, errors.New("balance_failover requires automatic balance and member leases")
	}
	nodes := make(map[foundation.NodeID]struct{}, len(c.Assignments)+len(c.Standby))
	for _, a := range c.Assignments {
		nodes[a.Node] = struct{}{}
	}
	for _, ready := range c.Standby {
		if ready.Node == "" || ready.Cell == "" {
			return nil, errors.New("invalid standby mesh node")
		}
		if _, exists := nodes[ready.Node]; exists {
			return nil, fmt.Errorf("repeated mesh node %q", ready.Node)
		}
		nodes[ready.Node] = struct{}{}
	}
	if c.BalanceLeader != "" {
		if _, found := nodes[c.BalanceLeader]; !found {
			return nil, errors.New("balance leader must be configured as a mesh node")
		}
	}
	if c.BalancePolicy != nil {
		if err := c.BalancePolicy.Validate(); err != nil {
			return nil, err
		}
	}
	if c.DurableStickyGeometry && !c.DurableStickyOwnership {
		return nil, errors.New("durable_sticky_geometry requires durable_sticky_ownership")
	}
	if c.DurableStickyResize && (!c.DurableStickyGeometry || !c.ScopedWorkIndex) {
		return nil, errors.New("durable_sticky_resize requires durable_sticky_geometry and scoped_work_index")
	}
	if c.DurableStickyBalance && !c.DurableStickyResize {
		return nil, errors.New("durable_sticky_balance requires durable_sticky_resize")
	}
	if c.DurableStickyOwnership {
		if c.BoundaryGhostMargin != 0 || (c.BalanceInterval != 0 && !c.DurableStickyBalance) {
			return nil, errors.New("durable_sticky_ownership requires explicit sticky balance and disallows boundary ghost prefetch")
		}
		if len(c.Standby) != 0 && c.MemberLeaseTTL == 0 {
			return nil, errors.New("durable sticky standby requires member leases")
		}
		for _, standby := range c.Standby {
			if !slices.ContainsFunc(c.Assignments, func(active Assignment) bool { return active.Cell == standby.Cell }) {
				return nil, errors.New("durable sticky standby must share a fixed primary Cell")
			}
		}
	}
	return (Topology{Version: 1, Bounds: c.Bounds, Assignments: c.Assignments, MotionBarriers: c.MotionBarriers,
		StickyOwnership: c.DurableStickyOwnership}).Layout()
}
