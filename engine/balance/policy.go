// Package balance plans topology changes using sampled simulation costs.
package balance

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

var ErrInvalid = errors.New("invalid load policy input")

type Sample struct {
	Position foundation.Vec2
	Cost     float64
}

type Load struct {
	Cell              foundation.CellID
	Zone              string
	LastChanged       time.Time
	TickDuration      time.Duration
	TickLag           time.Duration
	GCPause           time.Duration
	CPU               float64 // CPU usage in cores.
	MemoryBytes       uint64
	Active            uint64
	Real              uint64
	Ghost             uint64
	Observers         uint64
	AOIPairs          uint64
	BytesPerSecond    uint64
	CrossRPCPerSecond uint64
	PendingEvents     uint64
	MailboxBacklog    uint64
	MigrationCost     float64
	Histogram         []Sample
	NeighborTraffic   map[foundation.CellID]float64 // Measured units per second.
}

type Weights struct {
	TickMS         float64 `json:"tick_ms"`
	LagMS          float64 `json:"lag_ms"`
	GCPauseMS      float64 `json:"gc_pause_ms"`
	CPU            float64 `json:"cpu"`
	MemoryMiB      float64 `json:"memory_mib"`
	Active         float64 `json:"active"`
	Real           float64 `json:"real"`
	Ghost          float64 `json:"ghost"`
	Observers      float64 `json:"observers"`
	AOIPairs       float64 `json:"aoi_pairs"`
	ReplicationMiB float64 `json:"replication_mib"`
	CrossRPC       float64 `json:"cross_rpc"`
	Events         float64 `json:"events"`
	Backlog        float64 `json:"backlog"`
	Migration      float64 `json:"migration"`
	Locality       float64 `json:"locality"`
	Zone           float64 `json:"zone"`
}

type Policy struct {
	MinSize    float64       `json:"min_size"`
	MaxCells   int           `json:"max_cells"`
	Cooldown   time.Duration `json:"cooldown"`
	High       float64       `json:"high"`
	Low        float64       `json:"low"`
	Hysteresis float64       `json:"hysteresis"`
	ChunkSize  float64       `json:"chunk_size"` // Optional cut alignment. Zero disables it.
	Weights    Weights       `json:"weights"`
}

func DefaultPolicy() Policy {
	return Policy{
		MinSize: 8, MaxCells: 256, Cooldown: 30 * time.Second,
		High: 1.5, Low: 0.45, Hysteresis: 0.10,
		Weights: Weights{
			TickMS: 0.04, LagMS: 0.05, GCPauseMS: 0.025, CPU: 0.15,
			MemoryMiB: 0.00025, Active: 0.0002, Real: 0.00004, Ghost: 0.00008,
			Observers: 0.0002, AOIPairs: 0.000001, ReplicationMiB: 0.10, CrossRPC: 0.0002,
			Events: 0.0001, Backlog: 0.0005, Migration: 0.05, Locality: 0.001, Zone: 0.05,
		},
	}
}

type Kind string

const (
	Split Kind = "split"
	Merge Kind = "merge"
)

type Plan struct {
	Kind  Kind
	Cell  foundation.CellID // Source of Split, or retained Cell of Merge.
	Other foundation.CellID // New Cell of Split, or removed Cell of Merge.
	Axis  partition.Axis    // Used by Split.
	At    float64           // Used by Split.
	Score float64
}

// SplitTarget identifies a worker eligible to host an inactive Cell. Several
// workers can offer the same Cell, with different transfer costs.
type SplitTarget struct {
	Cell        foundation.CellID
	Node        foundation.NodeID
	Zone        string
	LastChanged time.Time
}

// PlacementPlan pairs a geometric change with the selected split worker.
type PlacementPlan struct {
	Plan
	Target SplitTarget // Only set for a Split.
}

func (p Policy) Validate() error {
	if !finitePositive(p.MinSize) || p.MaxCells < 1 || p.Cooldown < 0 ||
		!finiteNonnegative(p.Low) || !finitePositive(p.High) || p.High <= p.Low ||
		!finiteNonnegative(p.Hysteresis) || p.Hysteresis >= p.High-p.Low ||
		!finiteNonnegative(p.ChunkSize) {
		return fmt.Errorf("%w: thresholds or limits", ErrInvalid)
	}
	w := p.Weights
	for _, weight := range []float64{w.TickMS, w.LagMS, w.GCPauseMS, w.CPU, w.MemoryMiB, w.Active, w.Real,
		w.Ghost, w.Observers, w.AOIPairs, w.ReplicationMiB, w.CrossRPC, w.Events, w.Backlog, w.Migration, w.Locality, w.Zone} {
		if !finiteNonnegative(weight) {
			return fmt.Errorf("%w: weights must be finite and nonnegative", ErrInvalid)
		}
	}
	return nil
}

func (p Policy) Pressure(load Load) (float64, error) {
	if err := p.Validate(); err != nil {
		return 0, err
	}
	return p.pressure(load)
}

func (p Policy) pressure(load Load) (float64, error) {
	if load.TickDuration < 0 || load.TickLag < 0 || load.GCPause < 0 || !finiteNonnegative(load.CPU) {
		return 0, fmt.Errorf("%w: invalid measured costs", ErrInvalid)
	}
	w := p.Weights
	const ms = float64(time.Millisecond)
	const mib = float64(1 << 20)
	pressure := w.TickMS*float64(load.TickDuration)/ms + w.LagMS*float64(load.TickLag)/ms +
		w.GCPauseMS*float64(load.GCPause)/ms + w.CPU*load.CPU +
		w.MemoryMiB*float64(load.MemoryBytes)/mib + w.Active*float64(load.Active) + w.Real*float64(load.Real) +
		w.Ghost*float64(load.Ghost) + w.Observers*float64(load.Observers) + w.AOIPairs*float64(load.AOIPairs) +
		w.ReplicationMiB*float64(load.BytesPerSecond)/mib + w.CrossRPC*float64(load.CrossRPCPerSecond) +
		w.Events*float64(load.PendingEvents) + w.Backlog*float64(load.MailboxBacklog)
	if !finiteNonnegative(pressure) {
		return 0, fmt.Errorf("%w: measured pressure overflow", ErrInvalid)
	}
	return pressure, nil
}

type measured struct {
	Load
	pressure float64
	traffic  float64
}

// Plan selects at most one change. Splits take priority over merges. The caller
// publishes the resulting change against the same topology generation and
// supplies LastChanged on subsequent samples to enforce the cooldown.
func (p Policy) Plan(layout *partition.Fixed, loads []Load, idle []foundation.CellID, now time.Time) (Plan, bool, error) {
	targets := make([]SplitTarget, len(idle))
	for i, cell := range idle {
		targets[i].Cell = cell
	}
	result, ok, err := p.plan(layout, loads, targets, now, planOptions{})
	return result.Plan, ok, err
}

// PlanWithSplitTargets scores every eligible worker for each source Cell.
// Equal split scores keep the existing Cell preference and break ties within
// a Cell by Node ID. Merges do not select a worker.
func (p Policy) PlanWithSplitTargets(layout *partition.Fixed, loads []Load, targets []SplitTarget, now time.Time) (PlacementPlan, bool, error) {
	return p.planWithSplitTargets(layout, loads, targets, now, planOptions{})
}

// PlanWithMeasuredSplitTargets requires positive spatial samples on both
// sides of a split. A merge involving protectedCell retains that Cell.
func (p Policy) PlanWithMeasuredSplitTargets(layout *partition.Fixed, loads []Load, targets []SplitTarget,
	protectedCell foundation.CellID, now time.Time,
) (PlacementPlan, bool, error) {
	return p.planWithSplitTargets(layout, loads, targets, now, planOptions{measuredSplit: true, protectedCell: protectedCell})
}

type planOptions struct {
	measuredSplit bool
	protectedCell foundation.CellID
}

func (p Policy) planWithSplitTargets(layout *partition.Fixed, loads []Load, targets []SplitTarget,
	now time.Time, options planOptions,
) (PlacementPlan, bool, error) {
	nodes := make(map[foundation.NodeID]struct{}, len(targets))
	for _, target := range targets {
		if _, duplicate := nodes[target.Node]; target.Node == "" || duplicate {
			return PlacementPlan{}, false, fmt.Errorf("%w: invalid split target Node ID", ErrInvalid)
		}
		nodes[target.Node] = struct{}{}
	}
	return p.plan(layout, loads, slices.Clone(targets), now, options)
}

func (p Policy) plan(layout *partition.Fixed, loads []Load, targets []SplitTarget,
	now time.Time, options planOptions,
) (PlacementPlan, bool, error) {
	if err := p.Validate(); err != nil {
		return PlacementPlan{}, false, err
	}
	if layout == nil || now.IsZero() {
		return PlacementPlan{}, false, fmt.Errorf("%w: layout and planning time are required", ErrInvalid)
	}
	measurements, err := p.measure(layout, loads)
	if err != nil {
		return PlacementPlan{}, false, err
	}
	slices.SortFunc(targets, func(a, b SplitTarget) int {
		if order := cmp.Compare(a.Cell, b.Cell); order != 0 {
			return order
		}
		return cmp.Compare(a.Node, b.Node)
	})
	for i, target := range targets {
		if target.Cell == "" || (i > 0 && target.Cell == targets[i-1].Cell && target.Node == targets[i-1].Node) {
			return PlacementPlan{}, false, fmt.Errorf("%w: invalid idle Cell ID", ErrInvalid)
		}
		if target.Node == "" {
			// Legacy Plan supplies the idle Cell's metadata as a measurement.
			sample := measurements[target.Cell]
			targets[i].Zone, targets[i].LastChanged = sample.Zone, sample.LastChanged
		}
	}
	cells := layout.Cells()
	if len(cells) == 0 {
		return PlacementPlan{}, false, fmt.Errorf("%w: empty layout", ErrInvalid)
	}
	var result PlacementPlan
	if len(targets) != 0 && len(cells) < p.MaxCells {
		result = p.planSplit(layout, cells, measurements, targets, now, options.measuredSplit)
	}
	if result.Kind == "" {
		result.Plan = p.planMerge(cells, measurements, now, options.protectedCell)
	}
	return result, result.Kind != "", nil
}

func (p Policy) measure(layout *partition.Fixed, loads []Load) (map[foundation.CellID]measured, error) {
	result := make(map[foundation.CellID]measured, len(loads))
	for _, load := range loads {
		if _, duplicate := result[load.Cell]; duplicate || load.Cell == "" || !finiteNonnegative(load.MigrationCost) {
			return nil, fmt.Errorf("%w: Cell measurement or migration cost", ErrInvalid)
		}
		pressure, err := p.pressure(load)
		if err != nil {
			return nil, err
		}
		if bounds, active := layout.BoundsOf(load.Cell); active {
			var total float64
			for _, sample := range load.Histogram {
				if !bounds.Owns(sample.Position) || !finiteNonnegative(sample.Cost) {
					return nil, fmt.Errorf("%w: spatial sample outside measured Cell", ErrInvalid)
				}
				total += sample.Cost
			}
			if !finiteNonnegative(total) {
				return nil, fmt.Errorf("%w: spatial sample cost overflow", ErrInvalid)
			}
		}
		neighbors := make([]foundation.CellID, 0, len(load.NeighborTraffic))
		for id, cost := range load.NeighborTraffic {
			if id == "" || id == load.Cell || !finiteNonnegative(cost) {
				return nil, fmt.Errorf("%w: traffic cost", ErrInvalid)
			}
			neighbors = append(neighbors, id)
		}
		slices.Sort(neighbors)
		var traffic float64
		for _, id := range neighbors {
			traffic += load.NeighborTraffic[id]
		}
		if !finiteNonnegative(traffic) {
			return nil, fmt.Errorf("%w: traffic cost overflow", ErrInvalid)
		}
		result[load.Cell] = measured{Load: load, pressure: pressure, traffic: traffic}
	}
	return result, nil
}

func (p Policy) cool(lastChanged, now time.Time) bool {
	return lastChanged.IsZero() || (!now.Before(lastChanged) && now.Sub(lastChanged) >= p.Cooldown)
}

func (p Policy) transferCost(source measured, targetZone string) float64 {
	penalty := p.Weights.Migration*source.MigrationCost + p.Weights.Locality*source.traffic
	if source.Zone != "" && targetZone != "" && source.Zone != targetZone {
		penalty += p.Weights.Zone
	}
	return penalty
}

func (p Policy) planMerge(cells []partition.Cell, loads map[foundation.CellID]measured,
	now time.Time, protectedCell foundation.CellID,
) Plan {
	var best Plan
	for _, keep := range cells {
		left, ok := loads[keep.ID]
		if !ok || left.pressure > p.Low || !p.cool(left.LastChanged, now) {
			continue
		}
		for _, remove := range cells {
			if keep.ID == remove.ID || remove.ID == protectedCell || !partition.Mergeable(keep.Bounds, remove.Bounds) {
				continue
			}
			right, ok := loads[remove.ID]
			if !ok || right.pressure > p.Low || !p.cool(right.LastChanged, now) ||
				left.pressure+right.pressure > p.High-p.Hysteresis {
				continue
			}
			width := max(keep.Bounds.Max.X, remove.Bounds.Max.X) - min(keep.Bounds.Min.X, remove.Bounds.Min.X)
			height := max(keep.Bounds.Max.Y, remove.Bounds.Max.Y) - min(keep.Bounds.Min.Y, remove.Bounds.Min.Y)
			if width < p.MinSize || height < p.MinSize {
				continue
			}
			savedTraffic := left.NeighborTraffic[remove.ID] + right.NeighborTraffic[keep.ID]
			score := (p.Low - left.pressure) + (p.Low - right.pressure) +
				p.Weights.Locality*savedTraffic - p.transferCost(right, left.Zone)
			if finitePositive(score) && score >= p.Hysteresis && score > best.Score {
				best = Plan{Kind: Merge, Cell: keep.ID, Other: remove.ID, Score: score}
			}
		}
	}
	return best
}

func finiteNonnegative(value float64) bool {
	return value >= 0 && !math.IsInf(value, 0)
}

func finitePositive(value float64) bool {
	return value > 0 && !math.IsInf(value, 0)
}

type sampleCost struct {
	at   float64
	cost float64
}

func orderSamples(samples []Sample, axis partition.Axis) []sampleCost {
	ordered := make([]sampleCost, 0, len(samples))
	for _, sample := range samples {
		if sample.Cost > 0 {
			at := sample.Position.X
			if axis == partition.AxisY {
				at = sample.Position.Y
			}
			ordered = append(ordered, sampleCost{at: at, cost: sample.Cost})
		}
	}
	slices.SortFunc(ordered, func(a, b sampleCost) int {
		if order := cmp.Compare(a.at, b.at); order != 0 {
			return order
		}
		return cmp.Compare(a.cost, b.cost)
	})
	return ordered
}
