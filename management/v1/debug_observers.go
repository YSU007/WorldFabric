package v1

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	DebugObserversQuery           = "debug-observers"
	DebugObserversPath            = Prefix + "/observers/debug"
	DebugObserverComparisonQuery  = "debug-observer-comparison"
	DebugObserverPeriodicQuery    = "debug-observer-periodic"
	DebugObserverTargetQuery      = "debug-observer-target"
	DebugObserverDensityQuery     = "debug-observer-density"
	MaxDebugObserverComparison    = 4
	MaxDebugObserverDensity       = 32
	DebugObserversOpenMetric      = "observers.debug.open"
	DebugObserverUpdatesMetric    = "observers.debug.configuration.updates"
	DebugObserverRejectionsMetric = "observers.debug.configuration.rejections"
)

type DebugObserverQuery struct {
	World foundation.WorldID
	Space foundation.SpaceID
	// Observer is zero for the ID list.
	Observer uint64
	// Target filters the ID list to observers anchored to this entity.
	Target foundation.EntityID
	// Compare requests retained samples from two to four distinct observers.
	Compare []uint64
	Density bool
	Region  *foundation.Bounds
}

func (q DebugObserverQuery) Validate() error {
	if q.Region != nil && (!q.Density || !validTileBounds(*q.Region)) {
		return ErrBadQuery
	}
	if q.Density && (q.Target != 0 || q.Observer != 0 || len(q.Compare) != 0) {
		return ErrBadQuery
	}
	if q.Target != 0 && (q.Observer != 0 || len(q.Compare) != 0) {
		return ErrBadQuery
	}
	if len(q.Compare) == 0 {
		return nil
	}
	if q.Observer != 0 || len(q.Compare) < 2 || len(q.Compare) > MaxDebugObserverComparison {
		return ErrBadQuery
	}
	seen := make(map[uint64]struct{}, len(q.Compare))
	for _, id := range q.Compare {
		if _, duplicate := seen[id]; id == 0 || duplicate {
			return ErrBadQuery
		}
		seen[id] = struct{}{}
	}
	return nil
}

type DebugObserverConfiguration struct {
	Shape            string          `json:"shape"`
	Radius           float64         `json:"radius,omitempty"`
	Width            float64         `json:"width,omitempty"`
	Height           float64         `json:"height,omitempty"`
	Hysteresis       float64         `json:"hysteresis"`
	Offset           foundation.Vec2 `json:"offset"`
	MaxEntities      int             `json:"maxEntities"`
	Enabled          bool            `json:"enabled"`
	UpdateIntervalMS int             `json:"updateIntervalMs,omitempty"`
}

type DebugObserver struct {
	ID             uint64                     `json:"id,string"`
	Revision       uint64                     `json:"revision,string"`
	Target         foundation.EntityID        `json:"target,string,omitempty"`
	AnchorPosition foundation.Vec2            `json:"anchorPosition"`
	Center         foundation.Vec2            `json:"center"`
	Defaults       DebugObserverConfiguration `json:"defaults"`
	Effective      DebugObserverConfiguration `json:"effective"`
	Overridden     bool                       `json:"overridden"`
	Membership     []string                   `json:"membership"`
	LeaseExpiresAt time.Time                  `json:"leaseExpiresAt,omitempty"`
	SampledAt      time.Time                  `json:"sampledAt"`
	Diagnostics    *DebugObserverDiagnostics  `json:"diagnostics,omitempty"`
	Sampling       *DebugObserverSampling     `json:"sampling,omitempty"`
}

func (o DebugObserver) MarshalJSON() ([]byte, error) {
	type fields DebugObserver
	return json.Marshal(struct {
		fields
		LeaseExpiresAt *time.Time `json:"leaseExpiresAt,omitempty"`
	}{fields(o), optionalObserverTime(o.LeaseExpiresAt)})
}

// Omit unavailable times on all supported Go versions.
func optionalObserverTime(stamp time.Time) *time.Time {
	if stamp.IsZero() {
		return nil
	}
	return &stamp
}

// DebugObserverSampling describes the last periodic attempt without advancing
// the timestamp or membership of the last successful Runtime sample.
type DebugObserverSampling struct {
	LastAttemptAt time.Time `json:"lastAttemptAt,omitempty"`
	Status        string    `json:"status"`
}

func (s DebugObserverSampling) MarshalJSON() ([]byte, error) {
	type fields DebugObserverSampling
	return json.Marshal(struct {
		fields
		LastAttemptAt *time.Time `json:"lastAttemptAt,omitempty"`
	}{fields(s), optionalObserverTime(s.LastAttemptAt)})
}

const (
	DebugSamplingScheduled   = "scheduled"
	DebugSamplingSucceeded   = "succeeded"
	DebugSamplingTimedOut    = "timed_out"
	DebugSamplingUnavailable = "unavailable"
)

type DebugObserverDiagnostics struct {
	MembershipReconciliationNs int64                  `json:"membershipReconciliationNs,string,omitempty"`
	SamplingDurationNs         int64                  `json:"samplingDurationNs,string"`
	MembershipWindow           *DebugMembershipWindow `json:"membershipWindow,omitempty"`
	MemberSource               string                 `json:"memberSource"`
}

type DebugMembershipWindow struct {
	From    time.Time `json:"from"`
	To      time.Time `json:"to"`
	Entered int       `json:"entered"`
	Left    int       `json:"left"`
}

type DebugObserverComparison struct {
	Consistency    string                       `json:"consistency"`
	OldestSampleAt time.Time                    `json:"oldestSampleAt"`
	NewestSampleAt time.Time                    `json:"newestSampleAt"`
	SharedMembers  []string                     `json:"sharedMembers"`
	Rows           []DebugObserverComparisonRow `json:"rows"`
}

const DebugObserverRetainedSamples = "retained-observer-samples"
const DebugObserverLogicalEntities = "logical-entity-index"
const DebugObserverMeshPublicEntities = "mesh-public-runtime-query"

type DebugObserverComparisonRow struct {
	Observer   *DebugObserver `json:"observer"`
	Difference []string       `json:"difference"`
}

type DebugObserverCellDensity struct {
	Cell  foundation.CellID `json:"cellId"`
	Count uint64            `json:"count,string"`
}

type ObserverDensityRegion struct {
	Bounds  foundation.Bounds `json:"bounds"`
	Outside uint64            `json:"outside,string"`
}

type DebugObserverDensity struct {
	TopologyVersion uint64                     `json:"topologyVersion,string"`
	SampledAt       time.Time                  `json:"sampledAt"`
	OldestSampleAt  time.Time                  `json:"oldestSampleAt,omitempty"`
	NewestSampleAt  time.Time                  `json:"newestSampleAt,omitempty"`
	Total           uint64                     `json:"total,string"`
	Unassigned      uint64                     `json:"unassigned,string"`
	Cells           []DebugObserverCellDensity `json:"cells"`
	Region          *ObserverDensityRegion     `json:"region,omitempty"`
}

func (d DebugObserverDensity) MarshalJSON() ([]byte, error) {
	type fields DebugObserverDensity
	return json.Marshal(struct {
		fields
		OldestSampleAt *time.Time `json:"oldestSampleAt,omitempty"`
		NewestSampleAt *time.Time `json:"newestSampleAt,omitempty"`
	}{fields(d), optionalObserverTime(d.OldestSampleAt), optionalObserverTime(d.NewestSampleAt)})
}

func (sample *DebugObserverDensity) Valid() bool {
	return sample.valid(MaxDebugObserverDensity)
}

func (sample *DebugObserverDensity) valid(limit uint64) bool {
	if sample == nil || sample.TopologyVersion == 0 || sample.SampledAt.IsZero() ||
		len(sample.Cells) == 0 || len(sample.Cells) > MaxWorldPopulationCells || sample.Total > limit || sample.Unassigned > sample.Total {
		return false
	}
	if sample.Region != nil && (!validTileBounds(sample.Region.Bounds) || sample.Region.Outside > limit-sample.Total) {
		return false
	}
	if sample.Total > 0 && (sample.OldestSampleAt.IsZero() || sample.NewestSampleAt.Before(sample.OldestSampleAt) ||
		sample.NewestSampleAt.After(sample.SampledAt)) {
		return false
	}
	left := sample.Total - sample.Unassigned
	var previous foundation.CellID
	for _, cell := range sample.Cells {
		if cell.Cell <= previous || !validWorldCellID(cell.Cell) || cell.Count > left {
			return false
		}
		previous = cell.Cell
		left -= cell.Count
	}
	return left == 0
}

type DebugObserverResult struct {
	InstanceID string                   `json:"instanceId"`
	WorldID    foundation.WorldID       `json:"worldId"`
	SpaceID    foundation.SpaceID       `json:"spaceId"`
	IDs        []string                 `json:"ids"`
	Target     foundation.EntityID      `json:"target,string,omitempty"`
	Observer   *DebugObserver           `json:"observer,omitempty"`
	Comparison *DebugObserverComparison `json:"comparison,omitempty"`
	Density    *DebugObserverDensity    `json:"density,omitempty"`
}

type DebugObserverReader interface {
	DebugObservers(context.Context, DebugObserverQuery) (DebugObserverResult, error)
}

func DebugObserversHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		world, space, err := ParseScope(values)
		if err != nil {
			WriteError(w, err)
			return
		}
		q := DebugObserverQuery{World: world, Space: space}
		if flags, ok := values["density"]; ok {
			if len(flags) != 1 || flags[0] != "true" {
				WriteError(w, ErrBadQuery)
				return
			}
			q.Density = true
		}
		q.Region, err = parseObserverDensityBounds(values)
		if err != nil {
			WriteError(w, err)
			return
		}
		if ids, ok := values["observer"]; ok {
			if len(ids) != 1 || len(ids[0]) > 20 {
				WriteError(w, ErrBadQuery)
				return
			}
			q.Observer, err = strconv.ParseUint(ids[0], 10, 64)
			if err != nil || q.Observer == 0 {
				WriteError(w, ErrBadQuery)
				return
			}
		}
		if ids, ok := values["target"]; ok {
			if len(ids) != 1 || len(ids[0]) > 20 {
				WriteError(w, ErrBadQuery)
				return
			}
			id, err := strconv.ParseUint(ids[0], 10, 64)
			if err != nil || id == 0 || strconv.FormatUint(id, 10) != ids[0] {
				WriteError(w, ErrBadQuery)
				return
			}
			q.Target = foundation.EntityID(id)
		}
		if ids, ok := values["compare"]; ok {
			if len(ids) < 2 || len(ids) > MaxDebugObserverComparison {
				WriteError(w, ErrBadQuery)
				return
			}
			q.Compare = make([]uint64, 0, len(ids))
			for _, id := range ids {
				value, err := strconv.ParseUint(id, 10, 64)
				if len(id) > 20 || err != nil || strconv.FormatUint(value, 10) != id {
					WriteError(w, ErrBadQuery)
					return
				}
				q.Compare = append(q.Compare, value)
			}
		}
		if err := q.Validate(); err != nil {
			WriteError(w, err)
			return
		}
		source, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := source.(DebugObserverReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		result, err := reader.DebugObservers(r.Context(), q)
		if err == nil && q.Region != nil && !result.Matches(q, "") {
			err = ErrUnavailable
		}
		reply(w, result, err)
	}
}

func (c *Client) DebugObservers(ctx context.Context, q DebugObserverQuery) (DebugObserverResult, error) {
	if err := q.Validate(); err != nil {
		return DebugObserverResult{}, err
	}
	values := scope(q.World, q.Space)
	if _, _, err := ParseScope(values); err != nil {
		return DebugObserverResult{}, err
	}
	if q.Observer != 0 {
		values.Set("observer", strconv.FormatUint(q.Observer, 10))
	}
	if q.Target != 0 {
		values.Set("target", strconv.FormatUint(uint64(q.Target), 10))
	}
	for _, id := range q.Compare {
		values.Add("compare", strconv.FormatUint(id, 10))
	}
	if q.Density {
		values.Set("density", "true")
		appendObserverDensityBounds(values, q.Region)
	}
	var result DebugObserverResult
	if err := c.get(ctx, "/observers/debug", values, &result); err != nil {
		return DebugObserverResult{}, err
	}
	if !result.Matches(q, c.instance) {
		return DebugObserverResult{}, ErrUnavailable
	}
	return result, nil
}

func (r DebugObserverResult) Matches(q DebugObserverQuery, instance string) bool {
	if r.InstanceID == "" || instance != "" && instance != r.InstanceID || r.WorldID != q.World || r.SpaceID != q.Space || r.Target != q.Target {
		return false
	}
	if q.Density {
		return r.Observer == nil && r.IDs == nil && r.Comparison == nil && r.Density.Valid() && r.Density.matchesRegion(q.Region)
	}
	if r.Density != nil {
		return false
	}
	if len(q.Compare) == 0 {
		if r.Comparison != nil {
			return false
		}
		if q.Observer == 0 {
			return r.Observer == nil && r.IDs != nil
		}
		return r.Observer != nil && r.Observer.ID == q.Observer
	}
	comparison := r.Comparison
	if r.Observer != nil || r.IDs != nil || comparison == nil || comparison.Consistency != DebugObserverRetainedSamples ||
		len(comparison.Rows) != len(q.Compare) || comparison.OldestSampleAt.IsZero() ||
		comparison.NewestSampleAt.Before(comparison.OldestSampleAt) {
		return false
	}
	for index, row := range comparison.Rows {
		if row.Observer == nil || row.Observer.ID != q.Compare[index] ||
			row.Observer.SampledAt.Before(comparison.OldestSampleAt) || row.Observer.SampledAt.After(comparison.NewestSampleAt) {
			return false
		}
	}
	return true
}
