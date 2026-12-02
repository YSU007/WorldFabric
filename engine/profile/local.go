package profile

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

const (
	DefaultReceiptLimit = 65_536
	maxOperationIDBytes = 128
)

type localOptions struct {
	receiptLimit int
}

type LocalOption func(*localOptions)

// WithReceiptLimit caps accepted Apply, Schedule and SubmitPlan IDs for a
// Local's lifetime. Accepted IDs remain replayable after the cap is hit.
func WithReceiptLimit(max int) LocalOption {
	return func(options *localOptions) {
		options.receiptLimit = max
	}
}

type commandScope uint8

const (
	applyScope commandScope = iota + 1
	scheduleScope
	planScope
)

type receiptKey struct {
	target foundation.EntityID
	scope  commandScope
	id     string
}

// Local adapts an in-process Space. Keep one Local per Space and route profile
// mutations through it to share its in-memory admission receipts.
type Local struct {
	space *world.Space
	start time.Time
	limit int

	mu       sync.Mutex
	receipts map[receiptKey][sha256.Size]byte
}

var (
	_ PlanRuntime           = (*Local)(nil)
	_ CandidateRuntime      = (*Local)(nil)
	_ ChunkCandidateRuntime = (*Local)(nil)
)

// NewLocal maps start to the Space's logical zero time.
func NewLocal(space *world.Space, start time.Time, options ...LocalOption) (*Local, error) {
	if space == nil {
		return nil, fmt.Errorf("%w: a Space is required", ErrInput)
	}
	config := localOptions{receiptLimit: DefaultReceiptLimit}
	for _, option := range options {
		if option == nil {
			return nil, fmt.Errorf("%w: nil runtime option", ErrInput)
		}
		option(&config)
	}
	if config.receiptLimit < 1 {
		return nil, fmt.Errorf("%w: receipt limit must be positive", ErrInput)
	}
	return &Local{
		space: space, start: start.UTC(), limit: config.receiptLimit,
		receipts: make(map[receiptKey][sha256.Size]byte),
	}, nil
}

func (r *Local) Spawn(ctx context.Context, spec entity.Spec) (foundation.EntityID, error) {
	return r.space.Spawn(ctx, spec)
}

func (r *Local) Apply(ctx context.Context, id string, command entity.Command) error {
	return r.accept(ctx, id, applyScope, time.Time{}, command, func() error {
		return r.space.Apply(ctx, command)
	})
}

func (r *Local) View(ctx context.Context, id foundation.EntityID) (entity.View, error) {
	view, _, err := r.SystemView(ctx, id)
	return view, err
}

func (r *Local) ApplySystem(ctx context.Context, command entity.Command) error {
	if command.Kind != entity.SetVelocity || command.ExpectedVersion == 0 {
		return entity.ErrInvalid
	}
	return r.space.Apply(ctx, command)
}

func (r *Local) SystemView(ctx context.Context, id foundation.EntityID) (entity.View, foundation.Version, error) {
	if err := ctx.Err(); err != nil {
		return entity.View{}, 0, err
	}
	snapshot, ok := r.space.Snapshot(id)
	if err := ctx.Err(); err != nil {
		return entity.View{}, 0, err
	}
	if !ok {
		return entity.View{}, 0, entity.ErrNotFound
	}
	// Snapshot already owns independent component bytes. Publish only the
	// public fields and transfer those byte slices to the view.
	view := entity.View{ID: snapshot.ID, Kind: snapshot.Kind, Position: snapshot.Position, Version: snapshot.ViewVersion}
	for key, component := range snapshot.Components {
		if component.Public {
			if view.Components == nil {
				view.Components = make(map[string][]byte)
			}
			view.Components[key] = component.Data
		}
	}
	if err := ctx.Err(); err != nil {
		return entity.View{}, 0, err
	}
	return view, snapshot.Version, nil
}

func (r *Local) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	return r.queryCandidates(ctx, region, "")
}

func (r *Local) QueryCandidates(ctx context.Context, regions []foundation.Bounds, globalKind string) ([]entity.View, error) {
	if len(regions) == 0 || len(regions) > MaxCandidateRegions {
		return nil, interest.ErrRegion
	}
	region, err := interest.Rectangles(regions...)
	if err != nil {
		return nil, err
	}
	return r.queryCandidates(ctx, region, globalKind)
}

func (r *Local) QueryChunkCandidates(ctx context.Context, bounds foundation.Bounds,
	coverage *interest.ChunkCoverage, globalKind string,
) ([]entity.View, error) {
	region, err := interest.ChunkMask(bounds, coverage)
	if err != nil {
		return nil, err
	}
	return r.queryCandidates(ctx, region, globalKind)
}

func (r *Local) queryCandidates(ctx context.Context, region interest.Region, globalKind string) ([]entity.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	views, err := r.space.QueryCandidates(region, globalKind)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return views, nil
}

// Schedule admits a command into the Space's bounded event queue. Replaying an
// admitted ID does not enqueue it again, even after the event has executed.
func (r *Local) Schedule(ctx context.Context, id string, at time.Time, command entity.Command) error {
	return r.accept(ctx, id, scheduleScope, at, command, func() error {
		delta := at.Sub(r.start)
		if delta <= 0 || !r.start.Add(delta).Equal(at) {
			return simulation.ErrDeadline
		}
		_, err := r.space.Schedule(ctx, foundation.SimTime(delta), command)
		return err
	})
}

// SubmitPlan applies the initial command and replaces its timer group once.
// Replaying a successful plan leaves any subsequent group replacement intact.
func (r *Local) SubmitPlan(ctx context.Context, plan simulation.Plan) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(plan.ID) > simulation.MaxPlanIDBytes || len(plan.Group) > simulation.MaxPlanGroupBytes ||
		len(plan.Timers) > simulation.MaxPlanTimers {
		return simulation.ErrPlan
	}
	key := receiptKey{target: plan.Command.Target, scope: planScope, id: plan.ID}
	return r.admit(ctx, key, planFingerprint(plan), plan.Validate, func() error {
		return r.space.ApplyPlan(ctx, r.start, plan)
	})
}

// Advance processes one authoritative boundary. A returned event or motion
// error reports an individual failure after the clock has already advanced.
func (r *Local) Advance(ctx context.Context) error {
	result, err := r.space.Step(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, motion := range result.MotionErrors {
		failures = append(failures, fmt.Errorf("tick %d motion for entity %d: %w", result.Tick, motion.Target, motion.Err))
	}
	for _, event := range result.Events {
		if event.Err != nil {
			failures = append(failures, fmt.Errorf("tick %d event %d for entity %d: %w", result.Tick, event.ID, event.Target, event.Err))
		}
	}
	return errors.Join(failures...)
}

func (r *Local) accept(ctx context.Context, id string, scope commandScope, at time.Time, command entity.Command, execute func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" || len(id) > maxOperationIDBytes {
		return fmt.Errorf("%w: command ID must contain 1 to %d bytes", ErrInput, maxOperationIDBytes)
	}
	key := receiptKey{target: command.Target, scope: scope, id: id}
	return r.admit(ctx, key, commandFingerprint(at, command), command.Validate, execute)
}

func (r *Local) admit(ctx context.Context, key receiptKey, digest [sha256.Size]byte, validate, execute func() error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if previous, seen := r.receipts[key]; seen {
		if previous != digest {
			return ErrConflict
		}
		return nil
	}
	if err := validate(); err != nil {
		return err
	}
	if len(r.receipts) >= r.limit {
		return ErrCapacity
	}
	if err := execute(); err != nil {
		return err
	}
	key.id = strings.Clone(key.id)
	r.receipts[key] = digest
	return nil
}

// The receipt identity binds the operation scope and target. A bounded digest
// covers the remaining fields, including optimistic version preconditions.
func commandFingerprint(at time.Time, command entity.Command) [sha256.Size]byte {
	h := sha256.New()
	fields := [...]uint64{
		uint64(at.Unix()), uint64(at.Nanosecond()), uint64(command.Target), uint64(command.Kind), uint64(command.ExpectedVersion), uint64(command.ExpectedViewVersion),
		math.Float64bits(command.Vector.X), math.Float64bits(command.Vector.Y), uint64(len(command.Key)),
	}
	var number [8]byte
	for _, field := range fields {
		binary.LittleEndian.PutUint64(number[:], field)
		_, _ = h.Write(number[:])
	}
	var visibility [1]byte
	if command.Component.Public {
		visibility[0] = 1
	}
	_, _ = h.Write(visibility[:])
	_, _ = h.Write([]byte(command.Key))
	_, _ = h.Write(command.Component.Data)
	var digest [sha256.Size]byte
	h.Sum(digest[:0])
	return digest
}

func planFingerprint(plan simulation.Plan) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write([]byte{byte(len(plan.Group)), byte(len(plan.Timers))})
	_, _ = h.Write([]byte(plan.Group))
	initial := commandFingerprint(time.Time{}, plan.Command)
	_, _ = h.Write(initial[:])
	for _, timer := range plan.Timers {
		digest := commandFingerprint(timer.At, timer.Command)
		_, _ = h.Write(digest[:])
	}
	var digest [sha256.Size]byte
	h.Sum(digest[:0])
	return digest
}
