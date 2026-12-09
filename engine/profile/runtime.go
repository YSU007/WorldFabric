// Package profile defines shared runtime contracts for game policies.
package profile

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/simulation"
)

// Runtime provides profiles with commands and public views independently of
// the placement of their authoritative entities. View and Query return detached
// public state that callers may retain. Query returns one view per matching ID.
type Runtime interface {
	Spawn(context.Context, entity.Spec) (foundation.EntityID, error)
	Apply(context.Context, string, entity.Command) error
	View(context.Context, foundation.EntityID) (entity.View, error)
	Query(context.Context, interest.Region) ([]entity.View, error)
	Schedule(context.Context, string, time.Time, entity.Command) error
	Advance(context.Context) error
}

// SetupSpawnRuntime permits a trusted setup client to create ordered,
// stationary entities at the expected sequence and wait for projection.
type SetupSpawnRuntime interface {
	PrepareSetupSpawn(ctx context.Context, run string, players, total int) (uint64, error)
	SpawnSetupBatch(ctx context.Context, run string, clusterID uint64, after foundation.EntityID, specs []entity.Spec) (foundation.EntityID, int64, error)
	WaitSetupProjection(ctx context.Context, run string, clusterID uint64, revision int64) error
}

// SnapshotRuntime optionally reads a complete, detached shared view. Remote
// implementations can use a bounded paged response for large regions.
type SnapshotRuntime interface {
	QuerySnapshot(context.Context, interest.Region) ([]entity.View, error)
}

// Observer belongs to one trusted session. The runtime may keep an opaque
// routing hint here. The session serializes updates and release.
type Observer struct {
	ID           string
	Serial       uint64
	Route        string
	MeasureReads bool
	LastRead     ObserverReadDiagnostics
}

// ObserverReadDiagnostics describes the accepted Worker candidate read before
// profile visibility and entity limits are applied. A zero payload is absent.
type ObserverReadDiagnostics struct {
	// Worker served the accepted candidate request for this projection.
	Worker                foundation.NodeID
	BoundaryContributions uint32
	BoundaryCandidates    uint32
	CandidatePayloadBytes uint32
	ReplicaResponseBytes  uint64
	ReplicaBytesMeasured  bool
	// BoundaryMembers is nil when exact attribution is unavailable.
	BoundaryMembers []foundation.EntityID
}

// ObservationRuntime optionally retains a remote region for a session.
type ObservationRuntime interface {
	QueryObserved(context.Context, *Observer, interest.Region) ([]entity.View, error)
	ReleaseObservation(context.Context, *Observer)
}

// GuardedVelocityRuntime can evaluate a trusted profile's component
// condition and velocity update from the same authoritative record. A false
// return with no error means the profile should use its regular input path.
type GuardedVelocityRuntime interface {
	ApplyGuardedVelocity(context.Context, string, entity.Command, entity.PublicUintCondition) (bool, error)
}

var ErrCandidateQueryUnsupported = errors.New("profile runtime does not support candidate queries")

// MaxCandidateRegions bounds an observation without spilling an oversized
// region list into the normal replication protocol.
const MaxCandidateRegions = 256

// CandidateRuntime optionally reads the union of the stored-position regions
// and every entity of globalKind on one observation. The result is a
// conservative candidate set. Profiles must apply their own projected
// position, authorization and visibility rules before returning it to clients.
type CandidateRuntime interface {
	QueryCandidates(ctx context.Context, regions []foundation.Bounds, globalKind string) ([]entity.View, error)
}

// ChunkCandidateRuntime optionally uses a bounded coarse coverage for large
// batches. Implementations return the covered stored positions and globalKind.
type ChunkCandidateRuntime interface {
	QueryChunkCandidates(ctx context.Context, bounds foundation.Bounds, coverage *interest.ChunkCoverage, globalKind string) ([]entity.View, error)
}

// ObservedCandidateRuntime optionally retains the conservative candidate
// selection of a trusted, serialized observer. Authorization and trajectory
// projection still belong to the caller.
type ObservedCandidateRuntime interface {
	QueryObservedCandidates(context.Context, *Observer, []foundation.Bounds, string) ([]entity.View, error)
	QueryObservedChunkCandidates(context.Context, *Observer, foundation.Bounds, *interest.ChunkCoverage, string) ([]entity.View, error)
	ReleaseObservation(context.Context, *Observer)
}

// SystemRuntime gives a trusted controller the authoritative revision and
// a conditional, receipt-free velocity update.
type SystemRuntime interface {
	SystemView(context.Context, foundation.EntityID) (entity.View, foundation.Version, error)
	ApplySystem(context.Context, entity.Command) error
}

// PlanRuntime supports atomic component patch and grouped timer replacement.
type PlanRuntime interface {
	Runtime
	SubmitPlan(context.Context, simulation.Plan) error
}
