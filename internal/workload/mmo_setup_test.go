package workload

import (
	"context"
	"errors"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

type setupRuntimeRecorder struct {
	profile.PlanRuntime
	spawns     []entity.Spec
	admissions []foundation.EntityID
	batchSizes []int
	revision   int64
	barrier    int64
}

func (r *setupRuntimeRecorder) PrepareSetupSpawn(_ context.Context, run string, players, total int) (uint64, error) {
	if len(r.spawns) != 0 {
		return 0, errors.New("setup already wrote rows")
	}
	if run == "" || players != 7 || total != 60 {
		return 0, errors.New("unexpected setup reservation")
	}
	return 7, nil
}

func (r *setupRuntimeRecorder) Spawn(_ context.Context, spec entity.Spec) (foundation.EntityID, error) {
	r.spawns = append(r.spawns, spec)
	return foundation.EntityID(len(r.spawns)), nil
}

func (r *setupRuntimeRecorder) SpawnPlayer(ctx context.Context, spec entity.Spec) (foundation.EntityID, error) {
	id, err := r.Spawn(ctx, spec)
	r.admissions = append(r.admissions, id)
	return id, err
}

func (r *setupRuntimeRecorder) SpawnSetupBatch(_ context.Context, run string, cluster uint64, after foundation.EntityID, specs []entity.Spec) (foundation.EntityID, int64, error) {
	if run == "" || cluster != 7 || int(after) != len(r.spawns) {
		return 0, 0, errors.New("unexpected setup ID sequence")
	}
	r.batchSizes = append(r.batchSizes, len(specs))
	r.spawns = append(r.spawns, specs...)
	r.revision++
	return foundation.EntityID(len(r.spawns)), r.revision, nil
}

func (r *setupRuntimeRecorder) WaitSetupProjection(_ context.Context, run string, cluster uint64, target int64) error {
	if run == "" || cluster != 7 || target <= 0 || target != r.revision {
		return errors.New("projection barrier did not cover the last batch")
	}
	r.barrier = target
	return nil
}

func TestMMOSetupBatchPreservesSerialPopulationAndRandomStream(t *testing.T) {
	const players, movers = 7, 5
	base := Config{
		Scenario: "mmo", Entities: players + 2*mesh.MaxSetupSpawnRows + 5, Observers: players, Movers: movers,
		Cells: 2, Size: 64, TickHz: 20,
	}
	for _, distribution := range []string{"uniform", "walk", "cross", "cross-all", "hotspot"} {
		t.Run(distribution, func(t *testing.T) {
			base.Distribution = distribution
			base.BalancedCrossing = distribution == "cross-all"
			config, err := base.prepare()
			if err != nil {
				t.Fatal(err)
			}
			seed := func(batched bool) (*mmoScenario, *setupRuntimeRecorder) {
				t.Helper()
				config.MMOSetupSpawnBatch = batched
				recorder := &setupRuntimeRecorder{}
				env := &environment{config: config, runtime: recorder, random: rand.New(rand.NewSource(42)), report: &Report{}}
				s, err := newMMO(env, nil)
				if err != nil {
					t.Fatal(err)
				}
				if err := s.seed(context.Background()); err != nil {
					t.Fatal(err)
				}
				return s, recorder
			}
			serial, serialRuntime := seed(false)
			batched, batchRuntime := seed(true)
			if !reflect.DeepEqual(serialRuntime.spawns, batchRuntime.spawns) ||
				!slices.Equal(serialRuntime.admissions, batchRuntime.admissions) ||
				!slices.Equal(serial.players, batched.players) ||
				!slices.Equal(serial.moverIDs, batched.moverIDs) ||
				serial.report.Spawned != batched.report.Spawned || batched.report.Spawned != config.Entities ||
				serial.random.Uint64() != batched.random.Uint64() {
				t.Fatal("batched setup changed ordered specs, player affinity, counts or RNG progression")
			}
			if !slices.Equal(batchRuntime.batchSizes, []int{mesh.MaxSetupSpawnRows, mesh.MaxSetupSpawnRows, 5}) ||
				batchRuntime.barrier != 3 || batched.report.MMOSetupProjectionRevision != 3 {
				t.Fatalf("unexpected setup batches or barrier: %v %d", batchRuntime.batchSizes, batchRuntime.barrier)
			}
		})
	}
}
