package profilemesh

import (
	"context"
	"fmt"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func (r *Runtime) PrepareSetupSpawn(ctx context.Context, run string, players, total int) (uint64, error) {
	if len(r.setupSpawnCells) != len(r.endpoints) || r.setupAdmin == "" {
		return 0, ErrUnavailable
	}
	request := mesh.SetupPrepareRequest{World: r.world, Space: r.space, Run: run, Players: players, Total: total}
	if err := request.Validate(); err != nil {
		return 0, err
	}
	var result mesh.SetupPrepareResult
	// Before the first acknowledgement the Bot has no authority lineage
	// to compare. Keep preparation on the single configured first Worker.
	err := mesh.CallSetup(ctx, r.guardClient, r.endpoints[0], mesh.SetupPreparePath, r.internal, r.setupAdmin, request, &result)
	if err != nil {
		return 0, mapError(err)
	}
	if result.ClusterID == 0 {
		return 0, fmt.Errorf("%w: invalid setup authority lineage", ErrUnavailable)
	}
	return result.ClusterID, nil
}

func (r *Runtime) SpawnSetupBatch(ctx context.Context, run string, cluster uint64, after foundation.EntityID, specs []entity.Spec) (foundation.EntityID, int64, error) {
	if len(r.setupSpawnCells) != len(r.endpoints) || r.setupAdmin == "" {
		return 0, 0, ErrUnavailable
	}
	request := mesh.SetupSpawnRequest{World: r.world, Space: r.space, Run: run, ClusterID: cluster, After: after, Specs: specs}
	if err := request.Validate(); err != nil {
		return 0, 0, err
	}
	var result mesh.SetupSpawnResult
	err := r.eachEndpoint(ctx, 0, func(endpoint string) error {
		return mesh.CallSetup(ctx, r.guardClient, endpoint, mesh.SetupSpawnPath, r.internal, r.setupAdmin, request, &result)
	})
	if err != nil {
		return 0, 0, err
	}
	if result.Through != after+foundation.EntityID(len(specs)) || result.Revision <= 0 {
		return 0, 0, fmt.Errorf("%w: invalid setup spawn acknowledgement", ErrUnavailable)
	}
	return result.Through, result.Revision, nil
}

func (r *Runtime) WaitSetupProjection(ctx context.Context, run string, cluster uint64, target int64) error {
	if cluster == 0 || target <= 0 || len(r.setupSpawnCells) != len(r.endpoints) || r.setupAdmin == "" {
		return ErrUnavailable
	}
	request := mesh.SetupProjectionRequest{World: r.world, Space: r.space, Run: run}
	for {
		seen := make(map[foundation.NodeID]struct{}, len(r.endpoints))
		ready := true
		for _, endpoint := range r.endpoints {
			var result mesh.SetupProjectionResult
			if err := mesh.CallSetup(ctx, r.guardClient, endpoint, mesh.SetupProjectionPath, r.internal, r.setupAdmin, request, &result); err != nil {
				return mapError(err)
			}
			_, duplicate := seen[result.Node]
			if result.Cell == "" || r.setupSpawnCells[result.Node] != result.Cell || duplicate || result.Revision < 0 ||
				result.ClusterID != cluster || result.SealedRevision != target {
				return fmt.Errorf("%w: invalid setup projection acknowledgement", ErrUnavailable)
			}
			seen[result.Node] = struct{}{}
			ready = ready && result.Revision >= target
		}
		if ready {
			return nil
		}
		if err := waitRetry(ctx, 100*time.Millisecond); err != nil {
			return err
		}
	}
}
