package authority

import (
	"context"
	"encoding/json"
	"errors"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func (s *Store) stickyBalanceProgress(ctx context.Context) (mesh.TopologyProgress, error) {
	job, found, err := s.StickyBalance(ctx)
	if err != nil {
		return mesh.TopologyProgress{}, err
	}
	if !found {
		return mesh.TopologyProgress{}, ErrNotFound
	}
	phase := geometryDrain
	if job.Split {
		phase = "redistributing"
	}
	return mesh.TopologyProgress{ID: job.Plan.ID, ExpectedVersion: job.Plan.ExpectedVersion, Phase: phase,
		Processed: job.Processed, StartedAt: job.StartedAt}, nil
}

// cancelStickyBalance leaves published geometry and migrations in place. The
// exact empty Begin slot and job revision fence pending redistribution.
func (s *Store) cancelStickyBalance(ctx context.Context, id string) error {
	cancelKey := s.prefix + "sticky-balance-canceled/" + part(id)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		stamp, found, err := s.kv.Get(ctx, cancelKey)
		if err != nil {
			return err
		}
		if found {
			if stamp.Revision <= 0 || stamp.LeaseID != 0 || string(stamp.Data) != "canceled" {
				return ErrConflict
			}
			return nil
		}
		state, err := s.observeStickyBalance(ctx)
		if err != nil {
			return err
		}
		job := state.job
		if !state.present || job.Plan.ID != id {
			// A concurrent caller may have canceled since the stamp read.
			if _, found, err := s.kv.Get(ctx, cancelKey); err != nil {
				return err
			} else if found {
				continue
			}
			return ErrNotFound
		}
		if state.frozen {
			return ErrFrozen
		}
		checks := append(state.guards, authoritykv.Check{Key: cancelKey})
		writes := []authoritykv.Write{{Key: s.stickyBalanceKey(), Delete: true}, {Key: cancelKey, Data: []byte("canceled")}}
		if !job.Split {
			// A canceled merge has no successful geometry receipt.
			key := s.topologyReceiptKey(id)
			canceled := topologyReceipt{ExpectedVersion: job.Plan.ExpectedVersion, Canceled: true,
				Result: mesh.Topology{ChangeID: id, Assignments: job.Plan.Assignments}}
			data, err := json.Marshal(canceled)
			if err != nil {
				return err
			}
			checks = append(checks, authoritykv.Check{Key: key})
			writes = append(writes, authoritykv.Write{Key: key, Data: data})
		}
		ok, err := s.commitTopology(ctx, checks, writes)
		if ok || (err != nil && !errors.Is(err, authoritykv.ErrResultUnknown)) {
			return err
		}
		// Re-read the stamp after an uncertain response or a lost comparison.
	}
}
