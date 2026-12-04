package meshnode

import (
	"context"
	"errors"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/telemetry"
)

const managementDespawnPrefix = "management-despawn:"

type EntityDespawn struct {
	RequestID string
	Entity    foundation.EntityID
	Worker    foundation.NodeID
	Cell      foundation.CellID
	Epoch     foundation.Epoch
	Version   foundation.Version
}

func (n *Node) SupportsEntityDespawn() bool { return n.store != nil }

// DespawnEntity applies the standard durable Despawn at the confirmed local
// authority. The management receipt is independent of player command IDs.
func (n *Node) DespawnEntity(ctx context.Context, request EntityDespawn) (authority.InspectedReceipt, error) {
	if !n.SupportsEntityDespawn() {
		return authority.InspectedReceipt{}, ErrPersistentMode
	}
	if request.Entity == 0 || request.Worker == "" || request.Cell == "" || request.Epoch == 0 || request.Version == 0 {
		return authority.InspectedReceipt{}, entity.ErrInvalid
	}
	if n.member.Node != request.Worker {
		return authority.InspectedReceipt{}, ErrStaleAuthority
	}
	key, err := operationKey(managementDespawnPrefix, request.RequestID, request)
	if err != nil {
		return authority.InspectedReceipt{}, err
	}
	telemetry.BindHTTPEntity(ctx, uint64(request.Entity))
	unlock := n.lockAuthorityWrite(request.Entity, true)
	defer unlock()
	// Look up the exact digest independently of published placement so a
	// confirmed tombstone can be retried after the Worker or topology changes.
	replayed, err := n.store.LookupReceipt(ctx, request.Entity, *key)
	if err != nil {
		return authority.InspectedReceipt{}, err
	}
	if !replayed {
		current, alreadyCommitted, err := n.store.ResolveCommand(ctx, request.Entity, *key)
		if err != nil {
			return authority.InspectedReceipt{}, err
		}
		if !alreadyCommitted {
			if !n.owns(current) || current.Authority.Cell != request.Cell || current.Authority.Epoch != request.Epoch {
				return authority.InspectedReceipt{}, ErrStaleAuthority
			}
			if current.Deleted {
				return authority.InspectedReceipt{}, entity.ErrNotFound
			}
			command := entity.Command{Target: request.Entity, Kind: entity.Despawn, ExpectedVersion: request.Version}
			next, err := n.applyDurable(ctx, current, command, current.Timers, key)
			if err != nil {
				return authority.InspectedReceipt{}, err
			}
			if err := n.install(next); err != nil {
				return authority.InspectedReceipt{}, err
			}
		}
	}
	evidence, err := n.store.InspectReceipts(ctx, []authority.ReceiptSelection{{Entity: request.Entity, ID: key.ID}})
	if err != nil {
		return authority.InspectedReceipt{}, err
	}
	receipt := evidence.Receipts[0].InspectedReceipt
	if !receipt.Found || receipt.Outcome != authority.Applied || receipt.Owner != request.Worker ||
		receipt.Epoch != request.Epoch || receipt.Version != request.Version || receipt.Revision <= 0 {
		return authority.InspectedReceipt{}, errors.New("unexpected durable despawn receipt")
	}
	return receipt, nil
}
