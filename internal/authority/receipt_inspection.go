package authority

import (
	"context"
	"errors"
	"fmt"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// ReceiptSelection names one immutable operation receipt in a World/Space.
type ReceiptSelection struct {
	Entity foundation.EntityID
	ID     string
}

// ReceiptEvidence carries the persisted operation digest and outcome without
// exposing the command payload or current authority credentials.
type ReceiptEvidence struct {
	Entity foundation.EntityID `json:"entity"`
	InspectedReceipt
	Digest string `json:"digest,omitempty"`
}

// ReceiptInspection binds a bounded set of receipt results to one store read.
type ReceiptInspection struct {
	ClusterID        uint64            `json:"cluster_id,string"`
	SnapshotRevision int64             `json:"snapshot_revision"`
	Receipts         []ReceiptEvidence `json:"receipts"`
}

// InspectReceipts reads exact keys in one linearizable, identified snapshot.
// Receipt existence is independent of the current record or topology, which
// may be absent or frozen before Workers start on a restored cluster.
func (s *Store) InspectReceipts(ctx context.Context, selections []ReceiptSelection) (ReceiptInspection, error) {
	if len(selections) == 0 || len(selections) > MaxInspectedOperations {
		return ReceiptInspection{}, fmt.Errorf("%w: receipt inspection requires 1 to %d selections", ErrConflict, MaxInspectedOperations)
	}
	keys := make([]string, len(selections))
	slots := make(map[string]int, len(selections))
	result := ReceiptInspection{Receipts: make([]ReceiptEvidence, len(selections))}
	for i, selection := range selections {
		if selection.Entity == 0 || !validName(selection.ID) {
			return ReceiptInspection{}, fmt.Errorf("%w: invalid receipt selection %d", ErrConflict, i+1)
		}
		key := s.receiptKey(selection.Entity, selection.ID)
		if _, repeated := slots[key]; repeated {
			return ReceiptInspection{}, fmt.Errorf("%w: repeated receipt selection %d", ErrConflict, i+1)
		}
		keys[i], slots[key] = key, i
		result.Receipts[i] = ReceiptEvidence{Entity: selection.Entity, InspectedReceipt: InspectedReceipt{ID: selection.ID}}
	}
	kv := s.kv
	if s.compactVelocityReceipts {
		// Receipt keys are already physical. Read their identified snapshot
		// directly without applying the motion record translation.
		kv = s.motionPages.raw
	}
	backend, ok := kv.(authoritykv.IdentifiedStore)
	if !ok {
		return ReceiptInspection{}, ErrOperationInspectionUnsupported
	}
	snapshot, err := backend.GetManyWithIdentity(ctx, keys)
	if err != nil {
		return ReceiptInspection{}, operationInspectionReadError(err)
	}
	if snapshot.ClusterID == 0 || snapshot.Revision <= 0 {
		return ReceiptInspection{}, errors.New("receipt inspection returned an invalid snapshot identity")
	}
	for _, value := range snapshot.Values {
		i, requested := slots[value.Key]
		if !requested || result.Receipts[i].Found || value.Revision > snapshot.Revision {
			return ReceiptInspection{}, errors.New("invalid exact receipt inspection response")
		}
		selection := selections[i]
		entry, err := s.readReceipt(value, keys[i], selection.Entity, selection.ID)
		if err != nil || (entry.Outcome != Legacy && !validName(string(entry.Owner))) {
			return ReceiptInspection{}, fmt.Errorf("invalid stored operation receipt at selection %d", i+1)
		}
		result.Receipts[i].InspectedReceipt = receiptMetadata(entry)
		result.Receipts[i].Digest = entry.Digest
	}
	result.ClusterID, result.SnapshotRevision = snapshot.ClusterID, snapshot.Revision
	return result, nil
}
