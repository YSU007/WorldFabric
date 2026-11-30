package authority

import (
	"context"
	"errors"
	"fmt"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// MaxInspectedOperations bounds the receipt keys in an exact inspection.
const MaxInspectedOperations = 16

// ErrOperationInspectionUnsupported means the backend cannot read one snapshot.
var ErrOperationInspectionUnsupported = errors.New("operation inspection requires an exact snapshot backend")

// OperationInspection describes the canonical entity and selected receipts
// from one linearizable read. It includes tombstones for recovery checks.
type OperationInspection struct {
	Entity         foundation.EntityID `json:"entity"`
	Node           foundation.NodeID   `json:"node"`
	Cell           foundation.CellID   `json:"cell"`
	Epoch          foundation.Epoch    `json:"epoch"`
	RecordRevision int64               `json:"record_revision"`
	Version        foundation.Version  `json:"version"`
	ViewVersion    foundation.Version  `json:"view_version"`
	Deleted        bool                `json:"deleted"`
	Position       foundation.Vec2     `json:"position"`
	Velocity       foundation.Vec2     `json:"velocity"`
	Receipts       []InspectedReceipt  `json:"receipts"`
}

// InspectedReceipt reports stored outcome metadata. Missing receipts have no
// outcome metadata. Legacy receipts have no recorded owner or state versions.
type InspectedReceipt struct {
	ID          string             `json:"id"`
	Found       bool               `json:"found"`
	Revision    int64              `json:"revision,omitempty"`
	Outcome     Outcome            `json:"outcome,omitempty"`
	Owner       foundation.NodeID  `json:"owner,omitempty"`
	Epoch       foundation.Epoch   `json:"epoch,omitempty"`
	Version     foundation.Version `json:"version,omitempty"`
	ViewVersion foundation.Version `json:"view_version,omitempty"`
}

// InspectOperations looks up the given command IDs in input order alongside
// published authority. It never substitutes a prefix scan or individual
// reads for the exact snapshot.
func (s *Store) InspectOperations(ctx context.Context, entityID foundation.EntityID, operationIDs []string) (OperationInspection, error) {
	if entityID == 0 || len(operationIDs) == 0 || len(operationIDs) > MaxInspectedOperations {
		return OperationInspection{}, fmt.Errorf("%w: operation inspection requires an entity and 1 to %d operation IDs", ErrConflict, MaxInspectedOperations)
	}
	keys := make([]string, 0, 2+len(operationIDs))
	keys = append(keys, s.recordKey(entityID), s.topologyKey())
	rows := make(map[string]authoritykv.Value, cap(keys))
	rows[keys[0]], rows[keys[1]] = authoritykv.Value{}, authoritykv.Value{}
	for _, id := range operationIDs {
		if !validName(id) {
			return OperationInspection{}, fmt.Errorf("%w: invalid operation ID", ErrConflict)
		}
		key := s.receiptKey(entityID, id)
		if _, exists := rows[key]; exists {
			return OperationInspection{}, fmt.Errorf("%w: repeated operation ID", ErrConflict)
		}
		rows[key] = authoritykv.Value{}
		keys = append(keys, key)
	}
	backend, ok := s.kv.(authoritykv.ScopedStore)
	if !ok {
		return OperationInspection{}, ErrOperationInspectionUnsupported
	}
	values, err := backend.GetMany(ctx, keys)
	if err != nil {
		return OperationInspection{}, operationInspectionReadError(err)
	}
	for _, value := range values {
		if previous, expected := rows[value.Key]; !expected || previous.Key != "" || value.Revision <= 0 {
			return OperationInspection{}, errors.New("invalid exact operation inspection response")
		}
		rows[value.Key] = value
	}
	get := func(_ context.Context, key string) (authoritykv.Value, bool, error) {
		value := rows[key]
		return value, value.Key != "", nil
	}
	current, err := s.recordAt(ctx, get, entityID)
	if errors.Is(err, ErrNotFound) {
		return OperationInspection{}, ErrNotFound
	}
	if err != nil || !validName(string(current.Authority.Node)) || !validName(string(current.Authority.Cell)) {
		return OperationInspection{}, errors.New("invalid stored entity authority for operation inspection")
	}
	if err := s.checkActiveRecord(ctx, get, current); err != nil {
		if errors.Is(err, ErrFrozen) || errors.Is(err, ErrFenced) {
			return OperationInspection{}, err
		}
		return OperationInspection{}, errors.New("invalid stored topology for operation inspection")
	}
	inspection := OperationInspection{
		Entity: entityID, Node: current.Authority.Node, Cell: current.Authority.Cell, Epoch: current.Authority.Epoch,
		RecordRevision: current.Revision, Version: current.State.Version, ViewVersion: current.State.ViewVersion,
		Deleted: current.Deleted, Position: current.State.Position, Velocity: current.State.Velocity,
		Receipts: make([]InspectedReceipt, len(operationIDs)),
	}
	for i, id := range operationIDs {
		receipt := InspectedReceipt{ID: id}
		if value := rows[keys[2+i]]; value.Key != "" {
			entry, err := s.readReceipt(value, keys[2+i], entityID, id)
			if err != nil || (entry.Outcome != Legacy && !validName(string(entry.Owner))) {
				return OperationInspection{}, fmt.Errorf("invalid stored operation receipt at selection %d", i+1)
			}
			receipt = receiptMetadata(entry)
		}
		inspection.Receipts[i] = receipt
	}
	return inspection, nil
}

func receiptMetadata(entry JournalEntry) InspectedReceipt {
	receipt := InspectedReceipt{ID: entry.ID, Found: true, Revision: entry.Revision, Outcome: entry.Outcome}
	if entry.Outcome != Legacy {
		receipt.Owner, receipt.Epoch = entry.Owner, entry.Epoch
		receipt.Version, receipt.ViewVersion = entry.Version, entry.ViewVersion
	}
	return receipt
}

func operationInspectionReadError(err error) error {
	// Backend errors may contain endpoints or remote response bodies.
	for _, known := range []error{
		context.Canceled, context.DeadlineExceeded, authoritykv.ErrReadLimit,
		authoritykv.ErrTransactionLimit, authoritykv.ErrRejected, authoritykv.ErrUnavailable,
	} {
		if errors.Is(err, known) {
			return fmt.Errorf("read operation evidence: %w", known)
		}
	}
	return errors.New("could not read exact operation evidence")
}
