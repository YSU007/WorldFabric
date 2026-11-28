package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// MaxSpatialCatalogPage bounds both the range scan and its subsequent exact
// validation. Each candidate needs a canonical row and a reverse receipt.
const MaxSpatialCatalogPage = (authoritykv.MaxReadBatch - 1) / 2

const spatialCatalogStem = "spatial-catalog/v1/"

var ErrSpatialCatalogReceipt = errors.New("invalid spatial catalog receipt")

// SpatialCatalog is an explicitly opened, advisory placement catalog. A
// missing or stale entry says nothing about whether the entity exists. The
// catalog is independent of the canonical schema and never supplies a fence.
type SpatialCatalog struct {
	store   *Store
	backend authoritykv.ScopedStore
}

type spatialCatalogReceipt struct {
	GeometryVersion uint64            `json:"geometry"`
	Cell            foundation.CellID `json:"cell"`
	RecordRevision  int64             `json:"record_revision"`
}

// SpatialCatalogCandidate was validated at the page's exact read. Authority
// may change after that read and its own write fence is still required.
type SpatialCatalogCandidate struct {
	Authority      mesh.Authority
	Placement      SpatialPlacement
	RecordRevision int64
}

type SpatialCatalogPage struct {
	Candidates []SpatialCatalogCandidate
	// Next advances past the last scanned key, including stale entries.
	Next foundation.EntityID
	More bool
}

// OpenSpatialCatalog opens an opt-in metadata handle. It does not activate an
// ownership strategy, backfill entries or change the existing world schema.
func (s *Store) OpenSpatialCatalog() (*SpatialCatalog, error) {
	backend, ok := s.kv.(authoritykv.ScopedStore)
	if !ok {
		return nil, ErrPlacementSnapshot
	}
	return &SpatialCatalog{store: s, backend: backend}, nil
}

// Refresh records the current placement proof, or removes the previously
// cataloged placement for a tombstone. The transaction compares the canonical
// row, topology and old catalog keys. A retry after an ambiguous result
// verifies the current receipt without rewriting an equivalent result.
func (c *SpatialCatalog) Refresh(ctx context.Context, id foundation.EntityID) error {
	if id == 0 {
		return ErrNotFound
	}
	s := c.store
	reverseKey := c.reverseKey(id)
	captured, err := c.read(ctx, []string{s.topologyKey(), s.recordKey(id), reverseKey})
	if err != nil {
		return err
	}
	row, err := s.recordAt(ctx, captured.get, id)
	if err != nil {
		return err
	}
	live, err := s.readTopology(ctx, captured.get)
	if err != nil {
		return err
	}
	previous := captured[reverseKey]
	checks := []authoritykv.Check{s.recordCheck(row), s.topologyCheck(live), {Key: reverseKey, Revision: previous.Revision}}
	var prior spatialCatalogReceipt
	var oldKey, nextKey string
	if previous.Revision != 0 {
		prior, err = decodeCatalogReceipt(previous)
		if err != nil {
			return err
		}
		oldKey = c.entryKey(prior.GeometryVersion, prior.Cell, id)
		checks = append(checks, authoritykv.Check{Key: oldKey, Revision: previous.Revision})
	}
	var writes []authoritykv.Write
	if !row.Deleted {
		placement, err := live.catalogPlacement(row)
		if err != nil {
			return err
		}
		next := spatialCatalogReceipt{GeometryVersion: placement.GeometryVersion, Cell: placement.Cell, RecordRevision: row.Revision}
		nextKey = c.entryKey(next.GeometryVersion, next.Cell, id)
		if next != prior {
			raw, err := json.Marshal(next)
			if err != nil {
				return err
			}
			if nextKey != oldKey {
				checks = append(checks, authoritykv.Check{Key: nextKey})
			}
			writes = append(writes, authoritykv.Write{Key: nextKey, Data: raw}, authoritykv.Write{Key: reverseKey, Data: raw})
		}
	} else if oldKey != "" {
		writes = append(writes, authoritykv.Write{Key: reverseKey, Delete: true})
	}
	if oldKey != "" && oldKey != nextKey {
		writes = append(writes, authoritykv.Write{Key: oldKey, Delete: true})
	}
	ok, err := c.backend.Transact(ctx, checks, writes)
	if err != nil {
		return err
	}
	if !ok {
		return ErrConflict
	}
	return nil
}

// Candidates reads at most limit receipts under one Cell and geometry, then
// revalidates the scanned keys against one coherent current canonical read.
// Earlier pages and the candidate scan have their own read revisions. This
// interface always returns hints, even when More is false.
func (c *SpatialCatalog) Candidates(ctx context.Context, geometry uint64, cell foundation.CellID,
	after foundation.EntityID, limit int,
) (SpatialCatalogPage, error) {
	if geometry == 0 || !validName(string(cell)) || limit < 1 || limit > MaxSpatialCatalogPage {
		return SpatialCatalogPage{}, authoritykv.ErrInvalid
	}
	prefix, cursor := c.entryPrefix(geometry, cell), ""
	if after != 0 {
		cursor = c.entryKey(geometry, cell, after)
	}
	entries, more, err := authoritykv.ReadPage(ctx, c.backend, prefix, cursor, limit)
	if err != nil {
		return SpatialCatalogPage{}, err
	}
	s := c.store
	keys := make([]string, 0, 1+2*len(entries))
	keys = append(keys, s.topologyKey())
	ids := make([]foundation.EntityID, 0, len(entries))
	for _, entry := range entries {
		id, err := parseCatalogID(prefix, entry.Key)
		if err != nil {
			return SpatialCatalogPage{}, err
		}
		ids = append(ids, id)
		keys = append(keys, s.recordKey(id), c.reverseKey(id))
	}
	captured, err := c.read(ctx, keys)
	if err != nil {
		return SpatialCatalogPage{}, err
	}
	live, err := s.readTopology(ctx, captured.get)
	if err != nil {
		return SpatialCatalogPage{}, err
	}
	if live.revision == 0 || live.EffectiveGeometryVersion() != geometry {
		return SpatialCatalogPage{}, ErrConflict
	}
	result := SpatialCatalogPage{Next: after, More: more}
	for i, entry := range entries {
		id := ids[i]
		result.Next = id
		candidate, valid, err := c.validateCandidate(captured, live, cell, id, entry)
		if err != nil {
			return SpatialCatalogPage{}, err
		}
		if valid {
			result.Candidates = append(result.Candidates, candidate)
		}
	}
	return result, nil
}

func (c *SpatialCatalog) validateCandidate(captured catalogRead, live topologySnapshot, cell foundation.CellID,
	id foundation.EntityID, entry authoritykv.Value,
) (SpatialCatalogCandidate, bool, error) {
	receipt, err := decodeCatalogReceipt(entry)
	if err != nil || receipt.GeometryVersion != live.EffectiveGeometryVersion() || receipt.Cell != cell {
		return SpatialCatalogCandidate{}, false, ErrSpatialCatalogReceipt
	}
	marker := captured[c.reverseKey(id)]
	canonical := captured[c.store.recordKey(id)]
	// Both catalog keys have the same revision when published together.
	// Missing or changed proofs contribute no candidate, regardless of the
	// state or provenance of any older replica.
	if marker.Revision != entry.Revision || canonical.Revision != receipt.RecordRevision {
		return SpatialCatalogCandidate{}, false, nil
	}
	if marker.LeaseID != 0 || !bytes.Equal(marker.Data, entry.Data) {
		return SpatialCatalogCandidate{}, false, ErrSpatialCatalogReceipt
	}
	row, err := decodeRecord(canonical)
	if err != nil {
		return SpatialCatalogCandidate{}, false, err
	}
	if row.Authority.Entity != id {
		return SpatialCatalogCandidate{}, false, ErrSpatialCatalogReceipt
	}
	if row.Deleted {
		return SpatialCatalogCandidate{}, false, nil
	}
	placement, err := live.catalogPlacement(row)
	if errors.Is(err, ErrFenced) || errors.Is(err, ErrFrozen) {
		return SpatialCatalogCandidate{}, false, nil
	}
	if err != nil {
		return SpatialCatalogCandidate{}, false, err
	}
	if placement.Cell != cell {
		return SpatialCatalogCandidate{}, false, ErrSpatialCatalogReceipt
	}
	return SpatialCatalogCandidate{Authority: row.Authority, Placement: placement, RecordRevision: row.Revision}, true, nil
}

// catalogPlacement keeps topology authority assignment and position lookup
// separate while enforcing the currently deployed coupled policy.
func (live topologySnapshot) catalogPlacement(row Record) (SpatialPlacement, error) {
	if live.frozen(row.Authority.Cell) {
		return SpatialPlacement{}, ErrFrozen
	}
	if _, found := live.authorityAssignment(row.Authority.Node, row.Authority.Cell); !found {
		return SpatialPlacement{}, ErrFenced
	}
	placement, err := live.resolveSpatialPoint(row.State.Position)
	if err != nil {
		return SpatialPlacement{}, err
	}
	if placement.Cell != row.Authority.Cell {
		return SpatialPlacement{}, ErrFenced
	}
	return placement, nil
}

// resolveSpatialPoint depends only on geometry. It rejects ambiguous stored
// bounds rather than choosing an assignment by ownership or iteration order.
func (live topologySnapshot) resolveSpatialPoint(position foundation.Vec2) (SpatialPlacement, error) {
	if live.revision == 0 || !live.Bounds.Owns(position) {
		return SpatialPlacement{}, ErrFenced
	}
	var cell foundation.CellID
	for _, assignment := range live.Assignments {
		if assignment.Bounds.Owns(position) {
			if cell != "" || !validName(string(assignment.Cell)) {
				return SpatialPlacement{}, ErrSpatialCatalogReceipt
			}
			cell = assignment.Cell
		}
	}
	if cell == "" {
		return SpatialPlacement{}, ErrFenced
	}
	return SpatialPlacement{Cell: cell, GeometryVersion: live.EffectiveGeometryVersion(), TopologyRevision: live.revision}, nil
}

type catalogRead map[string]authoritykv.Value

func (r catalogRead) get(_ context.Context, key string) (authoritykv.Value, bool, error) {
	value, found := r[key]
	return value, found, nil
}

func (c *SpatialCatalog) read(ctx context.Context, keys []string) (catalogRead, error) {
	values, err := c.backend.GetMany(ctx, keys)
	if err != nil {
		return nil, err
	}
	read := make(catalogRead, len(values))
	for _, value := range values {
		read[value.Key] = value
	}
	return read, nil
}

func decodeCatalogReceipt(value authoritykv.Value) (spatialCatalogReceipt, error) {
	var receipt spatialCatalogReceipt
	if value.LeaseID != 0 || json.Unmarshal(value.Data, &receipt) != nil || receipt.RecordRevision <= 0 ||
		receipt.RecordRevision >= value.Revision || receipt.GeometryVersion == 0 || !validName(string(receipt.Cell)) {
		return spatialCatalogReceipt{}, ErrSpatialCatalogReceipt
	}
	return receipt, nil
}

func (c *SpatialCatalog) reverseKey(id foundation.EntityID) string {
	return c.store.prefix + spatialCatalogStem + "reverse/" + idPart(id)
}

func (c *SpatialCatalog) entryPrefix(geometry uint64, cell foundation.CellID) string {
	return c.store.prefix + spatialCatalogStem + "cells/" + strconv.FormatUint(geometry, 16) + "/" + part(string(cell)) + "/"
}

func (c *SpatialCatalog) entryKey(geometry uint64, cell foundation.CellID, id foundation.EntityID) string {
	return c.entryPrefix(geometry, cell) + fmt.Sprintf("%016x", id)
}

func parseCatalogID(prefix, key string) (foundation.EntityID, error) {
	suffix, found := strings.CutPrefix(key, prefix)
	id, err := strconv.ParseUint(suffix, 16, 64)
	if !found || err != nil || id == 0 || fmt.Sprintf("%016x", id) != suffix {
		return 0, ErrSpatialCatalogReceipt
	}
	return foundation.EntityID(id), nil
}
