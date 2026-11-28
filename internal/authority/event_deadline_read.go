package authority

import (
	"bytes"
	"context"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	eventDeadlineLimit = 384
	eventRecoveryLimit = 96
)

type eventWindowCursor struct {
	mu    sync.Mutex
	actor mesh.Identity
	after [2]string
}

// EventCandidates nominates work and carries the control-plane view at the
// index revision. It is not an inventory. A canonical record may be newer
// than the index revision; execute only under current ownership checks.
type EventCandidates struct {
	Records      []Record
	Revision     int64
	Topology     *WorkTickTopology
	DeadlineRows int
	RecoveryRows int
	ReservedRows int       // validated raw rows excluded before canonical reads
	OldestDue    time.Time // earliest deadline in this page
}

// ListEventCandidates reads a bounded scheduling page. A full page resumes
// after its last key next time so a blocked head cannot starve later work.
// The cursors are process-local hints and reset after reaching each tail.
func (w *WorkIndex) ListEventCandidates(ctx context.Context, actor mesh.Identity, cutoff time.Time) (EventCandidates, error) {
	return w.listEventCandidates(ctx, actor, cutoff, nil)
}

// ListUnreservedEventCandidates may omit the canonical read for entities
// already admitted by an earlier local scheduler window. The supplied map
// must be an immutable snapshot from that scheduler. Control proof, raw
// marker validation and page progression still cover the entire page.
func (w *WorkIndex) ListUnreservedEventCandidates(ctx context.Context, actor mesh.Identity, cutoff time.Time,
	reserved map[foundation.EntityID]struct{},
) (EventCandidates, error) {
	return w.listEventCandidates(ctx, actor, cutoff, reserved)
}

func (w *WorkIndex) listEventCandidates(ctx context.Context, actor mesh.Identity, cutoff time.Time,
	reserved map[foundation.EntityID]struct{},
) (EventCandidates, error) {
	if !w.deadlineRevisioned {
		return EventCandidates{}, ErrEventDeadlineIndexNotReady
	}
	if !validIdentity(actor) {
		return EventCandidates{}, ErrNoMember
	}
	backend, ok := w.store.kv.(authoritykv.WindowStore)
	if !ok {
		return EventCandidates{}, ErrWorkIndexBackend
	}
	windows, err := w.store.eventWindows(actor.Node, cutoff)
	if err != nil {
		return EventCandidates{}, err
	}
	cursor := &w.eventCursor
	cursor.mu.Lock()
	defer cursor.mu.Unlock()
	if cursor.actor != actor {
		cursor.actor, cursor.after = actor, [2]string{}
	}
	for i, after := range cursor.after {
		if start := after + "\x00"; after != "" && start < windows[i].End {
			windows[i].Start = start
		}
	}
	s := w.store
	controls := []string{s.memberKey(actor.Node), s.topologyKey()}
	window, err := backend.ReadWindows(ctx, windows, controls)
	if err != nil {
		return EventCandidates{}, err
	}
	topology := &WorkTickTopology{store: s, actor: actor, markerDelta: true, revision: window.Revision}
	if err := topology.captureMarkerControls(window.Exact, window.Revision); err != nil {
		return EventCandidates{}, err
	}
	if _, _, err := topology.Topology(ctx, false); err != nil {
		return EventCandidates{}, err
	}
	result := EventCandidates{Revision: window.Revision, Topology: topology,
		DeadlineRows: len(window.Rows[0]), RecoveryRows: len(window.Rows[1])}
	markers, oldest, err := s.decodeEventWorkWindow(actor.Node, cutoff, window)
	if err != nil {
		return EventCandidates{}, err
	}
	result.OldestDue = oldest
	if len(reserved) != 0 {
		remaining := markers[:0]
		for _, marker := range markers {
			if _, found := reserved[marker.id]; !found {
				remaining = append(remaining, marker)
			}
		}
		result.ReservedRows = len(markers) - len(remaining)
		markers = remaining
	}
	result.Records, err = s.readEventWorkRows(ctx, backend, markers, window.Revision)
	if err != nil {
		return EventCandidates{}, err
	}
	for i, rows := range window.Rows {
		cursor.after[i] = ""
		if window.More[i] {
			cursor.after[i] = rows[len(rows)-1].Key
		}
	}
	return result, nil
}

func (s *Store) eventWindows(node foundation.NodeID, cutoff time.Time) ([2]authoritykv.ReadWindow, error) {
	until, err := encodeEventDeadline(eventDeadline{at: cutoff, entity: foundation.EntityID(math.MaxUint64)})
	if err != nil {
		return [2]authoritykv.ReadWindow{}, err
	}
	due := s.eventDeadlinePrefix(node)
	recovery := s.eventRecoveryPrefix(node)
	// Node prefixes end in '/'. '0' is its immediate byte successor.
	return [2]authoritykv.ReadWindow{
		{Start: due, End: due + until + "\x00", Limit: eventDeadlineLimit},
		{Start: recovery, End: recovery[:len(recovery)-1] + "0", Limit: eventRecoveryLimit},
	}, nil
}

type eventWorkCandidate struct {
	id  foundation.EntityID
	key string
}

func (s *Store) decodeEventWorkWindow(node foundation.NodeID, cutoff time.Time, window authoritykv.WindowSnapshot) (
	[]eventWorkCandidate, time.Time, error,
) {
	due := s.eventDeadlinePrefix(node)
	recovery := s.eventRecoveryPrefix(node)
	seen := make(map[foundation.EntityID]struct{}, len(window.Rows[0])+len(window.Rows[1]))
	markers := make([]eventWorkCandidate, 0, len(window.Rows[0])+len(window.Rows[1]))
	var oldest time.Time
	for i, rows := range window.Rows {
		for _, row := range rows {
			var id foundation.EntityID
			if !bytes.Equal(row.Data, eventWorkIndexV1) || row.Revision < 1 || row.Revision > window.Revision {
				return nil, time.Time{}, errEventDeadlineIndex
			}
			if i == 0 {
				raw, found := strings.CutPrefix(row.Key, due)
				deadline, err := decodeEventDeadline(raw)
				if !found || err != nil || deadline.at.After(cutoff) {
					return nil, time.Time{}, errEventDeadlineIndex
				}
				id = deadline.entity
				if oldest.IsZero() {
					oldest = deadline.at
				}
			} else {
				raw, found := strings.CutPrefix(row.Key, recovery)
				parsed, err := strconv.ParseUint(raw, 16, 64)
				id = foundation.EntityID(parsed)
				if !found || err != nil || id == 0 || idPart(id) != raw {
					return nil, time.Time{}, errEventDeadlineIndex
				}
			}
			if _, exists := seen[id]; exists {
				return nil, time.Time{}, errEventDeadlineIndex
			}
			seen[id] = struct{}{}
			markers = append(markers, eventWorkCandidate{id: id, key: row.Key})
		}
	}
	return markers, oldest, nil
}

func (s *Store) readEventWorkRows(ctx context.Context, backend authoritykv.ScopedStore, markers []eventWorkCandidate,
	revision int64,
) ([]Record, error) {
	records := make([]Record, 0, len(markers))
	for batch := range slices.Chunk(markers, authoritykv.MaxReadBatch) {
		var buffer [authoritykv.MaxReadBatch]string
		keys := buffer[:len(batch)]
		for i, candidate := range batch {
			keys[i] = s.recordKey(candidate.id)
		}
		rows, err := readWorkRows(ctx, backend.GetMany, keys)
		if err != nil {
			return nil, err
		}
		if len(rows) != len(batch) {
			return nil, errEventDeadlineIndex
		}
		for i, value := range rows {
			row, err := decodeRecord(value)
			candidate := batch[i]
			if err != nil || value.Key != keys[i] || candidate.id != row.Authority.Entity {
				return nil, errEventDeadlineIndex
			}
			work, err := classifyEventWork(row)
			if err != nil {
				return nil, err
			}
			current, err := s.eventWorkKeys(work, candidate.id)
			if err != nil {
				return nil, err
			}
			if !slices.Contains(current[:], candidate.key) {
				if row.Revision <= revision {
					return nil, errEventDeadlineIndex
				}
				// A newer timer, move or deletion superseded this nomination.
				continue
			}
			records = append(records, row)
		}
	}
	return records, nil
}
