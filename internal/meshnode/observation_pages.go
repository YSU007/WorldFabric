package meshnode

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

const (
	observationTTL       = 15 * time.Second
	observationSlots     = 8
	observationBuilds    = 2
	observationPoolBytes = 128 << 20
	pagePayloadLimit     = mesh.MaxBody - 1024
)

var (
	errPageGone = errors.New("observation cursor expired or became stale")
	errPageBusy = errors.New("observation cursor capacity exhausted")
	errBadPage  = errors.New("invalid observation cursor request")
)

type observationScope uint8

const (
	queryObservation observationScope = iota
	replicaObservation
	candidateObservation
)

type observation struct {
	scope            observationScope
	topology         uint64
	topologyRevision int64
	replica          *mesh.ReplicaPageVersion
	pages            [][]json.RawMessage
	bytes            int
	expires          time.Time
	timer            *time.Timer
}

// observationPages retains immutable encoded rows and reserves slots before
// collecting a snapshot. Timers release storage even in an idle process.
type observationPages struct {
	mu       sync.Mutex
	active   int
	bytes    int
	retained map[string]observation
}

func encodeObservation[T any](ctx context.Context, rows []T, state observation) (observation, error) {
	var page []json.RawMessage
	var pageBytes int
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return observation{}, err
		}
		data, err := json.Marshal(row)
		if err != nil {
			return observation{}, err
		}
		size := len(data) + 1 // one separator per item
		if size > pagePayloadLimit {
			return observation{}, mesh.ErrObservationLimits
		}
		state.bytes += size
		if state.bytes > mesh.MaxObservationBytes-mesh.MaxObservationPages*1024 {
			return observation{}, mesh.ErrObservationLimits
		}
		if pageBytes+size > pagePayloadLimit {
			state.pages = append(state.pages, page)
			page, pageBytes = nil, 0
		}
		page = append(page, data)
		pageBytes += size
	}
	state.pages = append(state.pages, page)
	if len(state.pages) > mesh.MaxObservationPages {
		return observation{}, mesh.ErrObservationLimits
	}
	return state, ctx.Err()
}

func (p *observationPages) start(ctx context.Context, build func(context.Context) (observation, error)) (mesh.ObservationPage[json.RawMessage], error) {
	if err := ctx.Err(); err != nil {
		return mesh.ObservationPage[json.RawMessage]{}, err
	}
	p.mu.Lock()
	p.expire(time.Now())
	// Each capture reserves one full encoded snapshot budget in addition
	// to already retained bytes. The capture's query can own separate data.
	if len(p.retained)+p.active >= observationSlots || p.active >= observationBuilds ||
		p.bytes+(p.active+1)*mesh.MaxObservationBytes > observationPoolBytes {
		p.mu.Unlock()
		return mesh.ObservationPage[json.RawMessage]{}, errPageBusy
	}
	p.active++
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.active--
		p.mu.Unlock()
	}()

	snapshot, err := build(ctx)
	if err != nil {
		return mesh.ObservationPage[json.RawMessage]{}, err
	}
	if len(snapshot.pages) == 1 {
		return snapshot.page("", 0), ctx.Err()
	}
	token, err := randomID()
	if err != nil {
		return mesh.ObservationPage[json.RawMessage]{}, err
	}
	if err := ctx.Err(); err != nil {
		return mesh.ObservationPage[json.RawMessage]{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	p.expire(now)
	if p.bytes+snapshot.bytes+(p.active-1)*mesh.MaxObservationBytes > observationPoolBytes {
		return mesh.ObservationPage[json.RawMessage]{}, errPageBusy
	}
	if p.retained == nil {
		p.retained = make(map[string]observation)
	}
	if _, exists := p.retained[token]; exists {
		return mesh.ObservationPage[json.RawMessage]{}, errPageBusy
	}
	snapshot.expires = now.Add(observationTTL)
	scope := snapshot.scope
	snapshot.timer = time.AfterFunc(observationTTL, func() { p.release(scope, token) })
	p.retained[token] = snapshot
	p.bytes += snapshot.bytes
	return snapshot.page(token, 0), nil
}

func (p *observationPages) next(scope observationScope, req mesh.PageCursor, top *meshTopology) (mesh.ObservationPage[json.RawMessage], error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expire(time.Now())
	snapshot, found := p.retained[req.Cursor]
	if !found || snapshot.scope != scope {
		return mesh.ObservationPage[json.RawMessage]{}, errPageGone
	}
	if snapshot.topology != top.value.Version || snapshot.topologyRevision != top.revision {
		p.remove(req.Cursor, snapshot)
		return mesh.ObservationPage[json.RawMessage]{}, errPageGone
	}
	if req.Index >= uint32(len(snapshot.pages)) {
		return mesh.ObservationPage[json.RawMessage]{}, errBadPage
	}
	return snapshot.page(req.Cursor, req.Index), nil
}

func (p *observationPages) release(scope observationScope, token string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if snapshot, exists := p.retained[token]; exists && snapshot.scope == scope {
		p.remove(token, snapshot)
	}
}

func (p *observationPages) clear() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for token, snapshot := range p.retained {
		p.remove(token, snapshot)
	}
}

func (p *observationPages) expire(now time.Time) {
	for token, state := range p.retained {
		if !now.Before(state.expires) {
			p.remove(token, state)
		}
	}
}

func (p *observationPages) remove(token string, snapshot observation) {
	if snapshot.timer != nil {
		snapshot.timer.Stop()
	}
	delete(p.retained, token)
	p.bytes -= snapshot.bytes
}

func (s observation) page(token string, index uint32) mesh.ObservationPage[json.RawMessage] {
	return mesh.ObservationPage[json.RawMessage]{
		Cursor: token, Index: index, Pages: uint32(len(s.pages)), TopologyVersion: s.topology,
		Replica: s.replica, Items: s.pages[index],
	}
}

func (n *Node) observationHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.QueryPagePath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.QueryPageRequest
		if !readRequest(w, r, n.config.ClientToken, &req) {
			return
		}
		if !req.Bounds.Valid() || (req.Cursor != "" && req.Bounds != (foundation.Bounds{})) {
			writePageError(w, errBadPage)
			return
		}
		n.serveObservation(w, r, queryObservation, req.PageCursor, func(ctx context.Context, version uint64) (observation, error) {
			views, err := n.Query(ctx, req.Bounds)
			if err != nil {
				return observation{}, err
			}
			return encodeObservation(ctx, views, observation{scope: queryObservation, topology: version})
		})
	})
	mux.HandleFunc("POST "+mesh.CandidatePagePath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.CandidatePageRequest
		if !readRequest(w, r, n.config.Secret, &req) {
			return
		}
		selection := req.Selection()
		if !selection.ValidSelection() || (req.Cursor != "" && !selection.Empty()) {
			writePageError(w, errBadPage)
			return
		}
		n.serveObservation(w, r, candidateObservation, req.PageCursor, func(ctx context.Context, version uint64) (observation, error) {
			views, err := n.querySelected(ctx, selection)
			if err != nil {
				return observation{}, err
			}
			return encodeObservation(ctx, views, observation{scope: candidateObservation, topology: version})
		})
	})
	mux.HandleFunc("POST "+mesh.ReplicaPagePath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.ReplicaPageRequest
		if !readRequest(w, r, n.config.Secret, &req) {
			return
		}
		if (req.Cursor != "" && !req.ReplicaRequest.Empty()) || !req.ValidSelection() {
			writePageError(w, errBadPage)
			return
		}
		n.serveObservation(w, r, replicaObservation, req.PageCursor, func(ctx context.Context, version uint64) (observation, error) {
			if req.TopologyVersion != 0 && req.TopologyVersion != version {
				return observation{}, errPageGone
			}
			frame, err := n.replicaFrame(ctx, req.ReplicaRequest)
			if err != nil {
				return observation{}, err
			}
			return encodeObservation(ctx, frame.Changes, observation{
				scope: replicaObservation, topology: version, replica: &mesh.ReplicaPageVersion{
					Generation: frame.Generation, Base: frame.Base, Sequence: frame.Sequence, Reset: frame.Reset,
				},
			})
		})
	})
}

func (n *Node) serveObservation(w http.ResponseWriter, r *http.Request, scope observationScope, req mesh.PageCursor,
	capture func(context.Context, uint64) (observation, error),
) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if (req.Cursor == "" && (req.Index != 0 || req.Release)) ||
		(req.Cursor != "" && len(req.Cursor) != 32) || (req.Release && req.Index != 0) {
		writePageError(w, errBadPage)
		return
	}
	if req.Release {
		n.pages.release(scope, req.Cursor)
		mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
		return
	}
	top, err := n.observationTopology(ctx)
	if err != nil {
		writePageError(w, err)
		return
	}
	var page mesh.ObservationPage[json.RawMessage]
	if req.Cursor != "" {
		page, err = n.pages.next(scope, req, top)
	} else {
		page, err = n.pages.start(ctx, func(ctx context.Context) (observation, error) {
			state, err := capture(ctx, top.value.Version)
			if err != nil {
				return observation{}, err
			}
			current, err := n.observationTopology(ctx)
			if err != nil {
				return observation{}, err
			}
			if current.revision != top.revision || current.value.Version != top.value.Version {
				return observation{}, errPageGone
			}
			state.topologyRevision = top.revision
			return state, nil
		})
	}
	if err != nil {
		writePageError(w, err)
		return
	}
	written := mesh.WriteJSON(w, http.StatusOK, page)
	if scope == replicaObservation {
		n.load.wireBytes.Add(uint64(written))
	}
	if req.Cursor == "" && (written == 0 || ctx.Err() != nil) {
		n.pages.release(scope, page.Cursor)
	}
}

func (n *Node) observationTopology(ctx context.Context) (*meshTopology, error) {
	topology, err := n.currentTopology(ctx)
	if err == nil && n.store != nil {
		err = n.store.CheckMember(ctx, n.identity())
	}
	if err != nil {
		return nil, err
	}
	return topology, ctx.Err()
}

func writePageError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errBadPage):
		mesh.WriteError(w, http.StatusBadRequest, "invalid_page", "invalid observation cursor request")
	case errors.Is(err, errPageGone):
		mesh.WriteError(w, http.StatusConflict, "page_stale", "start a new observation snapshot")
	case errors.Is(err, errPageBusy):
		mesh.WriteError(w, http.StatusTooManyRequests, "page_capacity", "observation cursor capacity exhausted")
	case errors.Is(err, mesh.ErrObservationLimits):
		mesh.WriteError(w, http.StatusServiceUnavailable, "observation_limit", "observation exceeds snapshot budget")
	default:
		writeResult(w, mesh.Empty{}, err)
	}
}
