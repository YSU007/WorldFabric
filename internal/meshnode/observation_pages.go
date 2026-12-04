package meshnode

import (
	"bytes"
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
	pageEnvelopeBudget   = 1024
	pagePayloadLimit     = mesh.MaxBody - pageEnvelopeBudget
	// Row accounting includes one separator per item. The array and closing
	// object need two more bytes than that accounting on a nonempty page.
	pagePrefixSpace = pageEnvelopeBudget - 2
)

var (
	errPageGone          = errors.New("observation cursor expired or became stale")
	errPageBusy          = errors.New("observation cursor capacity exhausted")
	errBadPage           = errors.New("invalid observation cursor request")
	errPageResponseLimit = errors.New("observation response exceeds encoding limits")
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
	pages            [][]byte
	bytes            int
	expires          time.Time
	timer            *time.Timer
}

type observationPage struct {
	cursor string
	body   []byte
}

// observationPages retains immutable encoded pages and reserves slots before
// collecting a snapshot. Timers release storage even in an idle process.
type observationPages struct {
	mu       sync.Mutex
	active   int
	bytes    int
	retained map[string]observation
}

func encodeObservation[T any](ctx context.Context, rows []T, state observation) (observation, error) {
	var encodedRow bytes.Buffer
	encoder := json.NewEncoder(&encodedRow)
	var page []byte
	var pageBytes int
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return observation{}, err
		}
		encodedRow.Reset()
		if err := encoder.Encode(row); err != nil {
			return observation{}, err
		}
		data := encodedRow.Bytes()[:encodedRow.Len()-1] // Encode terminates each value with a newline.
		size := len(data) + 1                           // one separator per item
		if size > pagePayloadLimit {
			return observation{}, mesh.ErrObservationLimits
		}
		state.bytes += size
		if state.bytes > mesh.MaxObservationBytes-mesh.MaxObservationPages*pageEnvelopeBudget {
			return observation{}, mesh.ErrObservationLimits
		}
		if pageBytes+size > pagePayloadLimit {
			state.pages = append(state.pages, finishObservationPage(page))
			page, pageBytes = nil, 0
		}
		required := pagePrefixSpace + pageBytes + size + 2
		if page == nil {
			capacity := pagePayloadLimit
			if remaining := len(rows) - i; remaining <= pagePayloadLimit/size {
				capacity = remaining * size
			}
			page = make([]byte, pagePrefixSpace+1, pagePrefixSpace+capacity+2)
			page[pagePrefixSpace] = '['
		} else {
			if required > cap(page) {
				grown := make([]byte, len(page), min(mesh.MaxBody, max(required, cap(page)+cap(page)/4)))
				copy(grown, page)
				page = grown
			}
			page = append(page, ',')
		}
		page = append(page, data...)
		pageBytes += size
	}
	if page == nil {
		// The previous nil Items slice encoded as JSON null.
		page = make([]byte, pagePrefixSpace+len("null}"))
		copy(page[pagePrefixSpace:], "null}")
	} else {
		page = finishObservationPage(page)
	}
	state.pages = append(state.pages, page)
	if len(state.pages) > mesh.MaxObservationPages {
		return observation{}, mesh.ErrObservationLimits
	}
	return state, ctx.Err()
}

func finishObservationPage(page []byte) []byte {
	page = append(page, ']', '}')
	// A large row may have predicted a full page even when its successor
	// did not fit. Do not retain its unused capacity in the cursor pool.
	if cap(page)-len(page) > pageEnvelopeBudget {
		exact := make([]byte, len(page))
		copy(exact, page)
		return exact
	}
	return page
}

func (p *observationPages) start(ctx context.Context, build func(context.Context) (observation, error)) (observationPage, error) {
	if err := ctx.Err(); err != nil {
		return observationPage{}, err
	}
	p.mu.Lock()
	p.expire(time.Now())
	// Each capture reserves one full encoded snapshot budget in addition
	// to already retained bytes. The capture's query can own separate data.
	if len(p.retained)+p.active >= observationSlots || p.active >= observationBuilds ||
		p.bytes+(p.active+1)*mesh.MaxObservationBytes > observationPoolBytes {
		p.mu.Unlock()
		return observationPage{}, errPageBusy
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
		return observationPage{}, err
	}
	var token string
	if len(snapshot.pages) > 1 {
		token, err = randomID()
		if err != nil {
			return observationPage{}, err
		}
	}
	if err := snapshot.seal(token); err != nil {
		return observationPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return observationPage{}, err
	}
	if token == "" {
		return snapshot.page("", 0), nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	p.expire(now)
	if p.bytes+snapshot.bytes+(p.active-1)*mesh.MaxObservationBytes > observationPoolBytes {
		return observationPage{}, errPageBusy
	}
	if p.retained == nil {
		p.retained = make(map[string]observation)
	}
	if _, exists := p.retained[token]; exists {
		return observationPage{}, errPageBusy
	}
	snapshot.expires = now.Add(observationTTL)
	scope := snapshot.scope
	snapshot.timer = time.AfterFunc(observationTTL, func() { p.release(scope, token) })
	p.retained[token] = snapshot
	p.bytes += snapshot.bytes
	return snapshot.page(token, 0), nil
}

func (p *observationPages) next(scope observationScope, req mesh.PageCursor, top *meshTopology) (observationPage, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.expire(time.Now())
	snapshot, found := p.retained[req.Cursor]
	if !found || snapshot.scope != scope {
		return observationPage{}, errPageGone
	}
	if snapshot.topology != top.value.Version || snapshot.topologyRevision != top.revision {
		p.remove(req.Cursor, snapshot)
		return observationPage{}, errPageGone
	}
	if req.Index >= uint32(len(snapshot.pages)) {
		return observationPage{}, errBadPage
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

// seal adds the original response envelope before the cursor is published.
// Each page can then be written once and replayed without re-encoding its rows.
func (s *observation) seal(token string) error {
	for i, data := range s.pages {
		envelope, err := json.Marshal(mesh.ObservationPage[struct{}]{
			Cursor: token, Index: uint32(i), Pages: uint32(len(s.pages)), TopologyVersion: s.topology, Replica: s.replica,
		})
		const emptyItems = `,"items":null}`
		if err != nil || !bytes.HasSuffix(envelope, []byte(emptyItems)) {
			return errPageResponseLimit
		}
		prefix := envelope[:len(envelope)-len("null}")]
		size := len(prefix) + len(data) - pagePrefixSpace
		if size >= mesh.MaxBody {
			return errPageResponseLimit
		}
		start := pagePrefixSpace - len(prefix)
		if start < 0 {
			// Preserve the wire limit even if the envelope outgrows its
			// reserved space in a small response.
			body := make([]byte, 0, size)
			body = append(body, prefix...)
			s.pages[i] = append(body, data[pagePrefixSpace:]...)
			continue
		}
		copy(data[start:pagePrefixSpace], prefix)
		s.pages[i] = data[start:]
	}
	return nil
}

func (s observation) page(token string, index uint32) observationPage {
	return observationPage{cursor: token, body: s.pages[index]}
}

func (n *Node) observationHandlers(mux *http.ServeMux) {
	mux.HandleFunc("POST "+mesh.SupplierSnapshotPath, n.supplierSnapshotHandler)
	mux.HandleFunc("POST "+mesh.QueryPagePath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.QueryPageRequest
		if !readRequest(w, r, n.config.ClientToken, &req) {
			return
		}
		if !req.Bounds.Valid() || (req.Cursor != "" && req.Bounds != (foundation.Bounds{})) {
			writePageError(w, errBadPage)
			return
		}
		n.serveObservation(w, r, queryObservation, req.PageCursor, n.observationTopology, func(ctx context.Context, top *meshTopology) (observation, error) {
			views, err := n.Query(ctx, req.Bounds)
			if err != nil {
				return observation{}, err
			}
			return encodeObservation(ctx, views, observation{scope: queryObservation, topology: top.value.Version})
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
		n.serveObservation(w, r, candidateObservation, req.PageCursor, n.observationTopology, func(ctx context.Context, top *meshTopology) (observation, error) {
			views, err := n.querySelected(ctx, selection)
			if err != nil {
				return observation{}, err
			}
			return encodeObservation(ctx, views, observation{scope: candidateObservation, topology: top.value.Version})
		})
	})
	mux.HandleFunc("POST "+mesh.ReplicaPagePath, func(w http.ResponseWriter, r *http.Request) {
		var req mesh.ReplicaPageRequest
		if !readRequest(w, r, n.config.Secret, &req) {
			return
		}
		fencedCursor := req.Generation == "" && req.After == 0 ||
			n.config.ReplicaSupplierSnapshotDelta && req.Generation == n.member.Incarnation
		if (req.Cursor != "" && !req.ReplicaRequest.Empty()) || !req.ValidSelection() ||
			(req.SupplierFence != nil && (req.PageCursor != (mesh.PageCursor{}) || !req.SupplierFence.Valid() ||
				req.TopologyVersion == 0 || !fencedCursor || req.GlobalKind != "" ||
				len(req.Regions) != 0 || req.ChunkCoverage != nil)) {
			writePageError(w, errBadPage)
			return
		}
		readTopology := n.observationTopology
		if req.SupplierFence != nil {
			readTopology = func(ctx context.Context) (*meshTopology, error) {
				return n.supplierObservationTopology(ctx, req)
			}
		}
		n.serveObservation(w, r, replicaObservation, req.PageCursor, readTopology, func(ctx context.Context, top *meshTopology) (observation, error) {
			version := top.value.Version
			if req.TopologyVersion != 0 && req.TopologyVersion != version {
				return observation{}, errPageGone
			}
			var frame mesh.ReplicaFrame
			var err error
			if req.SupplierFence != nil {
				// serveObservation verifies the exact topology and member
				// together before and after the fenced page is encoded.
				frame, err = n.replicaFrameAt(ctx, top, req.ReplicaRequest)
			} else {
				frame, err = n.replicaFrame(ctx, req.ReplicaRequest)
			}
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
	readTopology func(context.Context) (*meshTopology, error), capture func(context.Context, *meshTopology) (observation, error),
) {
	ctx, cancel := n.observationContext(r.Context())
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
	top, err := readTopology(ctx)
	if err != nil {
		writePageError(w, err)
		return
	}
	var page observationPage
	if req.Cursor != "" {
		page, err = n.pages.next(scope, req, top)
	} else {
		page, err = n.pages.start(ctx, func(ctx context.Context) (observation, error) {
			state, err := capture(ctx, top)
			if err != nil {
				return observation{}, err
			}
			current, err := readTopology(ctx)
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
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	written, _ := w.Write(page.body)
	if scope == replicaObservation {
		n.load.wireBytes.Add(uint64(written))
	}
	if req.Cursor == "" && (written == 0 || ctx.Err() != nil) {
		n.pages.release(scope, page.cursor)
	}
}

func (n *Node) observationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, max(3*time.Second, n.observationBudget))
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
	case errors.Is(err, errPageResponseLimit):
		mesh.WriteError(w, http.StatusServiceUnavailable, "response_limit", "mesh response exceeds encoding limits")
	case errors.Is(err, mesh.ErrObservationLimits):
		mesh.WriteError(w, http.StatusServiceUnavailable, "observation_limit", "observation exceeds snapshot budget")
	default:
		writeResult(w, mesh.Empty{}, err)
	}
}
