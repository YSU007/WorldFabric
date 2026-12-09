// Package gateway binds session credentials to player identities and projects
// game observations onto reliable and replaceable streams.
package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/runtimeevents"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

const maxRequestBytes = 16 << 10

// DefaultMaxEntities is the default number of visible entities per session.
const DefaultMaxEntities = 512

// Config sets in-memory session limits. IdleTTL zero disables idle expiry.
// RunSessionExpiry performs cleanup when expiry is enabled.
type Config struct {
	JoinToken           string
	MeshScope           MeshScope
	MaxSessions         int
	MaxEntities         int
	MaxFrameBytes       int
	IdleTTL             time.Duration
	JoinReserveTTL      time.Duration
	JoinRecoverySecret  []byte
	RetainRemoteRegions bool
	CaptureObservations bool
}

// MeshScope names the configured durable world and space. Local gateways leave
// it empty and do not expose a scope route.
type MeshScope struct {
	World foundation.WorldID `json:"world"`
	Space foundation.SpaceID `json:"space"`
}

type Gateway struct {
	game              profile.PlayerGame
	observationGame   profile.ObservationGame
	config            Config
	routes            *http.ServeMux
	now               func() time.Time
	admission         *pendingAdmission
	observationEvents *runtimeevents.Journal

	mu              sync.RWMutex
	sessions        map[[sha256.Size]byte]*session
	observers       map[foundation.EntityID]*session
	observerCenters map[foundation.EntityID]*session
}

type session struct {
	entity        foundation.EntityID
	gate          chan struct{}
	stream        replicaStream
	pending       *pendingSession
	observer      profile.Observer
	admissionSpan telemetry.SpanReference
	projection    profile.PlayerObserverSample
	observerRef   string

	// Set lastActivity before publishing the entity, then hold the session gate
	// for activity and retry updates. Expired tokens are rejected while cleanup
	// holds the gate across a backend request.
	lastActivity  time.Time
	retryExpiryAt time.Time
	expiring      atomic.Bool
}

func New(game profile.PlayerGame, config Config) (*Gateway, error) {
	if config.MaxSessions == 0 {
		config.MaxSessions = 1024
	}
	if config.MaxEntities == 0 {
		config.MaxEntities = DefaultMaxEntities
	}
	if config.MaxFrameBytes == 0 {
		config.MaxFrameBytes = 256 << 10
	}
	if game == nil || config.JoinToken == "" || config.JoinToken != strings.TrimSpace(config.JoinToken) ||
		(config.MeshScope.World == "") != (config.MeshScope.Space == "") ||
		config.MaxSessions < 1 || config.MaxEntities < 1 || config.IdleTTL < 0 ||
		config.MaxFrameBytes < 1 || config.MaxFrameBytes > mesh.MaxBody {
		return nil, errors.New("invalid gateway configuration")
	}
	g := &Gateway{
		game: game, config: config, routes: http.NewServeMux(), now: time.Now,
		sessions: make(map[[sha256.Size]byte]*session),
	}
	if config.CaptureObservations {
		g.observationEvents = new(runtimeevents.Journal)
		g.observers = make(map[foundation.EntityID]*session)
		if g.HasPlayerObserverSamples() {
			g.observerCenters = make(map[foundation.EntityID]*session)
		}
	}
	if config.RetainRemoteRegions {
		var ok bool
		g.observationGame, ok = game.(profile.ObservationGame)
		if !ok {
			return nil, errors.New("game does not support retained regional observations")
		}
	}
	g.routes.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		mesh.WriteJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	if config.MeshScope.World != "" {
		g.routes.HandleFunc("GET /v1/scope", g.scope)
	}
	if err := g.configurePendingAdmission(); err != nil {
		return nil, err
	}
	g.routes.HandleFunc("POST /v1/join", g.join)
	g.routes.HandleFunc("POST /v1/input", g.withSession(g.input))
	g.routes.HandleFunc("POST /v1/strike", g.withSession(g.strike))
	g.routes.HandleFunc("POST /v1/observe", g.withSession(g.observe))
	g.routes.HandleFunc("POST /v1/leave", g.withSession(g.leave))
	return g, nil
}

func (g *Gateway) scope(w http.ResponseWriter, r *http.Request) {
	if !mesh.Authorized(r, g.config.JoinToken) {
		unauthorized(w)
		return
	}
	mesh.WriteJSON(w, http.StatusOK, g.config.MeshScope)
}

// SessionCount returns the number of admitted sessions, including active joins.
func (g *Gateway) SessionCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.sessions)
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	g.routes.ServeHTTP(w, r)
}

type JoinResponse struct {
	Token  string              `json:"token"`
	Entity foundation.EntityID `json:"entity"`
}

func (g *Gateway) join(w http.ResponseWriter, r *http.Request) {
	if !mesh.Authorized(r, g.config.JoinToken) {
		unauthorized(w)
		return
	}
	var request profile.JoinRequest
	if !readRequest(w, r, &request) {
		return
	}
	token, digest, player, err := g.reserveSession()
	if err != nil {
		writeGameError(w, err)
		return
	}
	id, err := g.game.Join(r.Context(), request)
	if err != nil || id == 0 {
		g.removeSession(digest, player)
		writeGameError(w, err)
		return
	}
	if g.config.IdleTTL > 0 {
		player.lastActivity = g.now()
	}
	telemetry.BindHTTPEntity(r.Context(), uint64(id))
	admission := telemetry.ReferenceSpan(r.Context())
	g.mu.Lock()
	player.admissionSpan = admission
	player.entity = id
	if g.observers != nil {
		g.registerObserverLocked(player)
	}
	g.mu.Unlock()
	mesh.WriteJSON(w, http.StatusOK, JoinResponse{Token: token, Entity: id})
}

func (g *Gateway) reserveSession() (string, [sha256.Size]byte, *session, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.sessions) >= g.config.MaxSessions {
		return "", [sha256.Size]byte{}, nil, profile.ErrCapacity
	}
	for {
		var entropy [sha256.Size]byte
		if _, err := rand.Read(entropy[:]); err != nil {
			return "", [sha256.Size]byte{}, nil, err
		}
		token := base64.RawURLEncoding.EncodeToString(entropy[:])
		digest := sha256.Sum256([]byte(token))
		if _, exists := g.sessions[digest]; exists {
			continue
		}
		player := &session{gate: make(chan struct{}, 1)}
		if g.observers != nil {
			player.observerRef = observerReference(digest)
		}
		g.sessions[digest] = player
		return token, digest, player, nil
	}
}

type sessionHandler func(http.ResponseWriter, *http.Request, *session, [sha256.Size]byte)

func (g *Gateway) withSession(handler sessionHandler) http.HandlerFunc {
	return g.sessionRoute(handler, false)
}

func (g *Gateway) sessionRoute(handler sessionHandler, acceptsPending bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !bearer || len(token) != base64.RawURLEncoding.EncodedLen(sha256.Size) {
			unauthorized(w)
			return
		}
		digest := sha256.Sum256([]byte(token))
		g.mu.RLock()
		player := g.sessions[digest]
		ready := player != nil && player.entity != 0 && !player.expiring.Load()
		g.mu.RUnlock()
		if !ready {
			unauthorized(w)
			return
		}
		select {
		case player.gate <- struct{}{}:
			defer func() { <-player.gate }()
		default:
			if player.expiring.Load() {
				unauthorized(w)
			} else {
				mesh.WriteError(w, http.StatusTooManyRequests, "session_busy", "session request already in progress")
			}
			return
		}
		// A leave may have removed this record before the gate was acquired.
		if !g.hasSession(digest, player) {
			unauthorized(w)
			return
		}
		unclaimed := player.pending != nil && !player.pending.claimed
		if unclaimed && !acceptsPending {
			mesh.WriteError(w, http.StatusConflict, "join_claim_required", "claim the reserved player before sending actions")
			return
		}
		if !unclaimed && g.config.IdleTTL > 0 && g.markExpired(player) {
			g.releaseObservation(r.Context(), player, "idle_timeout")
			unauthorized(w)
			return
		}
		telemetry.BindHTTPEntity(r.Context(), uint64(player.entity))
		handler(w, r, player, digest)
		if !unclaimed && g.config.IdleTTL > 0 {
			player.lastActivity = g.now()
		}
	}
}

func (g *Gateway) input(w http.ResponseWriter, r *http.Request, player *session, _ [sha256.Size]byte) {
	var request profile.InputRequest
	if readRequest(w, r, &request) {
		complete(w, g.game.Input(r.Context(), player.entity, request))
	}
}

func (g *Gateway) strike(w http.ResponseWriter, r *http.Request, player *session, _ [sha256.Size]byte) {
	var request profile.StrikeRequest
	if readRequest(w, r, &request) {
		complete(w, g.game.Strike(r.Context(), player.entity, request))
	}
}

func (g *Gateway) leave(w http.ResponseWriter, r *http.Request, player *session, digest [sha256.Size]byte) {
	if r.ContentLength != 0 && !readRequest(w, r, new(mesh.Empty)) {
		return
	}
	complete(w, g.leavePlayer(r.Context(), digest, player))
}

func (g *Gateway) leavePlayer(ctx context.Context, digest [sha256.Size]byte, player *session) error {
	if err := g.game.Leave(ctx, player.entity); err != nil && !errors.Is(err, entity.ErrNotFound) {
		return err
	}
	g.releaseObservation(ctx, player, "player_left")
	g.removeSession(digest, player)
	return nil
}

func (g *Gateway) hasSession(digest [sha256.Size]byte, player *session) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.sessions[digest] == player
}

func (g *Gateway) removeSession(digest [sha256.Size]byte, player *session) {
	g.mu.Lock()
	if g.sessions[digest] == player {
		delete(g.sessions, digest)
		if g.observers[player.entity] == player {
			delete(g.observers, player.entity)
			delete(g.observerCenters, player.entity)
		}
	}
	g.mu.Unlock()
}

func unauthorized(w http.ResponseWriter) {
	mesh.WriteError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid authorization")
}

func readRequest[T any](w http.ResponseWriter, r *http.Request, target *T) bool {
	if r.ContentLength > maxRequestBytes {
		mesh.WriteError(w, http.StatusRequestEntityTooLarge, "request_limit", "request exceeds byte limit")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var value *T
	err := decoder.Decode(&value)
	var trailing any
	if err == nil {
		switch tail := decoder.Decode(&trailing); tail {
		case nil:
			err = errors.New("trailing request value")
		case io.EOF:
		default:
			err = tail
		}
	}
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		mesh.WriteError(w, http.StatusRequestEntityTooLarge, "request_limit", "request exceeds byte limit")
	case err != nil || value == nil:
		mesh.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid request")
	default:
		*target = *value
		return true
	}
	return false
}

func complete(w http.ResponseWriter, err error) {
	if err != nil {
		writeGameError(w, err)
		return
	}
	mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
}

func writeGameError(w http.ResponseWriter, err error) {
	var response *mesh.HTTPError
	status := http.StatusServiceUnavailable
	switch {
	case errors.Is(err, profile.ErrUnavailable):
		status = http.StatusServiceUnavailable
	case errors.Is(err, profile.ErrInput), errors.Is(err, entity.ErrInvalid):
		status = http.StatusBadRequest
	case errors.Is(err, profile.ErrJoinExpired):
		status = http.StatusGone
	case errors.Is(err, profile.ErrDenied):
		status = http.StatusForbidden
	case errors.Is(err, entity.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, profile.ErrConflict), errors.Is(err, entity.ErrVersionConflict):
		status = http.StatusConflict
	case errors.Is(err, profile.ErrCapacity):
		status = http.StatusTooManyRequests
	case errors.As(err, &response):
		status = response.Status
	}
	switch status {
	case http.StatusBadRequest:
		mesh.WriteError(w, status, "invalid_action", "invalid player action")
	case http.StatusForbidden:
		mesh.WriteError(w, status, "denied", "player action is unavailable")
	case http.StatusGone:
		mesh.WriteError(w, status, "join_expired", "player reservation expired")
	case http.StatusNotFound:
		mesh.WriteError(w, status, "entity_missing", "entity is unavailable")
	case http.StatusConflict:
		mesh.WriteError(w, status, "conflict", "player action conflicts with current state")
	case http.StatusTooManyRequests:
		mesh.WriteError(w, status, "capacity", "gateway or game capacity reached")
	default:
		mesh.WriteError(w, http.StatusServiceUnavailable, "unavailable", "game is temporarily unavailable")
	}
}
