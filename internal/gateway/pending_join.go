package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

// JoinRecoveryKeyHeader carries a client-generated secret for retrying a
// reservation. Callers must retain it through any lost join response.
const JoinRecoveryKeyHeader = "Join-Recovery-Key"

type pendingAdmission struct {
	game     profile.PendingJoinGame
	secret   []byte
	claimant string
}

type pendingSession struct {
	id        string
	deadline  time.Time
	attempted bool
	claimed   bool
}

type PendingJoinResponse struct {
	JoinResponse
	Deadline      time.Time `json:"deadline"`
	ClaimRequired bool      `json:"claim_required"`
}

func (g *Gateway) configurePendingAdmission() error {
	if g.config.JoinReserveTTL == 0 && len(g.config.JoinRecoverySecret) == 0 {
		return nil
	}
	game, ok := g.game.(profile.PendingJoinGame)
	if !ok || g.config.JoinReserveTTL <= 0 || len(g.config.JoinRecoverySecret) != sha256.Size {
		return errors.New("durable join needs a capable profile, a positive reservation TTL and a 32-byte secret")
	}
	var nonce [sha256.Size]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	g.admission = &pendingAdmission{
		game: game, secret: slices.Clone(g.config.JoinRecoverySecret),
		claimant: base64.RawURLEncoding.EncodeToString(nonce[:]),
	}
	g.routes.HandleFunc("POST /v2/join", g.joinPending)
	g.routes.HandleFunc("POST /v2/claim", g.sessionRoute(g.claimPending, true))
	return nil
}

func (a *pendingAdmission) credential(label string, key []byte) string {
	sum := hmac.New(sha256.New, a.secret)
	sum.Write([]byte(label))
	sum.Write(key)
	return base64.RawURLEncoding.EncodeToString(sum.Sum(nil))
}

func (g *Gateway) joinPending(w http.ResponseWriter, r *http.Request) {
	if !mesh.Authorized(r, g.config.JoinToken) {
		unauthorized(w)
		return
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(r.Header.Get(JoinRecoveryKeyHeader))
	if err != nil || len(raw) != sha256.Size {
		writeGameError(w, profile.ErrInput)
		return
	}
	var request profile.JoinRequest
	if !readRequest(w, r, &request) {
		return
	}
	id := "gateway-join:" + g.admission.credential("reserve-id/v1\x00", raw)
	token := g.admission.credential("session-token/v1\x00", raw)
	digest := sha256.Sum256([]byte(token))
	player, err := g.reservePendingSession(digest, id)
	if err != nil {
		writeGameError(w, err)
		return
	}
	defer func() {
		if player.entity == 0 {
			g.removeSession(digest, player)
		}
		<-player.gate
	}()
	grant, err := g.admission.game.CreatePendingJoin(r.Context(), id, request, g.config.JoinReserveTTL)
	if err != nil {
		writeGameError(w, err)
		return
	}
	if grant.Entity == 0 || grant.Deadline.IsZero() || (player.entity != 0 && player.entity != grant.Entity) {
		writeGameError(w, profile.ErrJoinUnavailable)
		return
	}
	switch grant.State {
	case profile.JoinExpired:
		g.removeSession(digest, player)
		writeGameError(w, profile.ErrJoinExpired)
		return
	case profile.JoinClaimed:
		if !player.pending.attempted {
			writeGameError(w, profile.ErrConflict)
			return
		}
	case profile.JoinPending:
	default:
		writeGameError(w, profile.ErrJoinUnavailable)
		return
	}
	player.pending.deadline = grant.Deadline
	g.mu.Lock()
	player.entity = grant.Entity
	g.mu.Unlock()
	mesh.WriteJSON(w, http.StatusOK, PendingJoinResponse{
		JoinResponse: JoinResponse{Token: token, Entity: grant.Entity},
		Deadline:     grant.Deadline, ClaimRequired: !player.pending.claimed,
	})
}

func (g *Gateway) reservePendingSession(digest [sha256.Size]byte, id string) (*session, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	player := g.sessions[digest]
	if player == nil {
		if len(g.sessions) >= g.config.MaxSessions {
			return nil, profile.ErrCapacity
		}
		player = &session{gate: make(chan struct{}, 1), pending: &pendingSession{id: id}}
		if g.observers != nil {
			player.observerRef = observerReference(digest)
		}
		g.sessions[digest] = player
	}
	if player.pending == nil || player.pending.id != id || player.expiring.Load() {
		return nil, profile.ErrConflict
	}
	select {
	case player.gate <- struct{}{}:
		return player, nil
	default:
		return nil, profile.ErrCapacity
	}
}

func (g *Gateway) claimPending(w http.ResponseWriter, r *http.Request, player *session, digest [sha256.Size]byte) {
	if r.ContentLength != 0 && !readRequest(w, r, new(mesh.Empty)) {
		return
	}
	if player.pending == nil {
		writeGameError(w, profile.ErrDenied)
		return
	}
	if err := g.confirmPending(r.Context(), player); err != nil {
		if errors.Is(err, profile.ErrJoinExpired) || errors.Is(err, profile.ErrConflict) {
			g.removeSession(digest, player)
		}
		writeGameError(w, err)
		return
	}
	complete(w, nil)
}

// confirmPending runs under the session gate. A retry after an uncertain
// response must use the claimant from this Gateway's original request.
func (g *Gateway) confirmPending(ctx context.Context, player *session) error {
	if player.pending.claimed {
		return nil
	}
	player.pending.attempted = true
	grant, err := g.admission.game.ClaimPendingJoin(ctx, player.pending.id, player.entity, g.admission.claimant)
	if err != nil {
		return err
	}
	if grant.Entity != player.entity || grant.State != profile.JoinClaimed {
		return profile.ErrJoinUnavailable
	}
	player.pending.claimed = true
	player.admissionSpan = telemetry.ReferenceSpan(ctx)
	player.lastActivity = g.now()
	if g.observers != nil {
		g.mu.Lock()
		g.registerObserverLocked(player)
		g.mu.Unlock()
	}
	return nil
}

func (g *Gateway) discardExpiredPending(ctx context.Context, candidate sessionCandidate) {
	player := candidate.player
	if g.now().Before(player.pending.deadline) {
		return
	}
	if !player.pending.attempted {
		g.removeSession(candidate.digest, player)
		return
	}
	// Look up first so housekeeping can reconcile a committed claim and
	// cannot take an unclaimed grant even if local and Worker clocks differ.
	grant, found, err := g.admission.game.LookupPendingJoin(ctx, player.pending.id)
	if err != nil {
		return
	}
	if !found || grant.State == profile.JoinExpired {
		g.removeSession(candidate.digest, player)
		return
	}
	if grant.State != profile.JoinClaimed {
		return
	}
	if err := g.confirmPending(ctx, player); err != nil {
		if errors.Is(err, profile.ErrJoinExpired) || errors.Is(err, profile.ErrConflict) {
			g.removeSession(candidate.digest, player)
		}
		return
	}
	player.expiring.Store(true)
	if err := g.leavePlayer(ctx, candidate.digest, player); err != nil {
		player.retryExpiryAt = g.now().Add(sessionRetryDelay)
	}
}
