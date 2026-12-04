package gateway

import (
	"context"
	"crypto/sha256"
	"time"
)

const (
	sessionCleanupTimeout = 300 * time.Millisecond
	sessionSweepBudget    = time.Second
	sessionRetryDelay     = time.Second
)

type sessionCandidate struct {
	digest [sha256.Size]byte
	player *session
}

// RunSessionExpiry reclaims idle sessions until ctx is canceled. It returns
// immediately when IdleTTL is disabled.
func (g *Gateway) RunSessionExpiry(ctx context.Context) {
	ttl := g.config.IdleTTL
	if reserve := g.config.JoinReserveTTL; reserve > 0 && (ttl == 0 || reserve < ttl) {
		ttl = reserve
	}
	if ttl == 0 {
		return
	}
	interval := max(50*time.Millisecond, min(ttl/4, time.Second))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.expireIdle(ctx)
		}
	}
}

// markExpired permanently invalidates an expired token. The caller holds the
// session gate so housekeeping cannot race an admitted request.
func (g *Gateway) markExpired(player *session) bool {
	if player.expiring.Load() {
		return true
	}
	if g.now().Before(player.lastActivity.Add(g.config.IdleTTL)) {
		return false
	}
	player.expiring.Store(true)
	return true
}

func (g *Gateway) expireIdle(ctx context.Context) {
	if g.config.IdleTTL == 0 && g.admission == nil {
		return
	}
	g.mu.RLock()
	candidates := make([]sessionCandidate, 0, len(g.sessions))
	for digest, player := range g.sessions {
		if player.entity != 0 {
			candidates = append(candidates, sessionCandidate{digest, player})
		}
	}
	g.mu.RUnlock()

	sweep, cancel := context.WithTimeout(ctx, sessionSweepBudget)
	defer cancel()
	for _, candidate := range candidates {
		if sweep.Err() != nil {
			return
		}
		g.expireSession(sweep, candidate)
	}
}

func (g *Gateway) expireSession(ctx context.Context, candidate sessionCandidate) {
	player := candidate.player
	select {
	case player.gate <- struct{}{}:
		defer func() { <-player.gate }()
	default:
		return
	}
	if !g.hasSession(candidate.digest, player) || g.now().Before(player.retryExpiryAt) {
		return
	}
	if player.pending != nil && !player.pending.claimed {
		attempt, cancel := context.WithTimeout(ctx, sessionCleanupTimeout)
		defer cancel()
		g.discardExpiredPending(attempt, candidate)
		return
	}
	if !player.expiring.Load() && (g.config.IdleTTL == 0 || !g.markExpired(player)) {
		return
	}
	g.releaseObservation(ctx, candidate.digest, player, "idle_timeout")
	// Leave uses the profile's stable per-entity operation ID. Keep the token
	// closed and its slot reserved until the backend confirms removal.
	attempt, cancel := context.WithTimeout(ctx, sessionCleanupTimeout)
	defer cancel()
	if err := g.leavePlayer(attempt, candidate.digest, player); err != nil {
		player.retryExpiryAt = g.now().Add(sessionRetryDelay)
	}
}
