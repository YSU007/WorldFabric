package slg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

type operation struct {
	mu       sync.Mutex
	digest   string
	apply    func(context.Context) error
	complete bool
}

// runOperation seals the first prepared command and reuses its exact data on
// an ambiguous result. The runtime participates in duplicate detection.
func (g *Game) runOperation(ctx context.Context, actor string, target foundation.EntityID, id string, intent any,
	prepare func(stableID, digest string) (func(context.Context) error, error),
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !validIdentity(actor) || target == 0 || !validIdentity(id) {
		return profile.ErrInput
	}
	raw, err := json.Marshal(intent)
	if err != nil {
		return profile.ErrInput
	}
	digest := hash(raw)
	key := "slg-" + hash([]byte(fmt.Sprintf("%d:%s:%d:%s", len(actor), actor, target, id)))

	g.mu.Lock()
	current := g.operations[key]
	g.mu.Unlock()
	if current == nil {
		apply, preparationErr := prepare(key, digest)
		g.mu.Lock()
		current = g.operations[key]
		if current == nil && preparationErr == nil {
			if len(g.operations) >= g.config.ActionHistory {
				g.mu.Unlock()
				return profile.ErrCapacity
			}
			current = &operation{digest: digest, apply: apply, complete: apply == nil}
			g.operations[key] = current
		}
		g.mu.Unlock()
		if current == nil {
			return preparationErr
		}
	}
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.digest != digest {
		return profile.ErrConflict
	}
	if current.complete {
		return nil
	}
	if err := current.apply(ctx); err != nil {
		return err
	}
	current.complete = true
	current.apply = nil
	return nil
}

func hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
