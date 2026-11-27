package meshnode

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

type route struct {
	authority mesh.Authority
	freshAt   time.Time
}

func (n *Node) resolve(ctx context.Context, id foundation.EntityID) (mesh.Authority, error) {
	n.routesMu.Lock()
	cached, found := n.routes[id]
	n.routesMu.Unlock()
	if found && time.Since(cached.freshAt) < n.config.CacheMaxAge {
		return cached.authority, nil
	}
	a, err := n.directory.Resolve(ctx, id)
	if err != nil {
		return mesh.Authority{}, err
	}
	n.routesMu.Lock()
	if len(n.routes) >= n.config.CacheLimit {
		clear(n.routes)
	}
	n.routes[id] = route{authority: a, freshAt: time.Now()}
	n.routesMu.Unlock()
	return a, nil
}

func (n *Node) forget(id foundation.EntityID) {
	n.routesMu.Lock()
	defer n.routesMu.Unlock()
	delete(n.routes, id)
}
