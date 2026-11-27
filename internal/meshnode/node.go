// Package meshnode hosts one simulation cell and serves the mesh data plane.
package meshnode

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrPeerUnavailable = errors.New("required peer unavailable")
	ErrStaleAuthority  = errors.New("stale authority")
)

type Node struct {
	config     mesh.Config
	assignment mesh.Assignment
	member     mesh.Member
	directory  *meshdir.Client
	http       *http.Client
	space      *world.Space
	topology   *partition.Fixed
	public     interest.Region
	byCell     map[foundation.CellID]foundation.NodeID
	feed       *meshreplica.Feed
	cache      *meshreplica.Cache
	writes     sync.Mutex

	membersMu sync.Mutex
	members   map[foundation.NodeID]mesh.Member
	readAt    time.Time
	routesMu  sync.Mutex
	routes    map[foundation.EntityID]route
}

func New(ctx context.Context, config mesh.Config, id foundation.NodeID, endpoint, directoryURL string, client *http.Client) (*Node, error) {
	layout, err := config.Layout()
	if err != nil {
		return nil, err
	}
	var local mesh.Assignment
	byCell := make(map[foundation.CellID]foundation.NodeID, len(config.Assignments))
	for _, a := range config.Assignments {
		byCell[a.Cell] = a.Node
		if a.Node == id {
			local = a
		}
	}
	if local.Node == "" || !mesh.ValidEndpoint(endpoint) {
		return nil, world.ErrConfig
	}
	if client == nil {
		client = mesh.NewHTTPClient()
	}
	directory, err := meshdir.NewClient(directoryURL, config.Secret, client)
	if err != nil {
		return nil, err
	}
	w, err := world.New(world.Config{ID: config.World, Spaces: []world.SpaceConfig{{
		ID: config.Space, Cell: local.Cell, Bounds: local.Bounds, ChunkSize: config.ChunkSize, IndexSize: config.IndexSize,
		TickInterval: config.TickInterval, EventLimit: config.EventLimit,
	}}})
	if err != nil {
		return nil, err
	}
	space, _ := w.Space(config.Space)
	public, err := interest.Rectangle(local.Bounds)
	if err != nil {
		return nil, err
	}
	var boot [16]byte
	if _, err := rand.Read(boot[:]); err != nil {
		return nil, err
	}
	member := mesh.Member{Node: local.Node, Cell: local.Cell, Endpoint: endpoint, Incarnation: hex.EncodeToString(boot[:])}
	node := &Node{
		config: config, assignment: local, member: member, directory: directory, http: client, space: space,
		topology: layout, public: public, byCell: byCell, routes: make(map[foundation.EntityID]route),
		feed:  meshreplica.NewFeed(member.Incarnation, config.HistoryLimit),
		cache: meshreplica.NewCache(config.CacheLimit, config.CacheMaxAge),
	}
	if err := directory.Register(ctx, member); err != nil {
		return nil, err
	}
	return node, nil
}

func (n *Node) identity() mesh.Identity {
	return mesh.Identity{Node: n.member.Node, Incarnation: n.member.Incarnation}
}

func (n *Node) Close(ctx context.Context) error {
	return n.directory.Unregister(ctx, n.identity())
}

func (n *Node) Run(ctx context.Context) error {
	t := time.NewTicker(n.config.TickInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			if err := n.tick(ctx); err != nil {
				return err
			}
		}
	}
}

func (n *Node) tick(ctx context.Context) error {
	n.writes.Lock()
	defer n.writes.Unlock()
	if _, err := n.space.Step(ctx); err != nil {
		return err
	}
	return n.publish()
}

func (n *Node) Spawn(ctx context.Context, spec entity.Spec) (mesh.Authority, error) {
	if err := spec.Validate(); err != nil {
		return mesh.Authority{}, err
	}
	if !n.assignment.Bounds.Owns(spec.Position) {
		return mesh.Authority{}, world.ErrOutOfWorld
	}
	n.writes.Lock()
	defer n.writes.Unlock()
	a, err := n.directory.Allocate(ctx, n.identity())
	if err != nil {
		return mesh.Authority{}, err
	}
	if err := n.space.SpawnAssigned(ctx, a.Entity, spec); err != nil {
		n.release(ctx, a.Entity)
		return mesh.Authority{}, err
	}
	return a, n.publish()
}

func (n *Node) Apply(ctx context.Context, command entity.Command) error {
	if err := command.Validate(); err != nil {
		return err
	}
	if local, ok := n.space.Owner(command.Target); ok {
		return n.applyLocal(ctx, mesh.RoutedCommand{
			Authority: mesh.Authority{Entity: command.Target, Node: n.member.Node, Cell: local.Cell,
				Epoch: local.Epoch, Incarnation: n.member.Incarnation},
			Command: command,
		})
	}
	a, err := n.resolve(ctx, command.Target)
	if err != nil {
		return err
	}
	req := mesh.RoutedCommand{Authority: a, Command: command}
	if a.Node == n.member.Node {
		return n.applyLocal(ctx, req)
	}
	err = mesh.Call(ctx, n.http, a.Endpoint, "/internal/v1/apply", n.config.Secret, req, nil)
	if err != nil {
		n.forget(command.Target)
	}
	var status *mesh.HTTPError
	if err != nil && !errors.As(err, &status) {
		return fmt.Errorf("%w: %w", ErrPeerUnavailable, err)
	}
	return err
}

func (n *Node) applyLocal(ctx context.Context, request mesh.RoutedCommand) error {
	a := request.Authority
	if a.Node != n.member.Node || a.Cell != n.member.Cell || a.Incarnation != n.member.Incarnation ||
		a.Entity != request.Command.Target || a.Epoch == 0 {
		return ErrStaleAuthority
	}
	n.writes.Lock()
	defer n.writes.Unlock()
	local, exists := n.space.Owner(a.Entity)
	if !exists {
		return entity.ErrNotFound
	}
	if local.Epoch != a.Epoch {
		return ErrStaleAuthority
	}
	if err := n.space.Apply(ctx, request.Command); err != nil {
		return err
	}
	if request.Command.Kind == entity.Despawn {
		n.release(ctx, a.Entity)
	}
	return n.publish()
}

func (n *Node) release(ctx context.Context, id foundation.EntityID) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if err := n.directory.Release(cleanup, n.identity(), id); err != nil {
		slog.Warn("failed to remove inactive directory route", "entity", id, "error", err)
	}
}

// publish runs within writes and creates a boundary-filterable snapshot for
// the source's bounded delta feed. Fixed ownership starts at epoch one.
func (n *Node) publish() error {
	views, err := n.space.Query(n.public)
	if err != nil {
		return err
	}
	replicas := make([]ghost.Replica, len(views))
	for i, view := range views {
		replicas[i] = ghost.Replica{Owner: n.member.Cell, Epoch: 1, View: view}
	}
	return n.feed.Publish(replicas)
}
