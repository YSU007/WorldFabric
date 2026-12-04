package sandbox

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func (r *recoveryRun) startStandby(ctx context.Context) error {
	c := r.cluster
	if err := c.startWorker(&c.spare); err != nil {
		return err
	}
	err := c.wait(ctx, c.spare.process, func(probe context.Context) error {
		topology, err := c.spare.client.Topology(probe, c.config.World, c.config.Space)
		if err != nil {
			return err
		}
		node := topology.Nodes[0]
		if node.ID != c.spare.id || node.Role != "standby" || node.Ready == nil || !*node.Ready {
			return errors.New("candidate did not confirm its registered standby role")
		}
		r.result.Standby = &node
		return nil
	})
	if err != nil {
		return err
	}
	// Keep the original routing record inside the isolated experiment. The
	// stale-write assertion uses the normal mesh command handler.
	kv, err := authoritykv.NewEtcd([]string{"http://" + c.storageAddr}, c.http)
	if err != nil {
		return err
	}
	r.store, err = authority.New(kv, authority.Namespace(c.config.World, c.config.Space))
	if err != nil {
		return err
	}
	r.original, err = r.store.GetActive(ctx, r.entity)
	if err != nil {
		return err
	}
	if r.original.Authority.Node != c.west.id || r.original.Authority.Epoch != r.result.BeforeEpoch || r.original.Fencing == "" {
		return errors.New("missing canonical authority before standby takeover")
	}
	return nil
}

func (r *recoveryRun) waitPromotion(ctx context.Context) error {
	c := r.cluster
	err := c.wait(ctx, c.spare.process, func(probe context.Context) error {
		current, err := r.store.GetActive(probe, r.entity)
		if err != nil {
			return err
		}
		if current.Authority.Node != c.spare.id || current.Authority.Cell != r.original.Authority.Cell ||
			current.Authority.Epoch != r.result.BeforeEpoch+1 || current.State.ID != r.entity ||
			current.Fencing == r.original.Fencing || current.Authority.Endpoint != "http://"+c.spare.gameAddr {
			return errors.New("the standby has not acquired the canonical cell and entity with a fresh fence")
		}
		topology, err := c.spare.client.Topology(probe, c.config.World, c.config.Space)
		if err != nil {
			return err
		}
		if topology.AssignmentSource != "durable" || topology.Nodes[0].Role != "worker" ||
			!slices.ContainsFunc(topology.Cells, func(cell v1.Cell) bool {
				return cell.ID == r.original.Authority.Cell && cell.Worker == c.spare.id
			}) {
			return errors.New("the promoted assignment is not visible at the active Worker")
		}
		r.result.TopologyVersion = topology.TopologyVersion
		return nil
	})
	if err == nil {
		r.target = &c.spare
	}
	return err
}

func (r *recoveryRun) checkPromotionEvents(ctx context.Context) error {
	c := r.cluster
	return c.wait(ctx, c.spare.process, func(probe context.Context) error {
		topology, err := r.store.Topology(probe)
		if err != nil {
			return err
		}
		if topology.Version != r.result.TopologyVersion || topology.ChangeID == "" {
			return errors.New("durable topology did not retain the takeover change")
		}
		var verified []v1.Event
		for _, kind := range []string{runtimeevents.WorkerMembershipLost, runtimeevents.StandbyTakeover} {
			query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Worker: c.spare.id, Type: kind}
			page, err := c.spare.client.Events(probe, query)
			if err != nil {
				return err
			}
			if len(page.Events) != 1 || len(page.Gap) != 0 || page.More {
				return errors.New("missing complete native membership loss or takeover event")
			}
			event := page.Events[0]
			payload, ok := event.Payload.(map[string]any)
			if !ok || payload["subject"] != string(c.west.id) || payload["reason"] != "member_absent" ||
				event.CorrelationID != topology.ChangeID || event.TopologyVersion != topology.Version ||
				event.EventOrigin != v1.NativeRuntimeEvent || event.CellID != r.original.Authority.Cell || event.WorkerID != c.spare.id {
				return errors.New("native standby event does not match the canonical takeover")
			}
			verified = append(verified, event)
		}
		r.evidence.Events = append(r.evidence.Events, verified...)
		return nil
	})
}

func (r *recoveryRun) checkFencing(ctx context.Context) error {
	c := r.cluster
	previous := mesh.Identity{Node: r.original.Authority.Node, Incarnation: r.original.Authority.Incarnation}
	if err := r.store.CheckMember(ctx, previous); !errors.Is(err, authority.ErrNoMember) {
		return errors.New("the former primary incarnation still holds membership")
	}
	if err := c.startWorker(&c.west); err != nil {
		return err
	}
	if err := c.wait(ctx, c.west.process, func(probe context.Context) error {
		caps, err := c.west.client.Capabilities(probe)
		if err != nil {
			return err
		}
		if caps.WorldID != c.config.World || caps.InstanceID == r.caps.InstanceID || caps.WorkerID != c.west.id {
			return errors.New("the former primary did not restart in the isolated World")
		}
		return nil
	}); err != nil {
		return err
	}
	request := mesh.RoutedCommandV2{Authority: r.original.Authority, Fencing: r.original.Fencing,
		Request: mesh.CommandRequest{ID: "chaos-stale-write", Command: entity.Command{
			Target: r.entity, Kind: entity.SetComponent, Key: "stale-actor-write",
			Component: entity.Component{Public: true, Data: []byte("forbidden")},
		}},
	}
	err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/internal/v2/command", c.config.Secret, request, nil)
	var failure *mesh.HTTPError
	if !errors.As(err, &failure) || failure.Status != http.StatusConflict {
		return errors.New("the former primary did not reject the stale authority")
	}
	detail, err := c.spare.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil {
		return err
	}
	if detail.Components["stale-actor-write"] != nil || detail.AuthorityWorker != c.spare.id || detail.Epoch != r.result.AfterEpoch {
		return errors.New("stale actor request affected the active entity")
	}
	return nil
}
