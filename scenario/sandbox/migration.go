package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/scenario"
)

type migrationRun struct {
	*recoveryRun
	move        mesh.CommandRequest
	moveReceipt v1.Receipt
}

func (r *migrationRun) execution() scenario.Execution {
	return scenario.Execution{
		Steps: []scenario.Step{
			{ID: "environment", Name: "start isolated etcd, Coordinator, Workers and the East relay", Kind: scenario.Setup, Execute: r.start},
			{ID: "checkpoint", Name: "commit source state before handoff", Kind: scenario.Command, Execute: r.checkpoint},
			{ID: "source-failure", Name: "hold the accepted Ready reply and stop the source Worker", Kind: scenario.Command, Execute: r.stopSource},
			{ID: "destination-recovery", Name: "verify destination commits without a source or client retry", Kind: scenario.Await, Execute: r.destination},
			{ID: "restart-source", Name: "restart the original managed source Worker", Kind: scenario.Command, Execute: r.restart},
			{ID: "verify-retry", Name: "verify reconnection and an unchanged durable retry receipt", Kind: scenario.AssertionStep, Execute: r.retry},
		},
		InstanceID: func() string {
			if r.cluster == nil {
				return ""
			}
			return r.cluster.id
		},
		Evidence: func() *scenario.RuntimeEvidence { return r.evidence },
		Cleanup: func(context.Context) error {
			if r.cluster != nil {
				return r.cluster.close()
			}
			return nil
		},
	}
}

func (r *migrationRun) start(ctx context.Context) error { return r.startLinked(ctx, false, 0) }

func (r *recoveryRun) startLinked(ctx context.Context, retainTraces bool, tileDepth uint8) error {
	if r.binaries.dir == "" {
		return fmt.Errorf("%w: sandbox binaries", scenario.ErrUnsupported)
	}
	c, err := newCluster(ctx, r.binaries, false)
	if err != nil {
		return err
	}
	r.cluster, r.target = c, &c.west
	c.retainTraces = retainTraces
	if tileDepth != 0 {
		c.config.SpatialTileDepth = tileDepth
		if err := c.writeMeshConfig(); err != nil {
			return err
		}
	}
	r.evidence = &scenario.RuntimeEvidence{WorldID: c.config.World, SpaceID: c.config.Space}
	if err := c.startReadyRelay(); err != nil {
		return err
	}
	return c.startServices(ctx)
}

func (r *migrationRun) stopSource(ctx context.Context) error {
	c := r.cluster
	r.move = mesh.CommandRequest{ID: "chaos-move-after-ready", Command: entity.Command{
		Target: r.entity, Kind: entity.Move, Vector: foundation.Vec2{X: 8},
	}}
	c.ready.armed.Store(true)
	defer close(c.ready.release)

	command, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- mesh.Call(command, c.http, "http://"+c.west.gameAddr, "/v2/command", c.config.ClientToken, r.move, nil)
	}()
	var ready, stopping time.Time
	select {
	case ready = <-c.ready.reached:
		marked := ready.UTC()
		r.result.MigrationReadyAt = &marked
		stopping = time.Now()
	case err := <-done:
		return fmt.Errorf("source request ended before the destination Ready response: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := r.crash(ctx); err != nil {
		return err
	}
	if r.stopped.Before(ready) || r.stopped.Before(stopping) {
		return errors.New("source stopped outside the recorded Ready window")
	}
	select {
	case err := <-done:
		if err == nil {
			return errors.New("client unexpectedly received a completed command from the stopped source")
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func (r *migrationRun) destination(ctx context.Context) error {
	c := r.cluster
	if _, err := c.west.client.Capabilities(ctx); !errors.Is(err, v1.ErrUnavailable) {
		return fmt.Errorf("source Worker is still reachable: %v", err)
	}
	now := time.Now()
	detected := now.UTC()
	r.result.DetectedAt = &detected
	r.result.DetectionNS = uint64(now.Sub(r.stopped))
	return c.wait(ctx, c.east.process, func(probe context.Context) error {
		detail, err := c.east.client.Entity(probe, c.config.World, c.config.Space, r.entity)
		if err != nil {
			return err
		}
		if detail.ID != r.entity || detail.AuthorityWorker != c.east.id || detail.Epoch != r.result.BeforeEpoch+1 || detail.Position.X != 8 {
			return errors.New("destination has not recovered the accepted handoff")
		}
		receipt, err := c.east.client.Receipt(probe, c.config.World, c.config.Space, r.entity, r.move.ID)
		if err != nil {
			return err
		}
		if !receipt.Found || receipt.Outcome != "applied" || receipt.Epoch != detail.Epoch || receipt.Revision == 0 {
			return errors.New("destination is missing the autonomous commit receipt")
		}
		stages, id, err := r.handoffEvents(probe)
		if err != nil {
			return err
		}
		topology, err := c.east.client.Topology(probe, c.config.World, c.config.Space)
		if err != nil || len(topology.Nodes) == 0 || topology.Nodes[0].Ready == nil || !*topology.Nodes[0].Ready {
			return fmt.Errorf("destination readiness is unavailable: %v", err)
		}
		r.evidence.Events = append(r.evidence.Events, stages...)
		r.moveReceipt, r.result.MigrationID, r.result.AfterEpoch = receipt, id, detail.Epoch
		r.result.Survivor = &topology.Nodes[0]
		recovered := time.Now()
		r.result.OutageNS = uint64(recovered.Sub(r.stopped))
		at := recovered.UTC()
		r.result.RecoveredAt = &at
		return nil
	})
}

func (r *migrationRun) handoffEvents(ctx context.Context) ([]v1.Event, string, error) {
	c := r.cluster
	query := v1.EventQuery{World: c.config.World, Space: c.config.Space, Entity: r.entity, Type: runtimeevents.HandoffStage,
		CommandID: r.move.ID, Limit: v1.MaxEventPage}
	page, err := c.east.client.Events(ctx, query)
	if err != nil {
		return nil, "", err
	}
	if page.More || len(page.Gap) != 0 {
		return nil, "", errors.New("destination did not retain the relevant handoff events")
	}
	var id string
	found := make(map[string]bool)
	for _, event := range page.Events {
		data, ok := event.Payload.(map[string]any)
		if !ok || event.EventOrigin != v1.NativeRuntimeEvent || event.MigrationID == "" || id != "" && event.MigrationID != id {
			return nil, "", errors.New("destination returned inconsistent native handoff evidence")
		}
		stage, _ := data["stage"].(string)
		id, found[stage] = event.MigrationID, true
	}
	if !found[string(authority.TargetReady)] || !found[string(authority.Committed)] {
		return nil, "", errors.New("destination did not record both Ready and Commit")
	}
	return page.Events, id, nil
}

func (r *migrationRun) retry(ctx context.Context) error {
	c := r.cluster
	var response mesh.Authority
	if err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v2/command", c.config.ClientToken, r.move, &response); err != nil {
		return err
	}
	if response.Entity != r.entity || response.Node != c.east.id || response.Epoch != r.result.AfterEpoch {
		return errors.New("retry through the restarted source disagrees with recovered authority")
	}
	receipt, err := c.east.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, r.move.ID)
	if err != nil || !receipt.SameOutcome(r.moveReceipt) {
		return fmt.Errorf("retry changed the autonomous commit receipt: %v", err)
	}
	query := r.query("")
	query.After = r.cursor
	page, err := c.west.client.Events(ctx, query)
	if err != nil || page.Next.Generation == r.cursor.Generation || !slices.Contains(page.Gap, "generation_changed") {
		return fmt.Errorf("restarted source did not require an event resync: %v", err)
	}
	r.result.ObservedGaps = append(r.result.ObservedGaps, page.Gap...)
	topology, err := c.west.client.Topology(ctx, c.config.World, c.config.Space)
	if err != nil || len(topology.Nodes) == 0 || topology.Nodes[0].InstanceID == r.caps.InstanceID {
		return fmt.Errorf("restarted source instance is unavailable: %v", err)
	}
	r.result.Recovered = &topology.Nodes[0]
	return nil
}
