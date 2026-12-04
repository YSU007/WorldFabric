package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/scenario"
)

type handoffRun struct {
	*recoveryRun
	move             mesh.CommandRequest
	receiptAfterMove v1.Receipt
}

func (r *handoffRun) execution() scenario.Execution {
	r.retainTraces = true
	execution := r.recoveryRun.execution()
	execution.Steps = []scenario.Step{
		{ID: "environment", Name: "start isolated etcd, Coordinator and Workers", Kind: scenario.Setup, Execute: r.start},
		{ID: "checkpoint", Name: "commit source state and record the original durable receipt", Kind: scenario.Command, Execute: r.checkpoint},
		{ID: "handoff", Name: "move the canonical entity to the East Worker", Kind: scenario.Command, Execute: r.handoff},
		{ID: "native-stages", Name: "match per-Worker native stages to the exact durable commit", Kind: scenario.Await, Execute: r.observe},
		{ID: "verify-replay", Name: "retry through the original Worker and compare both durable receipts", Kind: scenario.AssertionStep, Execute: r.replay},
	}
	return execution
}

func (r *handoffRun) handoff(ctx context.Context) error {
	c := r.cluster
	r.move = mesh.CommandRequest{ID: "verify-managed-durable-handoff", Command: entity.Command{
		Target: r.entity, Kind: entity.Move, Vector: foundation.Vec2{X: 8},
	}}
	var target mesh.Authority
	if err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v2/command", c.config.ClientToken, r.move, &target); err != nil {
		return err
	}
	if target.Entity != r.entity || target.Node != c.east.id || target.Cell != "east" || target.Epoch != r.result.BeforeEpoch+1 {
		return fmt.Errorf("unexpected handoff authority: %+v", target)
	}
	r.result.AfterEpoch = target.Epoch
	return nil
}

func (r *handoffRun) observe(ctx context.Context) error {
	c := r.cluster
	return c.wait(ctx, c.east.process, func(ctx context.Context) error {
		detail, err := c.east.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
		if err != nil {
			return err
		}
		if detail.ID != r.entity || detail.SpatialCell != "east" || detail.AuthorityCell != "east" ||
			detail.AuthorityWorker != c.east.id || detail.Epoch != r.result.AfterEpoch || detail.Position.X != 8 {
			return errors.New("canonical East entity does not match the committed command")
		}
		receipt, err := c.east.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, r.move.ID)
		if err != nil {
			return err
		}
		if !receipt.Found || receipt.Outcome != "applied" || receipt.Epoch != detail.Epoch ||
			receipt.Version != detail.Version || receipt.Revision <= r.receipt.Revision {
			return errors.New("missing exact durable handoff receipt")
		}

		source, err := r.stages(ctx, &c.west, string(authority.Preparing), string(authority.Frozen), string(authority.Transferring),
			string(authority.Committing), string(authority.Committed))
		if err != nil {
			return err
		}
		destination, err := r.stages(ctx, &c.east, string(authority.TargetReady), string(authority.Forwarding))
		if err != nil {
			return err
		}
		first := source.Events[0]
		for _, published := range append(slices.Clone(source.Events), destination.Events...) {
			if published.MigrationID != first.MigrationID {
				return errors.New("source and destination stages do not refer to the same migration")
			}
		}
		commit := source.Events[len(source.Events)-1]
		payload, _ := commit.Payload.(map[string]any)
		if commit.Epoch != detail.Epoch || payload["revision"] != strconv.FormatInt(receipt.Revision, 10) {
			return errors.New("native Committed stage differs from the exact durable receipt")
		}

		trace, err := c.west.client.Trace(ctx, v1.TraceQuery{World: c.config.World, Space: c.config.Space, TraceID: commit.TraceID})
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool { return span.ID == commit.SpanID }) {
			return errors.New("the native commit did not resolve to a retained source Span")
		}
		r.evidence.Traces = append(r.evidence.Traces, trace)

		// Store each Worker sequence as read. There is no shared event order.
		r.evidence.Events = append(source.Events, destination.Events...)
		r.receiptAfterMove, r.result.MigrationID = receipt, first.MigrationID
		return nil
	})
}

func (r *handoffRun) stages(ctx context.Context, worker *workerNode, expected ...string) (v1.EventPage, error) {
	c := r.cluster
	page, err := worker.client.Events(ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space,
		Entity: r.entity, Worker: worker.id, Type: runtimeevents.HandoffStage, CommandID: r.move.ID})
	if err != nil {
		return v1.EventPage{}, err
	}
	if page.More || len(page.Gap) != 0 || len(page.Events) != len(expected) {
		return v1.EventPage{}, fmt.Errorf("%s retained %d handoff stages, expected %d", worker.id, len(page.Events), len(expected))
	}
	for i, event := range page.Events {
		payload, _ := event.Payload.(map[string]any)
		if payload["stage"] != expected[i] || event.MigrationID == "" || event.CommandID != r.move.ID ||
			event.EventOrigin != v1.NativeRuntimeEvent || event.EntityID != r.entity || event.SourceID != string(worker.id) ||
			event.SourceGeneration != page.Next.Generation || (i > 0 && event.Sequence <= page.Events[i-1].Sequence) {
			return v1.EventPage{}, fmt.Errorf("%s returned unexpected native handoff stage %s", worker.id, payload["stage"])
		}
	}
	return page, nil
}

func (r *handoffRun) replay(ctx context.Context) error {
	c := r.cluster
	var target mesh.Authority
	if err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v2/command", c.config.ClientToken, r.move, &target); err != nil {
		return err
	}
	if target.Entity != r.entity || target.Node != c.east.id || target.Epoch != r.result.AfterEpoch {
		return errors.New("retried command disagreed with committed authority")
	}
	for command, original := range map[string]v1.Receipt{checkpointCommand: r.receipt, r.move.ID: r.receiptAfterMove} {
		receipt, err := c.east.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, command)
		if err != nil || !receipt.SameOutcome(original) {
			return fmt.Errorf("replay changed durable receipt %q: %v", command, err)
		}
	}
	return nil
}
