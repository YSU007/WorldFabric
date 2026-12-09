package sandbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/scenario"
)

type LinkReport struct {
	Delays                uint64 `json:"delayedCalls,string"`
	Interruptions         uint64 `json:"interruptedCalls,string"`
	ConfiguredDelayNS     uint64 `json:"configuredDelayNs,string"`
	ObservedDelayNS       uint64 `json:"observedCommandNs,string"`
	UnavailableHTTPStatus int    `json:"unavailableHttpStatus"`
}

type linkRun struct {
	*recoveryRun
	interrupted mesh.CommandRequest
	moveReceipt v1.Receipt
}

func (r *linkRun) execution() scenario.Execution {
	return scenario.Execution{
		Steps: []scenario.Step{
			{ID: "environment", Name: "start isolated Workers and the registered East command link", Kind: scenario.Setup,
				Execute: func(ctx context.Context) error { return r.startLinked(ctx, true, 0) }},
			{ID: "target", Name: "create an East entity through its real Worker", Kind: scenario.Setup, Execute: r.targetEast},
			{ID: "delay", Name: "delay the routed command and verify its real reply", Kind: scenario.Command, Execute: r.delay},
			{ID: "interrupt", Name: "interrupt the routed command without stopping either Worker", Kind: scenario.Command, Execute: r.disconnect},
			{ID: "failure-trace", Name: "match the original command, observation gap and failed RPC Span", Kind: scenario.AssertionStep, Execute: r.failureTrace},
			{ID: "restore", Name: "restore the link and retry the same command and receipt", Kind: scenario.AssertionStep, Execute: r.restore},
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

func (r *linkRun) targetEast(ctx context.Context) error {
	c := r.cluster
	var created mesh.Authority
	entitySpec := entity.Spec{Kind: "chaos-link-checkpoint", Position: foundation.Vec2{X: 8}}
	if err := mesh.Call(ctx, c.http, "http://"+c.east.gameAddr, "/v1/spawn", c.config.ClientToken, entitySpec, &created); err != nil {
		return err
	}
	if created.Entity == 0 || created.Node != c.east.id || created.Epoch == 0 {
		return errors.New("sandbox target did not have East authority")
	}
	r.entity, r.evidence.EntityID, r.result.BeforeEpoch = created.Entity, created.Entity, created.Epoch
	r.result.Link = &LinkReport{ConfiguredDelayNS: uint64(commandDelay)}
	return nil
}

func (r *linkRun) move(ctx context.Context, command mesh.CommandRequest) (mesh.Authority, error) {
	c := r.cluster
	var authority mesh.Authority
	err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v2/command", c.config.ClientToken, command, &authority)
	return authority, err
}

func (r *linkRun) delay(ctx context.Context) error {
	relay := r.cluster.ready
	relay.commandMode.Store(uint32(linkDelayed))
	defer relay.commandMode.Store(uint32(linkOnline))
	start := time.Now()
	reply, err := r.move(ctx, mesh.CommandRequest{ID: "chaos-link-delay", Command: entity.Command{
		Target: r.entity, Kind: entity.Move, Vector: foundation.Vec2{X: 9},
	}})
	elapsed := time.Since(start)
	if err != nil {
		return err
	}
	delays := relay.delayed.Load()
	if delays == 0 || elapsed < commandDelay || reply.Entity != r.entity || reply.Node != r.cluster.east.id || reply.Epoch != r.result.BeforeEpoch {
		return errors.New("delayed response did not verify the established authority")
	}
	r.result.Link.Delays, r.result.Link.ObservedDelayNS = delays, uint64(elapsed)
	return nil
}

func (r *linkRun) disconnect(ctx context.Context) error {
	c := r.cluster
	r.interrupted = mesh.CommandRequest{ID: "chaos-link-interruption", Command: entity.Command{
		Target: r.entity, Kind: entity.Move, Vector: foundation.Vec2{X: 11},
	}}
	c.ready.commandMode.Store(uint32(linkInterrupted))
	stopped := time.Now()
	stoppingAt := stopped.UTC()
	r.stopped, r.result.StoppedAt = stopped, &stoppingAt
	_, err := r.move(ctx, r.interrupted)
	var status *mesh.HTTPError
	interruptions := c.ready.interrupted.Load()
	if !errors.As(err, &status) || status.Status != http.StatusServiceUnavailable || interruptions == 0 {
		return fmt.Errorf("interrupted command did not produce a real retryable failure: %v", err)
	}
	r.result.Link.Interruptions, r.result.Link.UnavailableHTTPStatus = interruptions, status.Status
	detected := time.Now()
	at := detected.UTC()
	r.result.DetectedAt, r.result.DetectionNS = &at, uint64(detected.Sub(stopped))
	for _, node := range []*workerNode{&c.west, &c.east} {
		if err := c.checkWorker(ctx, node); err != nil {
			return err
		}
	}
	detail, err := c.east.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil || detail.Position.X != 9 || detail.Epoch != r.result.BeforeEpoch {
		return fmt.Errorf("interrupted command changed an available destination: %v", err)
	}
	receipt, err := c.east.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, r.interrupted.ID)
	if err != nil || receipt.Found {
		return fmt.Errorf("interrupted command unexpectedly produced a durable receipt: %v", err)
	}
	return nil
}

func (r *linkRun) failureTrace(ctx context.Context) error {
	c := r.cluster
	events, err := c.west.client.Events(ctx, v1.EventQuery{World: c.config.World, Space: c.config.Space,
		Worker: c.west.id, Entity: r.entity, Type: runtimeevents.CommandAccepted, CommandID: r.interrupted.ID, Limit: v1.MaxEventPage})
	if err != nil || events.More || !slices.Contains(events.Gap, "capture_incomplete") || len(events.Events) != 1 {
		return fmt.Errorf("missing native command intake or transport coverage gap: %d events, %v: %v", len(events.Events), events.Gap, err)
	}
	event := events.Events[0]
	if event.EventOrigin != v1.NativeRuntimeEvent || event.TraceID == "" {
		return errors.New("command intake did not contain a native Trace ID")
	}
	report, err := c.west.client.Trace(ctx, v1.TraceQuery{World: c.config.World, Space: c.config.Space, TraceID: event.TraceID})
	if err != nil {
		return err
	}
	failedRPC := slices.ContainsFunc(report.Spans, func(span v1.TraceSpan) bool {
		return span.Kind == 3 && span.Error && span.Name == "POST" && span.HTTPStatus == 0 && span.ParentID == event.SpanID
	})
	failedCommand := slices.ContainsFunc(report.Spans, func(span v1.TraceSpan) bool {
		return span.ID == event.SpanID && span.Error && span.HTTPStatus == http.StatusServiceUnavailable
	})
	if !failedRPC || !failedCommand {
		return errors.New("retained Trace does not include the failed command and Worker RPC")
	}
	r.evidence.Events = append(r.evidence.Events, event)
	r.result.ObservedGaps = append(r.result.ObservedGaps, events.Gap...)
	r.result.FailureTrace = &report
	return nil
}

func (r *linkRun) restore(ctx context.Context) error {
	c := r.cluster
	c.ready.commandMode.Store(uint32(linkOnline))
	for range 2 {
		result, err := r.move(ctx, r.interrupted)
		if err != nil || result.Node != c.east.id || result.Entity != r.entity || result.Epoch != r.result.BeforeEpoch {
			return fmt.Errorf("restored link did not acknowledge the original command: %v", err)
		}
		receipt, err := c.east.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, r.interrupted.ID)
		if err != nil || !receipt.Found || receipt.Outcome != "applied" || receipt.Epoch != r.result.BeforeEpoch || receipt.Revision == 0 {
			return fmt.Errorf("restored command has no durable receipt: %v", err)
		}
		if r.moveReceipt.Found && !receipt.SameOutcome(r.moveReceipt) {
			return errors.New("replay after link restoration changed the durable receipt")
		}
		r.moveReceipt = receipt
	}
	detail, err := c.east.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil || detail.Position.X != 11 || detail.Epoch != r.result.BeforeEpoch {
		return fmt.Errorf("authority or state is inconsistent after the restored command: %v", err)
	}
	r.result.AfterEpoch = detail.Epoch
	now := time.Now()
	recovered := now.UTC()
	r.result.RecoveredAt, r.result.OutageNS = &recovered, uint64(now.Sub(r.stopped))
	return nil
}
