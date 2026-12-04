package sandbox

import (
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

const recoveredTimer = "chaos-durable-timer"
const timerComponent = "chaos-result"

func (r *recoveryRun) scheduleTimer(ctx context.Context) error {
	c := r.cluster
	delay := 4 * time.Second
	if r.standby {
		delay = 6 * time.Second
	}
	r.timer = mesh.TimerRequest{
		ID: recoveredTimer, At: time.Now().UTC().Add(delay),
		Command: entity.Command{Target: r.entity, Kind: entity.SetComponent, Key: timerComponent,
			Component: entity.Component{Public: true, Data: []byte("applied")}},
	}
	if err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v2/timer", c.config.ClientToken, r.timer, nil); err != nil {
		return err
	}
	detail, err := c.west.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil {
		return err
	}
	if !r.timerPending(detail) {
		return errors.New("durable timer missing before the Worker crash")
	}
	event, err := r.timerEvent(ctx, runtimeevents.TimerScheduled, "")
	if err != nil {
		return err
	}
	r.evidence.Events = append(r.evidence.Events, event)
	return nil
}

func (r *recoveryRun) timerPending(detail v1.Detail) bool {
	if detail.TimerScope != "durable" || detail.Timers == nil || detail.TimersOmitted {
		return false
	}
	return slices.ContainsFunc(*detail.Timers, func(timer v1.Timer) bool {
		return timer.ID == r.timer.ID && timer.At != nil && timer.At.Equal(r.timer.At)
	})
}

func (r *recoveryRun) retryDuringOutage(ctx context.Context) error {
	c := r.cluster
	var original mesh.Authority
	if err := mesh.Call(ctx, c.http, "http://"+c.east.gameAddr, "/v2/command", c.config.ClientToken, r.command, &original); err != nil {
		return err
	}
	if original.Entity != r.entity || original.Node != c.west.id || original.Epoch != r.result.BeforeEpoch {
		return errors.New("command replay through the surviving Worker did not return the original authority")
	}
	receipt, err := c.east.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, r.command.ID)
	if err != nil {
		return err
	}
	if !receipt.SameOutcome(r.receipt) {
		return errors.New("command replay modified the durable receipt")
	}
	page, err := c.east.client.Events(ctx, v1.EventQuery{
		World: c.config.World, Space: c.config.Space, Worker: c.east.id, Entity: r.entity,
		Type: runtimeevents.CommandReplayed, CommandID: r.command.ID,
	})
	if err != nil {
		return err
	}
	if len(page.Gap) != 0 || page.More || len(page.Events) != 1 || page.Events[0].EventOrigin != v1.NativeRuntimeEvent {
		return errors.New("missing native receipt replay from the surviving Worker")
	}
	r.evidence.Events = append(r.evidence.Events, page.Events[0])
	return nil
}

func (r *recoveryRun) checkTimerFire(ctx context.Context) error {
	c := r.cluster
	return c.wait(ctx, r.target.process, func(probe context.Context) error {
		event, err := r.timerEvent(probe, runtimeevents.TimerFired, "applied")
		if err != nil {
			return err
		}
		detail, err := r.target.client.Entity(probe, c.config.World, c.config.Space, r.entity)
		if err != nil {
			return err
		}
		if r.timerPending(detail) || string(detail.Components[timerComponent]) != "applied" ||
			detail.Version != r.receipt.Version+1 || event.Epoch != r.result.AfterEpoch || event.StateVersion != detail.Version {
			return errors.New("timer firing does not match the single committed authoritative update")
		}
		r.evidence.Events = append(r.evidence.Events, event)
		return nil
	})
}

func (r *recoveryRun) timerEvent(ctx context.Context, kind, outcome string) (v1.Event, error) {
	page, err := r.target.client.Events(ctx, r.query(kind))
	if err != nil {
		return v1.Event{}, err
	}
	if len(page.Gap) != 0 || page.More {
		return v1.Event{}, errors.New("incomplete native timer window")
	}
	var event v1.Event
	for _, current := range page.Events {
		payload, ok := current.Payload.(map[string]any)
		if !ok || payload["timerId"] != r.timer.ID {
			continue
		}
		if event.ID != "" || current.EventOrigin != v1.NativeRuntimeEvent ||
			(outcome != "" && payload["outcome"] != outcome) {
			return v1.Event{}, errors.New("unexpected duplicate or unsuccessful native timer event")
		}
		event = current
	}
	if event.ID == "" {
		return v1.Event{}, errors.New("expected native timer event not available")
	}
	return event, nil
}
