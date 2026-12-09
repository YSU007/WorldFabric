package standard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

const playerObserverScenario = "player-observer-configuration"

func playerObserverDefinition() scenario.Definition {
	return scenario.Definition{
		SchemaVersion: scenario.Version, ID: playerObserverScenario, Name: "Player Observer configuration",
		Description: "Verify live MMO AOI overrides, membership, revision conflicts and native events.",
		RuntimeMode: "in-process", Profile: "mmo", Timeout: DefaultScenarioTimeout,
		Tags:     []string{"mmo", "aoi", "player-observer"},
		Requires: []string{v1.PlayerObserverQuery, v1.PlayerObserverControlAction, v1.PlayerObserverEventQuery},
	}
}

type playerObserverVerification struct {
	runner   *Runner
	state    State
	config   v1.PlayerObserverControlBackend
	inspect  v1.PlayerObserverReader
	events   v1.EventReader
	scope    v1.ControlScope
	baseline PlayerView
	current  PlayerView
	evidence *scenario.RuntimeEvidence
}

func playerObserverExecution() scenario.Execution {
	run := &playerObserverVerification{}
	return scenario.Execution{
		InstanceID: func() string { return run.scope.InstanceID },
		Evidence:   func() *scenario.RuntimeEvidence { return run.evidence },
		Cleanup:    run.cleanup,
		Steps: []scenario.Step{
			{ID: "initialize", Name: "Read Profile defaults and initial player membership", Kind: scenario.Setup, Execute: run.initialize},
			{ID: "retain-member", Name: "Retain an existing player-visible member inside the exit margin", Kind: scenario.AssertionStep, Execute: run.retain},
			{ID: "remove-member", Name: "Observe the actual player member leave after removing hysteresis", Kind: scenario.AssertionStep, Execute: run.leave},
			{ID: "membership-limit", Name: "Apply the actual MMO player membership limit", Kind: scenario.AssertionStep, Execute: run.limit},
			{ID: "revision-conflict", Name: "Reject one competing Player Observer update at the same revision", Kind: scenario.AssertionStep, Execute: run.compete},
			{ID: "reset-defaults", Name: "Restore Profile defaults and original player membership", Kind: scenario.AssertionStep, Execute: run.reset},
			{ID: "native-membership", Name: "Match native enter and leave to their effective configuration revisions", Kind: scenario.AssertionStep, Execute: run.verifyEvents},
			{ID: "visibility-policy", Name: "Keep an in-range diagnostic entity out of the real player projection", Kind: scenario.AssertionStep, Execute: run.visibility},
		},
	}
}

func (v *playerObserverVerification) initialize(ctx context.Context) error {
	v.runner = New(ctx)
	state, err := v.runner.Load(ctx, "mmo-seamless")
	if err != nil {
		return err
	}
	v.state = state
	_, backend := v.runner.Active()
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		return err
	}
	var control, inspect, events bool
	v.config, control = backend.(v1.PlayerObserverControlBackend)
	v.inspect, inspect = backend.(v1.PlayerObserverReader)
	v.events, events = backend.(v1.EventReader)
	if caps.Mode != "in-process" || caps.Profile != "mmo" || len(caps.Spaces) != 1 || !control || !inspect || !events ||
		!v.config.PlayerObserverControlEnabled() {
		return fmt.Errorf("%w: managed MMO Player Observer", scenario.ErrUnsupported)
	}
	if err := scenario.Supports(playerObserverDefinition().Requires, slices.Concat(caps.Queries, caps.Control)); err != nil {
		return err
	}
	v.scope = v1.ControlScope{InstanceID: state.InstanceID, WorldID: caps.WorldID, SpaceID: caps.Spaces[0].ID}
	v.evidence = &scenario.RuntimeEvidence{WorldID: caps.WorldID, SpaceID: v.scope.SpaceID, EntityID: state.Actor}
	details, err := v.inspect.PlayerObserver(ctx, v.scope.WorldID, v.scope.SpaceID, state.Actor)
	if err != nil {
		return err
	}
	v.baseline, err = v.runner.PlayerView(ctx, state.InstanceID)
	if err != nil {
		return err
	}
	v.current = v.baseline
	if v.baseline.AOI == nil || v.baseline.AOI.Revision != 1 || details.Configuration.Effective != details.Configuration.Defaults ||
		v.baseline.AOI.Effective != details.Configuration.Effective || !slices.Contains(playerViewIDs(v.baseline), state.Target) {
		return fmt.Errorf("unexpected initial Player Observer sample: %+v", v.baseline)
	}
	return nil
}

func playerViewIDs(view PlayerView) []foundation.EntityID {
	ids := make([]foundation.EntityID, 0, len(view.Visible))
	for _, entity := range view.Visible {
		ids = append(ids, entity.ID)
	}
	return ids
}

func observerValue[T any](value T) *T { return &value }

func (v *playerObserverVerification) change(ctx context.Context, override *profile.PlayerAOIOverride) error {
	action := v1.ObserverConfigure
	if override == nil {
		action = v1.ObserverReset
	}
	return v.acceptSample(ctx, v1.PlayerObserverCommand{
		Action: action, Entity: v.state.Actor, ExpectedRevision: v.current.AOI.Revision, Override: override,
	})
}

func (v *playerObserverVerification) acceptSample(ctx context.Context, command v1.PlayerObserverCommand) error {
	receipt, err := v.config.ManagePlayerObserver(ctx, v.scope, command)
	if err != nil {
		return err
	}
	current, err := v.runner.PlayerView(ctx, v.state.InstanceID)
	if err != nil {
		return err
	}
	if current.AOI == nil || current.AOI.Revision != command.ExpectedRevision+1 ||
		current.AOI.Revision != receipt.Configuration.Revision || current.AOI.Effective != receipt.Configuration.Effective {
		return fmt.Errorf("player projection did not use the accepted revision: %+v", current.AOI)
	}
	v.current = current
	return nil
}

func (v *playerObserverVerification) retain(ctx context.Context) error {
	if err := v.change(ctx, &profile.PlayerAOIOverride{Radius: observerValue(2.0)}); err != nil {
		return err
	}
	if v.current.AOI.Effective.Hysteresis != v.baseline.AOI.Defaults.Hysteresis || !slices.Contains(playerViewIDs(v.current), v.state.Target) {
		return errors.New("the narrower entry radius discarded a member inside the inherited exit margin")
	}
	return nil
}

func (v *playerObserverVerification) leave(ctx context.Context) error {
	if err := v.change(ctx, &profile.PlayerAOIOverride{Radius: observerValue(2.0), Hysteresis: observerValue(0.0)}); err != nil {
		return err
	}
	if !slices.Contains(v.current.Left, entityDecimal(v.state.Target)) ||
		!slices.Equal(playerViewIDs(v.current), []foundation.EntityID{v.state.Actor}) {
		return errors.New("the retired exit margin did not remove the guard from the actual player projection")
	}
	return nil
}

func (v *playerObserverVerification) limit(ctx context.Context) error {
	if err := v.change(ctx, &profile.PlayerAOIOverride{MaxEntities: observerValue(1)}); err != nil {
		return err
	}
	if v.current.AOI.Effective.Radius != v.baseline.AOI.Defaults.Radius ||
		!slices.Equal(playerViewIDs(v.current), []foundation.EntityID{v.state.Actor}) {
		return errors.New("the player membership limit did not retain exactly the player")
	}
	return nil
}

func (v *playerObserverVerification) compete(ctx context.Context) error {
	type result struct {
		receipt v1.PlayerObserver
		err     error
	}
	revision := v.current.AOI.Revision
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, radius := range []float64{8, 10} {
		go func(radius float64) {
			<-start
			receipt, err := v.config.ManagePlayerObserver(ctx, v.scope, v1.PlayerObserverCommand{
				Action: v1.ObserverConfigure, Entity: v.state.Actor, ExpectedRevision: revision,
				Override: &profile.PlayerAOIOverride{Radius: &radius, MaxEntities: observerValue(1)},
			})
			results <- result{receipt, err}
		}(radius)
	}
	close(start)
	accepted, rejected := <-results, <-results
	if accepted.err != nil {
		accepted, rejected = rejected, accepted
	}
	if accepted.err != nil || accepted.receipt.Configuration.Revision != revision+1 || !errors.Is(rejected.err, v1.ErrConflict) {
		return fmt.Errorf("competing commands produced accept=%v deny=%v", accepted.err, rejected.err)
	}
	current, err := v.runner.PlayerView(ctx, v.state.InstanceID)
	if err != nil {
		return err
	}
	if current.AOI == nil || current.AOI.Revision != revision+1 || current.AOI.Effective != accepted.receipt.Configuration.Effective {
		return errors.New("the player projection did not reflect the winning configuration")
	}
	v.current = current
	return nil
}

func (v *playerObserverVerification) reset(ctx context.Context) error {
	if err := v.change(ctx, nil); err != nil {
		return err
	}
	if v.current.AOI.Effective != v.baseline.AOI.Defaults || !slices.Equal(playerViewIDs(v.current), playerViewIDs(v.baseline)) ||
		!slices.Contains(v.current.Entered, entityDecimal(v.state.Target)) {
		return errors.New("reset did not restore Profile defaults and actual player membership")
	}
	return nil
}

func (v *playerObserverVerification) verifyEvents(ctx context.Context) error {
	page, err := v.events.Events(ctx, v1.EventQuery{World: v.scope.WorldID, Space: v.scope.SpaceID, PlayerObserverEntity: v.state.Actor})
	if err != nil {
		return err
	}
	if len(page.Gap) != 0 || page.More {
		return fmt.Errorf("native Player Observer history has an incomplete baseline: %v", page.Gap)
	}
	var left, reentered, rejected bool
	for _, event := range page.Events {
		body, err := json.Marshal(event.Payload)
		if err != nil {
			return err
		}
		var payload struct {
			ObserverEntity        foundation.EntityID `json:"observerEntity,string"`
			ConfigurationRevision uint64              `json:"configurationRevision,string"`
			ObservationSequence   uint64              `json:"observationSequence,string"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			return err
		}
		if payload.ObserverEntity != v.state.Actor || event.InstanceID != v.scope.InstanceID || event.EventOrigin != v1.NativeRuntimeEvent {
			return fmt.Errorf("observer event has unexpected provenance: %+v", event)
		}
		left = left || event.Type == runtimeevents.AOILeft && event.EntityID == v.state.Target && payload.ConfigurationRevision == 3
		reentered = reentered || event.Type == runtimeevents.AOIEntered && event.EntityID == v.state.Target &&
			payload.ConfigurationRevision == v.current.AOI.Revision && payload.ObservationSequence == v.current.Sequence
		rejected = rejected || event.Type == runtimeevents.ObserverConfigurationRejected
	}
	if !left || !reentered || !rejected {
		return fmt.Errorf("missing native Observer events, leave=%v reentry=%v rejection=%v", left, reentered, rejected)
	}
	v.evidence.Events = page.Events
	v.evidence.Measurements = []scenario.Measurement{
		{Name: "player.aoi.revision", Value: strconv.FormatUint(v.current.AOI.Revision, 10), Unit: "revision", Source: "mmo.player-view"},
		{Name: "player.aoi.visible", Value: strconv.Itoa(len(v.current.Visible)), Unit: "entities", Source: "mmo.player-view"},
	}
	return nil
}

func (v *playerObserverVerification) visibility(ctx context.Context) error {
	v.runner.mu.Lock()
	active, err := v.runner.findLocked(v.scope.InstanceID)
	v.runner.mu.Unlock()
	if err != nil {
		return err
	}
	actor := slices.IndexFunc(v.current.Visible, func(member PlayerEntity) bool { return member.ID == v.state.Actor })
	if actor < 0 {
		return errors.New("the actual player anchor is missing")
	}
	probe, err := active.space.Spawn(ctx, entity.Spec{Kind: "diagnostic-probe", Position: v.current.Visible[actor].Position})
	if err != nil {
		return err
	}
	diagnostic, err := active.space.NewDebugObserver(ctx, world.ObserverAnchor{Target: v.state.Actor},
		world.ObserverConfiguration{Shape: world.ObserverCircle, Radius: 2, MaxEntities: 2, Enabled: true},
		func(member world.EntityInspection) bool { return member.ID == v.state.Actor || member.ID == probe })
	if err != nil {
		return err
	}
	defer diagnostic.Close()
	actual, err := diagnostic.Sample(ctx, true)
	if err != nil {
		return err
	}
	if !slices.Equal(actual.Membership, []foundation.EntityID{v.state.Actor, probe}) {
		return fmt.Errorf("the Runtime did not confirm the in-range probe: %v", actual.Membership)
	}
	larger := v.current.AOI.Effective.Radius + 2
	if err := v.change(ctx, &profile.PlayerAOIOverride{Radius: &larger}); err != nil {
		return err
	}
	details, err := v.inspect.PlayerObserver(ctx, v.scope.WorldID, v.scope.SpaceID, v.state.Actor)
	if err != nil {
		return err
	}
	visibleProbe := 0
	for _, member := range v.current.Visible {
		if member.ID == probe {
			visibleProbe++
		}
	}
	if details.Configuration.VisibilityPolicy != "profile-authorized" ||
		details.Configuration.Effective.Radius != larger ||
		visibleProbe != 0 || slices.Contains(v.current.Entered, entityDecimal(probe)) ||
		!slices.Contains(playerViewIDs(v.current), v.state.Target) {
		return fmt.Errorf("configured player observation did not uphold its Profile visibility: %+v", v.current)
	}
	v.evidence.Measurements = append(v.evidence.Measurements,
		scenario.Measurement{Name: "aoi.diagnostic.members", Value: strconv.Itoa(len(actual.Membership)), Unit: "entities", Source: "world.DebugObserver"},
		scenario.Measurement{Name: "aoi.diagnostic.player_members", Value: strconv.Itoa(visibleProbe), Unit: "entities", Source: "mmo.player-view"})
	return nil
}

func (v *playerObserverVerification) cleanup(ctx context.Context) error {
	if v.runner == nil {
		return nil
	}
	v.runner.Stop()
	if v.events == nil || v.baseline.AOI == nil {
		return nil
	}
	history, err := v.events.Events(ctx, v1.EventQuery{
		World: v.scope.WorldID, Space: v.scope.SpaceID, PlayerObserverEntity: v.state.Actor, Type: runtimeevents.ObserverClosed,
	})
	if err != nil {
		return err
	}
	if len(history.Events) != 1 || history.Events[0].EntityID != v.state.Actor {
		return errors.New("sandbox cleanup did not close the Player Observer")
	}
	v.evidence.Events = append(v.evidence.Events, history.Events[0])
	return nil
}
