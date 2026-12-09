package standard

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

const debugObserverScenario = "debug-observer-configuration"

func debugObserverDefinition() Definition {
	return Definition{Definition: scenario.Definition{
		SchemaVersion: scenario.Version, ID: debugObserverScenario, Name: "Debug Observer configuration",
		Description: "Verify Runtime AOI boundaries, revisions, multiple observers, and player isolation.",
		RuntimeMode: "in-process", Profile: "mmo", Timeout: DefaultScenarioTimeout,
		Tags:     []string{"mmo", "aoi", "debug-observer"},
		Requires: []string{v1.DebugObserversQuery, v1.DebugObserverComparisonQuery, v1.DebugObserverEventQuery, v1.DebugObserverControlAction},
	}, Mode: "sandbox"}
}

type debugObserverVerification struct {
	runner    *Runner
	backend   v1.Backend
	manager   v1.DebugObserverControlBackend
	observers v1.DebugObserverReader
	events    v1.EventReader
	scope     v1.ControlScope
	state     State
	player    []foundation.EntityID
	left      *v1.DebugObserver
	right     *v1.DebugObserver
	evidence  *scenario.RuntimeEvidence
}

func debugObserverExecution() scenario.Execution {
	v := &debugObserverVerification{}
	return scenario.Execution{
		InstanceID: func() string { return v.scope.InstanceID },
		Evidence:   func() *scenario.RuntimeEvidence { return v.evidence },
		Cleanup: func(context.Context) error {
			if v.runner != nil {
				v.runner.Stop()
			}
			return nil
		},
		Steps: []scenario.Step{
			{ID: "initialize", Name: "Discover AOI capabilities in an isolated MMO Runtime", Kind: scenario.Setup, Execute: v.initialize},
			{ID: "radius", Name: "Change the effective radius and verify the actual entry", Kind: scenario.AssertionStep, Execute: v.radius},
			{ID: "hysteresis", Name: "Retain the member at the exit margin and verify the actual departure", Kind: scenario.AssertionStep, Execute: v.hysteresis},
			{ID: "membership-limit", Name: "Apply the Runtime membership limit", Kind: scenario.AssertionStep, Execute: v.limit},
			{ID: "observer-comparison", Name: "Compare circle and rectangle members across Cells", Kind: scenario.AssertionStep, Execute: v.compare},
			{ID: "revision-resync", Name: "Resolve competing revisions and verify the resync baseline", Kind: scenario.AssertionStep, Execute: v.revision},
			{ID: "player-isolation", Name: "Verify the original player projection and native Observer history", Kind: scenario.AssertionStep, Execute: v.verifyHistory},
			{ID: "moving-observer", Name: "Reconfigure the Observer while its target crosses a Cell", Kind: scenario.AssertionStep, Execute: v.crossCell},
			{ID: "resource-cleanup", Name: "Remove both observers and verify their slots are released", Kind: scenario.AssertionStep, Execute: v.release},
		},
	}
}

func (v *debugObserverVerification) initialize(ctx context.Context) error {
	v.runner = New(ctx)
	state, err := v.runner.Load(ctx, "mmo-seamless")
	if err != nil {
		return err
	}
	v.state = state
	_, v.backend = v.runner.Active()
	caps, err := v.backend.Capabilities(ctx)
	if err != nil {
		return err
	}
	var managed, readable, journal bool
	v.manager, managed = v.backend.(v1.DebugObserverControlBackend)
	v.observers, readable = v.backend.(v1.DebugObserverReader)
	v.events, journal = v.backend.(v1.EventReader)
	if caps.Mode != "in-process" || caps.Profile != "mmo" || len(caps.Spaces) != 1 ||
		!managed || !readable || !journal || !v.manager.DebugObserverControlEnabled() {
		return fmt.Errorf("%w: local MMO Debug Observers", scenario.ErrUnsupported)
	}
	if err := scenario.Supports(debugObserverDefinition().Requires, slices.Concat(caps.Queries, caps.Control)); err != nil {
		return err
	}
	v.scope = v1.ControlScope{InstanceID: caps.InstanceID, WorldID: caps.WorldID, SpaceID: caps.Spaces[0].ID}
	v.evidence = &scenario.RuntimeEvidence{WorldID: caps.WorldID, SpaceID: v.scope.SpaceID, EntityID: state.Actor}
	v.player, err = v.playerMembers(ctx)
	if err != nil {
		return err
	}
	config := v1.DebugObserverConfiguration{Shape: "circle", Radius: 1, MaxEntities: 16, Enabled: true}
	created, err := v.manager.ManageDebugObserver(ctx, v.scope, v1.DebugObserverCommand{
		Action: v1.ObserverCreate, RequestID: "aoi-left", Target: state.Actor, Configuration: &config,
	})
	if err != nil {
		return err
	}
	v.left = created.Observer
	if v.left == nil || v.left.Target != state.Actor || v.left.Revision != 1 ||
		!slices.Equal(v.left.Membership, []string{entityDecimal(state.Actor)}) {
		return fmt.Errorf("unexpected first circle sample: %+v", v.left)
	}
	return nil
}

func (v *debugObserverVerification) playerMembers(ctx context.Context) ([]foundation.EntityID, error) {
	view, err := v.runner.PlayerView(ctx, v.state.InstanceID)
	if err != nil {
		return nil, err
	}
	ids := make([]foundation.EntityID, 0, len(view.Visible))
	for _, member := range view.Visible {
		ids = append(ids, member.ID)
	}
	slices.Sort(ids)
	return ids, nil
}

func entityDecimal(id foundation.EntityID) string { return strconv.FormatUint(uint64(id), 10) }

func (v *debugObserverVerification) apply(ctx context.Context, configuration v1.DebugObserverConfiguration) (v1.DebugObserverReceipt, error) {
	receipt, err := v.manager.ManageDebugObserver(ctx, v.scope, v1.DebugObserverCommand{
		Action: v1.ObserverConfigure, ID: v.left.ID, ExpectedRevision: v.left.Revision, Configuration: &configuration,
	})
	if err != nil {
		return receipt, err
	}
	if receipt.Observer == nil || receipt.Observer.Revision != v.left.Revision+1 || receipt.Observer.Effective != configuration {
		return receipt, fmt.Errorf("unexpected Runtime configuration receipt: %+v", receipt.Observer)
	}
	v.left = receipt.Observer
	return receipt, nil
}

func (v *debugObserverVerification) radius(ctx context.Context) error {
	config := v.left.Effective
	config.Radius, config.Hysteresis = 5, 2
	receipt, err := v.apply(ctx, config)
	if err != nil {
		return err
	}
	target := entityDecimal(v.state.Target)
	if !slices.Equal(v.left.Membership, []string{entityDecimal(v.state.Actor), target}) ||
		!slices.Equal(receipt.Entered, []string{target}) || len(receipt.Left) != 0 {
		return fmt.Errorf("radius update did not admit the guard: %+v", receipt)
	}
	return nil
}

func (v *debugObserverVerification) hysteresis(ctx context.Context) error {
	config := v.left.Effective
	config.Radius = 2
	receipt, err := v.apply(ctx, config)
	if err != nil {
		return err
	}
	target := entityDecimal(v.state.Target)
	if !slices.Contains(v.left.Membership, target) || len(receipt.Left) != 0 {
		return fmt.Errorf("guard left inside the exit margin: %+v", receipt)
	}
	config.Hysteresis = 0
	receipt, err = v.apply(ctx, config)
	if err != nil {
		return err
	}
	if slices.Contains(v.left.Membership, target) || !slices.Equal(receipt.Left, []string{target}) {
		return fmt.Errorf("guard remained outside the exit margin: %+v", receipt)
	}
	return nil
}

func (v *debugObserverVerification) limit(ctx context.Context) error {
	config := v.left.Effective
	config.Radius, config.MaxEntities = 5, 1
	if _, err := v.apply(ctx, config); err != nil {
		return err
	}
	if !slices.Equal(v.left.Membership, []string{entityDecimal(v.state.Actor)}) {
		return fmt.Errorf("membership limit did not retain the nearest entity: %v", v.left.Membership)
	}
	config.MaxEntities = 2

	receipt, err := v.apply(ctx, config)
	if err != nil {
		return err
	}
	if !slices.Equal(receipt.Entered, []string{entityDecimal(v.state.Target)}) || len(v.left.Membership) != config.MaxEntities {
		return fmt.Errorf("larger membership limit did not admit the guard: %+v", receipt)
	}
	return nil
}

func (v *debugObserverVerification) compare(ctx context.Context) error {
	config := v1.DebugObserverConfiguration{Shape: "rectangle", Width: 14, Height: 14, MaxEntities: 16, Enabled: true}
	created, err := v.manager.ManageDebugObserver(ctx, v.scope, v1.DebugObserverCommand{
		Action: v1.ObserverCreate, RequestID: "aoi-right", Position: &foundation.Vec2{}, Configuration: &config,
	})
	if err != nil {
		return err
	}
	v.right = created.Observer
	if v.right == nil || v.right.Effective != config || len(v.right.Membership) != 2 {
		return fmt.Errorf("unexpected cross-Cell rectangle sample: %+v", v.right)
	}
	page, err := v.observers.DebugObservers(ctx, v1.DebugObserverQuery{World: v.scope.WorldID, Space: v.scope.SpaceID,
		Compare: []uint64{v.left.ID, v.right.ID}})
	if err != nil {
		return err
	}
	comparison := page.Comparison
	if comparison == nil || len(comparison.Rows) != 2 ||
		!slices.Equal(comparison.SharedMembers, []string{entityDecimal(v.state.Target)}) ||
		!slices.Equal(comparison.Rows[0].Difference, []string{entityDecimal(v.state.Actor)}) ||
		len(comparison.Rows[1].Difference) != 1 {
		return fmt.Errorf("unexpected observer intersection and differences: %+v", comparison)
	}
	member, err := strconv.ParseUint(comparison.Rows[1].Difference[0], 10, 64)
	if err != nil {
		return err
	}
	detail, err := v.backend.Entity(ctx, v.scope.WorldID, v.scope.SpaceID, foundation.EntityID(member))
	if err != nil {
		return err
	}
	if detail.SpatialCell != "east" {
		return fmt.Errorf("expected a member across the Cell boundary, found %q", detail.SpatialCell)
	}
	return nil
}

func (v *debugObserverVerification) revision(ctx context.Context) error {
	type outcome struct {
		receipt v1.DebugObserverReceipt
		err     error
	}
	results := make(chan outcome, 2)
	expected := v.left.Revision
	for _, delta := range []float64{1, 2} {
		config := v.left.Effective
		config.Radius += delta
		go func() {
			receipt, err := v.manager.ManageDebugObserver(ctx, v.scope, v1.DebugObserverCommand{
				Action: v1.ObserverConfigure, ID: v.left.ID, ExpectedRevision: expected, Configuration: &config,
			})
			results <- outcome{receipt, err}
		}()
	}
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || first.receipt.Observer == nil || first.receipt.Observer.Revision != expected+1 ||
		!errors.Is(second.err, v1.ErrConflict) {
		return fmt.Errorf("concurrent revision acceptance: winner %v, competing result %v", first.err, second.err)
	}
	v.left = first.receipt.Observer
	resync, err := v.manager.ManageDebugObserver(ctx, v.scope, v1.DebugObserverCommand{Action: v1.ObserverResync, ID: v.left.ID})
	if err != nil {
		return err
	}
	current := resync.Observer
	if current == nil || current.Revision != v.left.Revision || current.Effective != v.left.Effective ||
		!slices.Equal(current.Membership, v.left.Membership) || current.Diagnostics == nil ||
		current.Diagnostics.MembershipWindow == nil || current.Diagnostics.MembershipWindow.Entered != 0 ||
		current.Diagnostics.MembershipWindow.Left != 0 {
		return fmt.Errorf("resync changed accepted configuration or member baseline: %+v", current)
	}
	return nil
}

func (v *debugObserverVerification) verifyHistory(ctx context.Context) error {
	after, err := v.playerMembers(ctx)
	if err != nil {
		return err
	}
	if len(v.player) == 0 || !slices.Equal(v.player, after) {
		return fmt.Errorf("player projection changed during Debug Observer operations: %v → %v", v.player, after)
	}
	page, err := v.events.Events(ctx, v1.EventQuery{World: v.scope.WorldID, Space: v.scope.SpaceID, DebugObserverID: v.left.ID})
	if err != nil {
		return err
	}
	v.evidence.Events = page.Events
	for _, required := range []string{runtimeevents.ObserverCreated, runtimeevents.ObserverConfigurationChanged,
		runtimeevents.ObserverConfigurationRejected, runtimeevents.ObserverResynced, runtimeevents.AOIEntered, runtimeevents.AOILeft} {
		if !slices.ContainsFunc(page.Events, func(event v1.Event) bool {
			return event.Type == required && event.EventOrigin == v1.NativeRuntimeEvent
		}) {
			return fmt.Errorf("missing native observer event %q", required)
		}
	}
	return nil
}

func (v *debugObserverVerification) crossCell(ctx context.Context) error {
	inspect := func() (v1.Detail, error) {
		return v.backend.Entity(ctx, v.scope.WorldID, v.scope.SpaceID, v.state.Actor)
	}
	before, err := inspect()
	if err != nil {
		return err
	}
	movement, err := v.runner.Command(ctx, Command{InstanceID: v.state.InstanceID, ID: "observer-crossing",
		Action: "move", Vector: foundation.Vec2{X: 12}, Speed: 10})
	if err != nil {
		return err
	}
	if !movement.Accepted {
		return fmt.Errorf("movement rejected: %s", movement.Message)
	}
	ticks := time.NewTicker(25 * time.Millisecond)
	defer ticks.Stop()
	for {
		position, err := inspect()
		if err != nil {
			return err
		}
		if position.SpatialCell != "west" {
			return fmt.Errorf("target reached %s before the movement configuration test", position.SpatialCell)
		}
		if position.Position.X > before.Position.X {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticks.C:
		}
	}
	config := v.left.Effective
	config.Radius = 4
	if _, err := v.apply(ctx, config); err != nil {
		return err
	}
	if v.left.Center.X <= before.Position.X || v.left.Center.X >= 0 {
		return fmt.Errorf("configuration was accepted outside the expected motion interval at %v", v.left.Center)
	}
	after, err := waitForCell(ctx, inspect, "east")
	if err != nil {
		return err
	}
	if before.AuthorityCell != "west" || after.AuthorityCell != "east" || after.Epoch <= before.Epoch || after.ID != before.ID {
		return fmt.Errorf("unexpected local authority move from %s/%d to %s/%d", before.AuthorityCell, before.Epoch, after.AuthorityCell, after.Epoch)
	}
	resync, err := v.manager.ManageDebugObserver(ctx, v.scope, v1.DebugObserverCommand{Action: v1.ObserverResync, ID: v.left.ID})
	if err != nil {
		return err
	}
	current := resync.Observer
	if current == nil || current.Target != after.ID || current.Center.X < 0 || current.Revision != v.left.Revision ||
		current.Effective != config || !slices.Contains(current.Membership, entityDecimal(after.ID)) {
		return fmt.Errorf("resampled Observer did not follow its configured target: %+v", current)
	}
	events, err := v.events.Events(ctx, v1.EventQuery{World: v.scope.WorldID, Space: v.scope.SpaceID,
		Entity: after.ID, Type: runtimeevents.LocalAuthorityChanged})
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(events.Events, func(event v1.Event) bool {
		return event.EntityID == after.ID && event.Epoch == after.Epoch && event.EventOrigin == v1.NativeRuntimeEvent
	}) {
		return fmt.Errorf("native authority change at Epoch %d was missing", after.Epoch)
	}
	v.evidence.Events = append(v.evidence.Events, events.Events...)
	return nil
}

func (v *debugObserverVerification) release(ctx context.Context) error {
	for _, observer := range []*v1.DebugObserver{v.left, v.right} {
		if _, err := v.manager.ManageDebugObserver(ctx, v.scope, v1.DebugObserverCommand{
			Action: v1.ObserverRemove, ID: observer.ID, ExpectedRevision: observer.Revision,
		}); err != nil {
			return err
		}
	}
	page, err := v.observers.DebugObservers(ctx, v1.DebugObserverQuery{World: v.scope.WorldID, Space: v.scope.SpaceID})
	if err != nil {
		return err
	}
	if len(page.IDs) != 0 {
		return fmt.Errorf("debug observers retained after cleanup: %v", page.IDs)
	}
	return nil
}
