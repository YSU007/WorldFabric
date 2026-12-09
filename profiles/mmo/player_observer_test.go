package mmo_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/profiles/mmo"
)

func pointer[T any](value T) *T { return &value }

func TestPlayerObserverPolicyAndMembershipInActualMMO(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 4
	cfg.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 9, MaxEntities: 6}
	cfg.Visibility = func(_, target entity.View) bool { return string(target.Components["mmo.name"]) != "private" }
	_, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, local, cfg)
	player := join(t, game, "viewer", foundation.Vec2{X: -2})
	other := join(t, game, "second player", foundation.Vec2{X: -10})
	guard := addNPC(t, game, "guard", foundation.Vec2{X: 1})
	addNPC(t, game, "private", foundation.Vec2{X: -1})
	frame, err := game.OpenObservationFrame(ctx)
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := game.InspectPlayerObserver(ctx, player)
	if err != nil || baseline.Revision != 1 || baseline.Override.Radius != nil || baseline.SamplingMode != profile.PlayerObserverOnRequest ||
		baseline.Effective != (profile.PlayerAOISettings{Radius: 5, Hysteresis: 2, MaxEntities: 4}) {
		t.Fatalf("profile defaults: %+v %v", baseline, err)
	}
	previous := map[foundation.EntityID]struct{}{player: {}, guard: {}}
	changed, err := game.ConfigurePlayerObserver(ctx, player, 1, profile.PlayerAOIOverride{Radius: pointer(2.0)})
	if err != nil || changed.Revision != 2 || changed.Effective.Radius != 2 || changed.Effective.Hysteresis != 2 ||
		changed.Override.Hysteresis != nil || changed.Defaults != baseline.Defaults {
		t.Fatalf("configure player: %+v %v", changed, err)
	}
	*changed.Override.Radius = 8
	changed.Limits.MaxOuterRadius = 99
	for _, source := range []func(context.Context, foundation.EntityID, map[foundation.EntityID]struct{}) ([]entity.View, error){
		game.Observe, frame.Observe,
	} {
		for _, test := range []struct {
			members map[foundation.EntityID]struct{}
			want    []foundation.EntityID
		}{
			{nil, []foundation.EntityID{player}},
			{previous, []foundation.EntityID{player, guard}},
		} {
			views, err := source(ctx, player, test.members)
			if err != nil || !slices.Equal(visibleIDs(views), test.want) {
				t.Fatalf("actual projected members: %v, want %v (%v)", visibleIDs(views), test.want, err)
			}
		}
	}
	for _, invalid := range []profile.PlayerAOIOverride{
		{Radius: pointer(math.NaN())}, {Radius: pointer(8.0)}, {Hysteresis: pointer(-1.0)}, {MaxEntities: pointer(7)}, {MaxEntities: pointer(0)},
	} {
		if _, err := game.ConfigurePlayerObserver(ctx, player, 2, invalid); !errors.Is(err, profile.ErrInput) {
			t.Fatalf("out of policy update: %v", err)
		}
	}
	if _, err := game.ConfigurePlayerObserver(ctx, player, 1, profile.PlayerAOIOverride{}); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("stale reset: %v", err)
	}
	result, err := game.ConfigurePlayerObserver(ctx, player, 2, profile.PlayerAOIOverride{})
	if err != nil || result.Revision != 3 || result.Effective != baseline.Defaults || result.Override.Radius != nil {
		t.Fatalf("reset: %+v %v", result, err)
	}
	independent, err := game.InspectPlayerObserver(ctx, other)
	if err != nil || independent.Revision != 1 || independent.Effective != baseline.Defaults {
		t.Fatalf("other player configuration changed: %+v %v", independent, err)
	}
	// This sample sees the guard inside the entry radius, the private NPC
	// rejected by the Profile, and only one slot occupied by the player.
	limited, err := game.ConfigurePlayerObserver(ctx, player, 3, profile.PlayerAOIOverride{MaxEntities: pointer(1), Radius: pointer(5.0)})
	if err != nil {
		t.Fatal(err)
	}
	observer, err := game.OpenPlayerObservation(ctx, player, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	captured, err := observer.Capture(ctx)
	if err != nil {
		t.Fatal(err)
	}
	diagnostics, ok := observer.PlayerObserverSample(ctx, player)
	if !ok || diagnostics.Sequence != captured.Sequence || diagnostics.Revision != limited.Revision ||
		diagnostics.Exclusions != (profile.PlayerObservationExclusions{Measured: true, VisibilityPolicy: 1, EntityLimit: 1}) ||
		!slices.Equal(diagnostics.Visible, []foundation.EntityID{player}) {
		t.Fatalf("unexpected actual exclusion diagnostics: %+v", diagnostics)
	}
	if err := game.Leave(ctx, player); err != nil {
		t.Fatal(err)
	}
	if _, err := game.InspectPlayerObserver(ctx, player); !errors.Is(err, entity.ErrNotFound) {
		t.Fatalf("removed player configuration: %v", err)
	}
}

func TestPlayerObserverOverrideEndsWithJoinedPlayer(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 4
	cfg.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 9, MaxEntities: 8}
	_, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, local, cfg)
	position := foundation.Vec2{X: -2}
	original := join(t, game, "observer", position)
	member := addNPC(t, game, "guard", foundation.Vec2{X: 1})
	next, err := game.ConfigurePlayerObserver(ctx, original, 1, profile.PlayerAOIOverride{Radius: pointer(2.0)})
	if err != nil || next.Revision != 2 || next.Effective.Radius != 2 {
		t.Fatalf("expected live Observer override: %+v %v", next, err)
	}
	before, err := game.Observe(ctx, original, nil)
	if err != nil || !slices.Equal(visibleIDs(before), []foundation.EntityID{original}) {
		t.Fatalf("expected narrow effective membership: %v %v", visibleIDs(before), err)
	}
	if err := game.Leave(ctx, original); err != nil {
		t.Fatal(err)
	}
	if _, err := game.InspectPlayerObserver(ctx, original); !errors.Is(err, entity.ErrNotFound) {
		t.Fatalf("ended session still exposes its Observer: %v", err)
	}
	rejoined := join(t, game, "observer", position)
	current, err := game.InspectPlayerObserver(ctx, rejoined)
	if err != nil || rejoined == original || current.Revision != 1 || current.Override.Radius != nil ||
		current.Effective != current.Defaults || current.Defaults != next.Defaults {
		t.Fatalf("new session did not start from Profile defaults: %+v %v", current, err)
	}
	after, err := game.Observe(ctx, rejoined, nil)
	if err != nil || !slices.Contains(visibleIDs(after), member) {
		t.Fatalf("expected actual member under the restored defaults: %v %v", visibleIDs(after), err)
	}
}

func visibleIDs(views []entity.View) []foundation.EntityID {
	ids := make([]foundation.EntityID, 0, len(views))
	for _, view := range views {
		ids = append(ids, view.ID)
	}
	return ids
}

type observeGate struct {
	profile.Runtime
	started chan struct{}
	resume  chan struct{}
}

func (g *observeGate) Query(ctx context.Context, region interest.Region) ([]entity.View, error) {
	g.started <- struct{}{}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-g.resume:
	}
	return g.Runtime.Query(ctx, region)
}

func TestPlayerObserverSampleKeepsItsRevisionDuringUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 4
	cfg.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 9, MaxEntities: 4}
	_, local := localWorld(t, cfg.TickInterval)
	gate := &observeGate{Runtime: local, started: make(chan struct{}, 2), resume: make(chan struct{})}
	game := createGame(t, gate, cfg)
	player := join(t, game, "viewer", foundation.Vec2{X: -1})
	target := addNPC(t, game, "guard", foundation.Vec2{X: 3})

	session, err := game.OpenPlayerObservation(ctx, player, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	type observation struct {
		frame mmo.PlayerObservationFrame
		err   error
	}
	result := make(chan observation, 1)
	go func() {
		frame, err := session.Capture(ctx)
		result <- observation{frame, err}
	}()
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	updated, err := game.ConfigurePlayerObserver(ctx, player, 1, profile.PlayerAOIOverride{Radius: pointer(1.0)})
	if err != nil || updated.Revision != 2 {
		t.Fatalf("update racing a sample: %+v %v", updated, err)
	}
	close(gate.resume)
	old := <-result
	wantMembers := []foundation.EntityID{player, target}
	if old.err != nil || old.frame.Sequence != 1 || old.frame.Configuration.Revision != 1 ||
		!slices.Equal(visibleIDs(old.frame.Visible), wantMembers) || !slices.Equal(old.frame.Entered, wantMembers) || len(old.frame.Left) != 0 {
		t.Fatalf("in-progress frame lost its configuration or baseline: %+v", old)
	}
	if want := (profile.PlayerObservationGeometry{Center: foundation.Vec2{X: -1}, Radius: 5, ExitRadius: 7}); old.frame.Geometry != want {
		t.Fatalf("racing sample changed its actual query geometry: %+v", old.frame.Geometry)
	}
	next, err := session.Capture(ctx)
	if want := (profile.PlayerObservationGeometry{Center: foundation.Vec2{X: -1}, Radius: 1, ExitRadius: 3}); next.Geometry != want {
		t.Fatalf("next observation did not use the revision's geometry: %+v", next.Geometry)
	}
	if err != nil || next.Sequence != 2 || next.Configuration.Revision != 2 ||
		!slices.Equal(visibleIDs(next.Visible), []foundation.EntityID{player}) ||
		!slices.Equal(next.Left, []foundation.EntityID{target}) || len(next.Entered) != 0 {
		t.Fatalf("next frame did not reconcile the pending membership against its previous sequence: %+v %v", next, err)
	}

	readonly := createGame(t, local, mmoConfig())
	readOnlyPlayer := join(t, readonly, "read-only", foundation.Vec2{X: 15})
	if readonly.PlayerObserverControlEnabled() {
		t.Fatal("read-only Profile exposed write control")
	}
	if _, err := readonly.ConfigurePlayerObserver(ctx, readOnlyPlayer, 1, profile.PlayerAOIOverride{Radius: pointer(1.0)}); !errors.Is(err, profile.ErrDenied) {
		t.Fatalf("read-only Profile mutation: %v", err)
	}
}

func TestPlayerObserverConcurrentWritersRequireSameRevision(t *testing.T) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 4
	cfg.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 9, MaxEntities: 4}
	_, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, local, cfg)
	player := join(t, game, "viewer", foundation.Vec2{})
	type outcome struct {
		state profile.PlayerAOIConfiguration
		err   error
	}
	start := make(chan struct{})
	results := make(chan outcome, 2)
	for _, radius := range []float64{1, 2} {
		go func(radius float64) {
			<-start
			state, err := game.ConfigurePlayerObserver(ctx, player, 1, profile.PlayerAOIOverride{Radius: &radius})
			results <- outcome{state, err}
		}(radius)
	}
	close(start)
	winner, loser := <-results, <-results
	if winner.err != nil {
		winner, loser = loser, winner
	}
	if winner.err != nil || winner.state.Revision != 2 || !errors.Is(loser.err, profile.ErrConflict) {
		t.Fatalf("concurrent configuration: %+v %+v", winner, loser)
	}
	final, err := game.ConfigurePlayerObserver(ctx, player, 2, winner.state.Override)
	if err != nil || final.Revision != 2 || final.Effective != winner.state.Effective {
		t.Fatalf("semantic no-op: %+v %v", final, err)
	}
}

func TestPlayerObserverRetriesUseOneActualConfigurationDecision(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := mmoConfig()
	cfg.AOIMaxEntities = 4
	cfg.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: 9, MaxEntities: 4}
	_, local := localWorld(t, cfg.TickInterval)
	game := createGame(t, local, cfg)
	player := join(t, game, "observer", foundation.Vec2{})
	another := join(t, game, "second observer", foundation.Vec2{X: 8})

	request := profile.PlayerObserverConfigurationRequest{Entity: player, ExpectedRevision: 1,
		Override: profile.PlayerAOIOverride{Radius: pointer(2.0)}, RequestID: "request_01"}
	var changes []profile.PlayerObserverConfigurationEvent
	record := func(event profile.PlayerObserverConfigurationEvent) { changes = append(changes, event) }
	type result struct {
		value profile.PlayerObserverConfigurationResult
		err   error
	}
	start := make(chan struct{})
	finished := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			value, err := game.ConfigurePlayerObserverRequest(ctx, request, record)
			finished <- result{value, err}
		}()
	}
	close(start)
	first, second := <-finished, <-finished
	if first.err != nil || second.err != nil || first.value.Replayed == second.value.Replayed ||
		first.value.Configuration.Revision != 2 || second.value.Configuration.Revision != 2 ||
		first.value.Configuration.Effective != second.value.Configuration.Effective ||
		len(changes) != 1 || changes[0].Rejection != "" || changes[0].Current.Effective.Radius != 2 {
		t.Fatalf("matching retry committed twice or did not recover its receipt: %+v %+v / %+v", first, second, changes)
	}
	invalid := request
	invalid.Override.Radius = pointer(1.0)
	if _, err := game.ConfigurePlayerObserverRequest(ctx, invalid, record); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("a different payload reused the same key: %v", err)
	}
	if state, err := game.InspectPlayerObserver(ctx, player); err != nil || state.Revision != 2 || state.Effective.Radius != 2 {
		t.Fatalf("reused key modified current configuration: %+v / %v", state, err)
	}
	reset := profile.PlayerObserverConfigurationRequest{Entity: player, ExpectedRevision: 2, RequestID: "reset_01"}
	if result, err := game.ConfigurePlayerObserverRequest(ctx, reset, record); err != nil || result.Replayed ||
		result.Configuration.Revision != 3 || result.Configuration.Effective != result.Configuration.Defaults {
		t.Fatalf("keyed reset failed to restore defaults: %+v %v", result, err)
	}
	if result, err := game.ConfigurePlayerObserverRequest(ctx, reset, record); err != nil || !result.Replayed ||
		result.Configuration.Revision != 3 || len(changes) != 3 {
		t.Fatalf("reset retry emitted another configuration decision: %+v %v / %+v", result, err, changes)
	}
	if _, err := game.ConfigurePlayerObserverRequest(ctx, request, record); !errors.Is(err, profile.ErrConflict) {
		t.Fatalf("superseded key overwrote a newer configuration: %v", err)
	}
	request.Entity = another
	if scoped, err := game.ConfigurePlayerObserverRequest(ctx, request, nil); err != nil || scoped.Replayed ||
		scoped.Configuration.Entity != another || scoped.Configuration.Revision != 2 {
		t.Fatalf("request identity leaked across players: %+v %v", scoped, err)
	}
	request.RequestID = "invalid key"
	if _, err := game.ConfigurePlayerObserverRequest(ctx, request, nil); !errors.Is(err, profile.ErrInput) {
		t.Fatalf("invalid request key: %v", err)
	}
}
