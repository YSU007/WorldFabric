package distributed_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func TestMMOGatewayReplaysUnackedFrameAcrossWorkerHandoff(t *testing.T) {
	c := startAuthorityCluster(t)
	address := authorityAddresses(t, 1)[0]
	endpoint := "http://" + address
	const credential = "mmo-handoff-replication-join-credential"
	process := startService(t, c.work, "gateway", buildGateway(t, c), "-listen", address, "-mesh", c.configPath,
		"-worlds", c.west+","+c.east, "-join-token", credential, "-npc=false")
	waitHealthy(t, c.ctx, "gateway", c.client, endpoint, process)

	var session gateway.JoinResponse
	join := profile.JoinRequest{Name: "pilot", Position: foundation.Vec2{X: -1}}
	if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/join", credential, join, &session); err != nil {
		t.Fatal(err)
	}
	if session.Token == "" || session.Entity == 0 {
		t.Fatal("join did not return an authenticated player session")
	}
	_, store := failoverStore(t, c.config, []string{c.store})
	west := failoverRecord(t, c.ctx, store, session.Entity)
	requireAuthority(t, west.Authority, session.Entity, "west", 1)
	c.awaitView(c.west, authorityRegion(-1), session.Entity, -1, mmo.NameKey, join.Name)

	observe := func(ack uint64) (gateway.ObserveResponse, gateway.PositionUpdate) {
		t.Helper()
		var response gateway.ObserveResponse
		if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/observe", session.Token, gateway.ObserveRequest{Ack: ack}, &response); err != nil {
			t.Fatalf("observe with ACK %d: %v", ack, err)
		}
		if len(response.Positions) != 1 || response.Positions[0].Entity != session.Entity {
			t.Fatalf("observe with ACK %d returned wrong position set: %+v", ack, response.Positions)
		}
		return response, response.Positions[0]
	}
	input := func(request profile.InputRequest) {
		t.Helper()
		if err := mesh.Call(c.ctx, c.client, endpoint, "/v1/input", session.Token, request, nil); err != nil {
			t.Fatalf("input %s: %v", request.ID, err)
		}
	}

	initial, before := observe(0)
	baseline := initial.Reliable
	if baseline == nil || baseline.Sequence == 0 || !baseline.Reset || len(baseline.Changes) != 1 {
		t.Fatalf("initial observation has no single-entity reliable reset: %+v", baseline)
	}
	enter := baseline.Changes[0]
	if enter.Kind != interest.Enter || enter.Entity != session.Entity || enter.State == nil ||
		enter.State.Kind != mmo.KindPlayer || string(enter.State.Components[mmo.NameKey]) != join.Name {
		t.Fatalf("initial reliable frame has the wrong player state: %+v", enter)
	}
	if initial.PositionSequence == 0 || before.Position != gateway.Vec2(join.Position) || before.Version != west.State.ViewVersion {
		t.Fatalf("initial observation does not match the source: sequence=%d position=%+v source view version=%d",
			initial.PositionSequence, before, west.State.ViewVersion)
	}

	// Hold the initial ACK while movement crosses the boundary through the normal Tick path.
	input(profile.InputRequest{ID: "walk-east-with-pending-frame", Velocity: foundation.Vec2{X: 4}})
	waitFor(t, c.ctx, "east authority advances beyond the boundary", func(ctx context.Context) error {
		record, err := store.GetActive(ctx, session.Entity)
		if err != nil {
			return err
		}
		if record.Deleted || record.Authority.Node != "east" || record.Authority.Cell != "east" ||
			record.Authority.Epoch != west.Authority.Epoch+1 ||
			record.State.Position.X <= 0 || record.State.ViewVersion <= before.Version {
			return fmt.Errorf("owner=%s cell=%s epoch=%d position=%+v view version=%d",
				record.Authority.Node, record.Authority.Cell, record.Authority.Epoch, record.State.Position, record.State.ViewVersion)
		}
		return nil
	})
	// Stop on the target so its durable state and the client's view can be compared exactly.
	input(profile.InputRequest{ID: "hold-east-with-pending-frame"})
	east := failoverRecord(t, c.ctx, store, session.Entity)
	requireAuthority(t, east.Authority, session.Entity, "east", west.Authority.Epoch+1)
	x := east.State.Position.X
	if east.Deleted || x <= 0 || east.State.Velocity != (foundation.Vec2{}) || east.State.ViewVersion <= before.Version {
		t.Fatalf("target did not settle at a newer position: %+v", east.State)
	}
	eastOnly := authorityRegion(x)
	eastOnly.Min.X = x / 2
	published := c.awaitView(c.east, eastOnly, session.Entity, x, mmo.NameKey, join.Name)
	if published.Version != east.State.ViewVersion {
		t.Fatalf("target projection version = %d, expected %d", published.Version, east.State.ViewVersion)
	}

	replayed, after := observe(0)
	if !reflect.DeepEqual(replayed.Reliable, baseline) {
		t.Fatalf("handoff changed pending reliable frame: replayed=%+v original=%+v", replayed.Reliable, baseline)
	}
	if replayed.PositionSequence <= initial.PositionSequence || after.Position != gateway.Vec2(east.State.Position) ||
		after.Version != east.State.ViewVersion || after.Version <= before.Version {
		t.Fatalf("pending reliable frame held back the target position: sequence=%d position=%+v target=%+v view version=%d",
			replayed.PositionSequence, after, east.State.Position, east.State.ViewVersion)
	}

	acknowledged, current := observe(baseline.Sequence)
	if acknowledged.Reliable != nil || acknowledged.PositionSequence <= replayed.PositionSequence || current != after {
		t.Fatalf("ACK did not clear the reliable frame while retaining the current position: %+v", acknowledged)
	}
	followup, current := observe(baseline.Sequence)
	if followup.Reliable != nil || followup.PositionSequence <= acknowledged.PositionSequence || current != after {
		t.Fatalf("observation after ACK repeated the frame or lost the current position: %+v", followup)
	}
	t.Logf("authority epoch %d to %d, reliable sequence %d replayed and acknowledged, position stream %d to %d to %d, view version %d to %d",
		west.Authority.Epoch, east.Authority.Epoch, baseline.Sequence,
		initial.PositionSequence, replayed.PositionSequence, acknowledged.PositionSequence, before.Version, after.Version)
}
