package distributed_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/protocol/mesh"
)

const hybridCoalescedPasses = "dwe_world_hybrid_coalesced_passes_total"

func TestNativeHybridAlignedCadencesShareOnePass(t *testing.T) {
	const interval = 3 * time.Second
	c, ops := startHybridCadenceCluster(t, interval, interval, func(config *mesh.Config) {
		config.HybridCoalesceDue = true
	})
	runtime, action := hybridCadenceProfiles(t, c)
	store := geometryAuthorityStore(c)
	start := foundation.Vec2{X: -7, Y: -2}
	remote, err := action.Join(c.ctx, profile.JoinRequest{Name: "combined event and mover", Position: start})
	if err != nil {
		t.Fatal(err)
	}
	localStart := foundation.Vec2{X: -20, Y: 2}
	local, err := action.Join(c.ctx, profile.JoinRequest{Name: "unrelated single-step mover", Position: localStart})
	if err != nil {
		t.Fatal(err)
	}
	patch := haCommand(remote, "", "coalesced-event", "pending").Command
	timer := haCommand(remote, "", "coalesced-event", "applied").Command
	timer.Kind = entity.MoveAndSetComponent
	timer.Vector = foundation.Vec2{X: -2, Y: -2}
	plan := simulation.Plan{
		ID: "aligned-event-before-motion", Group: "cadence", Command: patch,
		Timers: []simulation.TimedCommand{{At: time.Now().UTC().Add(-time.Second), Command: timer}},
	}
	if err := runtime.SubmitPlan(c.ctx, plan); err != nil {
		t.Fatal(err)
	}
	velocity := foundation.Vec2{X: 1}
	for _, id := range []foundation.EntityID{remote, local} {
		if err := action.Input(c.ctx, id, profile.InputRequest{ID: "aligned-motion", Velocity: velocity}); err != nil {
			t.Fatal(err)
		}
	}
	pending := failoverRecord(t, c.ctx, store, remote)
	localBefore := failoverRecord(t, c.ctx, store, local)
	requireAuthority(t, pending.Authority, remote, "west", 1)
	requireAuthority(t, localBefore.Authority, local, "west", 1)
	if pending.Fencing == "" || pending.State.Position != start || pending.State.Velocity != velocity ||
		len(pending.Timers) != 1 || !pending.HasDueTimer(time.Now()) || localBefore.State.Position != localStart {
		t.Fatalf("fixture did not prepare an overdue event and two active movers: event=%+v local=%+v", pending, localBefore)
	}
	if counts, err := scrapeHybridCadences(c.ctx, c.client, ops); err != nil || counts != (hybridCadenceCounts{reportsCombined: true}) {
		t.Fatalf("fixture was not ready before the first deadlines: %+v, %v", counts, err)
	}

	// This position can only be reached on the first pass by applying
	// -7 -> -2 as the due event, then adding the full three-second motion
	// step. A velocity-first pass leaves the actor in west.
	wanted := foundation.Vec2{X: 1, Y: -2}
	moved := awaitHybridHandoff(t, c, store, pending, wanted)
	var observed hybridCadenceCounts
	waitFor(t, c.ctx, "first aligned motion and event deadlines publish a single combined pass", func(ctx context.Context) error {
		var err error
		observed, err = scrapeHybridCadences(ctx, c.client, ops)
		if err != nil {
			return err
		}
		if observed.ticks > 1 || observed.events > 1 || observed.combined > 1 {
			t.Fatalf("first handoff required more than one pass: %+v", observed)
		}
		if observed != (hybridCadenceCounts{ticks: 1, events: 1, combined: 1, reportsCombined: true}) {
			return fmt.Errorf("waiting for committed pass counters: %+v", observed)
		}
		return nil
	})
	localAfter := failoverRecord(t, c.ctx, store, local)
	if localAfter.Authority != localBefore.Authority || localAfter.Fencing != localBefore.Fencing ||
		localAfter.State.Position != (foundation.Vec2{X: -17, Y: 2}) ||
		localAfter.State.ViewVersion != localBefore.State.ViewVersion+1 {
		t.Fatalf("independent motion was not integrated exactly once: %+v", localAfter)
	}
	// The component event commits in west. The following movement changes
	// authority to east and advances the next public version in the pass.
	if len(moved.Timers) != 0 || string(moved.Migration.Destination.Components["coalesced-event"].Data) != "applied" ||
		moved.Migration.Destination.ViewVersion != pending.State.ViewVersion+2 ||
		moved.Migration.Destination.Velocity != velocity {
		t.Fatalf("combined pass did not consume the event then advance motion: %+v", moved)
	}
	requireGeometryStaleWriter(t, c, c.west, pending, "retired-combined-pass-writer")
	if err := runtime.SubmitPlan(c.ctx, plan); err != nil {
		t.Fatal(err)
	}
	replayed := failoverRecord(t, c.ctx, store, remote)
	if replayed.Authority != moved.Authority || replayed.Fencing != moved.Fencing || len(replayed.Timers) != 0 ||
		string(replayed.State.Components["coalesced-event"].Data) != "applied" {
		t.Fatalf("confirmed plan replay changed authority or re-created its timer: %+v", replayed)
	}
	event := verifyCadenceEvent(t, c.ctx, store, pending, pending)
	if event.Revision >= moved.Revision || event.ViewVersion+1 != moved.Migration.Destination.ViewVersion {
		t.Fatalf("event receipt does not precede the committed move: event=%+v moved=%+v", event, moved)
	}
	t.Logf("west scrape confirmed %d motion Tick, %d event poll and %d combined pass; local motion advanced once and remote crossed east after a unique west receipt",
		observed.ticks, observed.events, observed.combined)
}

type hybridCadenceCounts struct {
	ticks, events, combined uint64
	reportsCombined         bool
}

func scrapeHybridCadences(ctx context.Context, client *http.Client, endpoint string) (hybridCadenceCounts, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics", nil)
	if err != nil {
		return hybridCadenceCounts{}, err
	}
	response, err := client.Do(request)
	if err != nil {
		return hybridCadenceCounts{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return hybridCadenceCounts{}, fmt.Errorf("metrics returned HTTP %d", response.StatusCode)
	}
	values := make(map[string]uint64, 3)
	scan := bufio.NewScanner(io.LimitReader(response.Body, 1<<20))
	for scan.Scan() {
		fields := strings.Fields(scan.Text())
		if len(fields) == 0 {
			continue
		}
		switch fields[0] {
		case hybridMotionTicks, hybridEventPolls, hybridCoalescedPasses:
			if _, duplicate := values[fields[0]]; duplicate || len(fields) != 2 {
				return hybridCadenceCounts{}, fmt.Errorf("invalid counter series %q", fields[0])
			}
			value, err := strconv.ParseUint(fields[1], 10, 64)
			if err != nil {
				return hybridCadenceCounts{}, err
			}
			values[fields[0]] = value
		}
	}
	if err := scan.Err(); err != nil {
		return hybridCadenceCounts{}, err
	}
	ticks, hasTicks := values[hybridMotionTicks]
	events, hasEvents := values[hybridEventPolls]
	if !hasTicks || !hasEvents {
		return hybridCadenceCounts{}, fmt.Errorf("incomplete cadence counters: %+v", values)
	}
	combined, reportsCombined := values[hybridCoalescedPasses]
	return hybridCadenceCounts{ticks: ticks, events: events, combined: combined, reportsCombined: reportsCombined}, nil
}
