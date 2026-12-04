package distributed_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestDurableMotionBarriersAcrossNativeWorkers(t *testing.T) {
	const tick = 500 * time.Millisecond
	c := startAuthorityCluster(t, func(config *mesh.Config) {
		config.TickInterval = tick
		config.AdminToken = "motion-test-admin"
		config.ScopedWorkIndex = true
		config.RevisionedWorkIndex = true
		config.FusedWorkTickRead = true
		config.RevisionHintedWorkRead = true
		config.DurableHandoffBatch = true
		config.MotionBarriers = []foundation.Bounds{
			{Min: foundation.Vec2{X: -12, Y: -9}, Max: foundation.Vec2{X: -10, Y: -7}},
			{Min: foundation.Vec2{X: -1, Y: 7}, Max: foundation.Vec2{X: 1, Y: 9}},
		}
	})
	checkBarrierDiscovery(t, c)
	opsAddress := authorityAddresses(t, 1)[0]
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-motion-ops", "west", c.store, "-ops-listen", opsAddress)
	store := geometryAuthorityStore(c)
	spawn := func(kind string, position foundation.Vec2) authority.Record {
		t.Helper()
		var initial mesh.Authority
		if err := c.call(c.ctx, c.west, "/v1/spawn", entity.Spec{Kind: kind, Position: position}, &initial); err != nil {
			t.Fatal(err)
		}
		requireAuthority(t, initial, initial.Entity, "west", 1)
		row := failoverRecord(t, c.ctx, store, initial.Entity)
		if row.Authority != initial || row.Fencing == "" {
			t.Fatalf("spawned authority lacks a durable fence: %+v", row)
		}
		return row
	}
	local := spawn("blocked-in-west", foundation.Vec2{X: -16, Y: -8})
	border := spawn("blocked-across-border", foundation.Vec2{X: -4, Y: 8})
	clear := spawn("unblocked-east-corridor", foundation.Vec2{X: -4})
	setVelocity := func(before authority.Record, id string, x float64) {
		t.Helper()
		velocity := mesh.CommandRequest{ID: id, Command: entity.Command{
			Target: before.Authority.Entity, Kind: entity.SetVelocity, Vector: foundation.Vec2{X: x},
		}}
		if got := c.awaitCommand(c.west, velocity); got != before.Authority {
			t.Fatalf("setting velocity changed authority: %+v", got)
		}
	}
	for _, before := range []authority.Record{local, border, clear} {
		setVelocity(before, "move-under-barrier-policy", 20)
	}
	waitStopped := func(before authority.Record) authority.Record {
		t.Helper()
		var stopped authority.Record
		waitFor(t, c.ctx, "blocked motion stopped durably", func(ctx context.Context) error {
			row, err := store.GetActive(ctx, before.Authority.Entity)
			if err != nil {
				return err
			}
			if row.Authority != before.Authority || row.Fencing != before.Fencing || row.State.Position != before.State.Position ||
				row.Migration != nil || row.State.ViewVersion != before.State.ViewVersion {
				t.Fatalf("blocked motion moved, transferred, or advanced public state: %+v", row)
			}
			if row.State.Velocity != (foundation.Vec2{}) || row.State.Version != before.State.Version+2 {
				return fmt.Errorf("waiting for applied velocity and its durable stop: state %+v", row.State)
			}
			stopped = row
			return nil
		})
		return stopped
	}
	stoppedLocal, stoppedBorder := waitStopped(local), waitStopped(border)
	waitFor(t, c.ctx, "both blocker stops acknowledged by ordinary west motion batches", func(ctx context.Context) error {
		const metric = "dwe_world_motion_batch_rows_acknowledged_total"
		total, err := nativeMotionStat(ctx, c.client, "http://"+opsAddress, metric)
		if err != nil || total != 2 {
			return fmt.Errorf("%s=%d, want 2 (one stop in each blocked path): %v", metric, total, err)
		}
		return nil
	})
	var transferred authority.Record
	waitFor(t, c.ctx, "unobstructed motion handed off to east", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, clear.Authority.Entity)
		if err != nil {
			return err
		}
		arrival := foundation.Vec2{X: 6}
		moved := row.Migration
		if row.Authority.Node != "east" || row.Authority.Cell != "east" ||
			row.Authority.Epoch != clear.Authority.Epoch+1 || row.Fencing == "" || row.Fencing == clear.Fencing ||
			moved == nil || (moved.Stage != authority.Committed && moved.Stage != authority.Forwarding) ||
			moved.Destination.Position != arrival || moved.TargetFencing != row.Fencing {
			return fmt.Errorf("missing the expected east handoff at %v: %+v", arrival, row)
		}
		transferred = row
		return nil
	})
	if calls := c.eastProxy.batchReadyCalls.Load(); calls != 1 {
		t.Fatalf("peer received %d Ready-batch calls, expected only the clear crossing", calls)
	}
	setVelocity(transferred, "hold-clear-lane-after-handoff", 0)
	requireGeometryStaleWriter(t, c, c.west, clear, "stale-clear-source")
	parkedClear := failoverRecord(t, c.ctx, store, clear.Authority.Entity)
	checkBarrierProjections(t, c, stoppedLocal, stoppedBorder, parkedClear)
	t.Log("both swept blockers stopped in west motion batches; the clear lane reached east through one Ready-batch call")

	rejectOtherMotionPolicies(t, c, store, stoppedLocal, stoppedBorder, parkedClear)

	c.westProcess.stop()
	c.westProcess = c.startWorker("west-after-motion-restart", "west")
	localAfterRestart := awaitBarrierRestart(t, c, store, stoppedLocal)
	borderAfterRestart := awaitBarrierRestart(t, c, store, stoppedBorder)
	if current := failoverRecord(t, c.ctx, store, parkedClear.Authority.Entity); !reflect.DeepEqual(current, parkedClear) {
		t.Fatalf("west Worker restart changed untouched east authority: %+v", current)
	}
	requireGeometryStaleWriter(t, c, c.west, stoppedLocal, "stale-west-after-restart")
	setVelocity(localAfterRestart, "blocked-after-worker-restart", 20)
	stoppedAgain := waitStopped(localAfterRestart)
	checkBarrierProjections(t, c, stoppedAgain, borderAfterRestart, parkedClear)

	// Movement constraints apply to Tick velocity integration. An explicit
	// command or a durable timer may teleport across the same obstacle.
	explicit := mesh.CommandRequest{ID: "explicit-teleport-through-local-barrier", Command: entity.Command{
		Target: local.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: -6, Y: -8},
	}}
	if got := c.awaitCommand(c.east, explicit); got != stoppedAgain.Authority {
		t.Fatalf("in-Cell teleport changed authority: %+v", got)
	}
	teleported := failoverRecord(t, c.ctx, store, local.Authority.Entity)
	if teleported.State.Position != explicit.Command.Vector || teleported.State.Velocity != (foundation.Vec2{}) ||
		teleported.Fencing != stoppedAgain.Fencing || teleported.Migration != nil {
		t.Fatalf("explicit teleport was constrained by the velocity barrier: %+v", teleported)
	}
	jump := mesh.TimerRequest{ID: "timer-teleport-through-cell-barrier", At: time.Now().UTC().Add(2 * time.Second), Command: entity.Command{
		Target: border.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 6, Y: 8},
	}}
	if err := c.call(c.ctx, c.east, "/v2/timer", jump, nil); err != nil {
		t.Fatal(err)
	}
	var timerArrival authority.Record
	waitFor(t, c.ctx, "durable timer teleported through the boundary barrier", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, border.Authority.Entity)
		if err != nil {
			return err
		}
		if row.Authority.Node != "east" || row.Authority.Cell != "east" || row.Authority.Epoch != borderAfterRestart.Authority.Epoch+1 ||
			row.Fencing == "" || row.Fencing == borderAfterRestart.Fencing || row.State.Position != jump.Command.Vector || len(row.Timers) != 0 {
			return fmt.Errorf("timer teleport stalled or lost its authority transfer: %+v", row)
		}
		timerArrival = row
		return nil
	})
	if calls := c.eastProxy.batchReadyCalls.Load(); calls != 1 {
		t.Fatalf("Timer teleport incorrectly entered the batched velocity handoff route: %d calls", calls)
	}
	checkBarrierProjections(t, c, teleported, timerArrival, parkedClear)
	t.Log("barrier still stopped Tick motion after Worker restart; explicit local Move and durable cross-Cell timer teleported")
}

func checkBarrierDiscovery(t *testing.T, c *authorityCluster) {
	t.Helper()
	// The v3 routing shape predates motion_barriers. mesh.Call decodes strictly.
	var route struct {
		Topology struct {
			Version         uint64            `json:"version"`
			GeometryVersion uint64            `json:"geometry_version,omitempty"`
			Bounds          foundation.Bounds `json:"bounds"`
			Assignments     []mesh.Assignment `json:"assignments"`
			ChangeID        string            `json:"change_id,omitempty"`
			ChangedAt       time.Time         `json:"changed_at,omitempty"`
		} `json:"topology"`
		Members []mesh.Member `json:"members"`
	}
	err := mesh.Call(c.ctx, c.client, c.west, "/internal/v3/discover", c.config.Secret, mesh.Empty{}, &route)
	if err != nil || len(route.Topology.Assignments) != len(c.config.Assignments) || len(route.Members) != len(c.config.Assignments) {
		t.Fatalf("legacy routing discovery: %+v, %v", route, err)
	}
	admin, err := c.readTopology(c.ctx, c.west)
	if err != nil || !reflect.DeepEqual(admin.MotionBarriers, c.config.MotionBarriers) {
		t.Fatalf("administrative topology lost motion barriers: %+v, %v", admin, err)
	}
	t.Log("v3 routing kept its strict legacy shape; administrative topology exposes the motion barriers")
}

func nativeMotionStat(ctx context.Context, client *http.Client, endpoint, name string) (uint64, error) {
	result, err := nativeMotionStats(ctx, client, endpoint, name)
	return result[name], err
}

func nativeMotionStats(ctx context.Context, client *http.Client, endpoint string, names ...string) (map[string]uint64, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metrics returned HTTP %d", response.StatusCode)
	}
	pending := make(map[string]bool, len(names))
	for _, name := range names {
		pending[name] = true
	}
	result := make(map[string]uint64, len(pending))
	scanner := bufio.NewScanner(io.LimitReader(response.Body, 1<<20))
	for scanner.Scan() {
		name, raw, found := strings.Cut(scanner.Text(), " ")
		if !found || !pending[name] {
			continue
		}
		count, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", name, err)
		}
		result[name] = count
		delete(pending, name)
		if len(pending) == 0 {
			return result, nil
		}
	}
	return nil, fmt.Errorf("missing metrics %v: %v", pending, scanner.Err())
}

func awaitBarrierRestart(t *testing.T, c *authorityCluster, store *authority.Store, old authority.Record) authority.Record {
	t.Helper()
	var after authority.Record
	waitFor(t, c.ctx, "west motion authority recovered under a new incarnation", func(ctx context.Context) error {
		row, err := store.GetActive(ctx, old.Authority.Entity)
		if err != nil {
			return err
		}
		if row.Authority.Node != "west" || row.Authority.Cell != "west" || row.Authority.Incarnation == old.Authority.Incarnation ||
			row.Authority.Epoch != old.Authority.Epoch+1 || row.Fencing == "" || row.Fencing == old.Fencing {
			return fmt.Errorf("authority still uses its former fence or incarnation: %+v", row)
		}
		if !reflect.DeepEqual(row.State, old.State) {
			t.Fatalf("worker restart changed stopped motion state: %+v", row)
		}
		after = row
		return nil
	})
	return after
}

func checkBarrierProjections(t *testing.T, c *authorityCluster, rows ...authority.Record) {
	t.Helper()
	expected := make(map[foundation.EntityID]authority.Record, len(rows))
	for _, row := range rows {
		expected[row.Authority.Entity] = row
	}
	for node, endpoint := range map[foundation.NodeID]string{"west": c.west, "east": c.east} {
		waitFor(t, c.ctx, "exact global and local motion projections on "+string(node), func(ctx context.Context) error {
			var views []entity.View
			if err := c.call(ctx, endpoint, "/v1/query", c.config.Bounds, &views); err != nil {
				return err
			}
			globalSeen := make(map[foundation.EntityID]bool, len(views))
			for _, view := range views {
				row, exists := expected[view.ID]
				if !exists || globalSeen[view.ID] || view.Position != row.State.Position || view.Version != row.State.ViewVersion {
					return fmt.Errorf("world projection returned stale, unknown, or duplicate entity: %+v", view)
				}
				globalSeen[view.ID] = true
			}
			if len(globalSeen) != len(expected) {
				return fmt.Errorf("world projection is missing entities: %+v", views)
			}
			var frame mesh.ReplicaFrame
			if err := mesh.Call(ctx, c.client, endpoint, "/internal/v1/replica", c.config.Secret,
				mesh.ReplicaRequest{Bounds: c.config.Bounds}, &frame); err != nil || !frame.Reset {
				return fmt.Errorf("local Real snapshot unavailable: %v", err)
			}
			localSeen := make(map[foundation.EntityID]bool, len(frame.Changes))
			for _, change := range frame.Changes {
				row, exists := expected[change.ID]
				replica := change.Replica
				if !exists || localSeen[change.ID] || row.Authority.Node != node || replica == nil || replica.Owner != row.Authority.Cell ||
					replica.Epoch != row.Authority.Epoch || replica.View.ID != change.ID || replica.View.Position != row.State.Position {
					return fmt.Errorf("entity %d has an invalid or duplicate local Real projection from %s", change.ID, node)
				}
				localSeen[change.ID] = true
			}
			for id, row := range expected {
				if (row.Authority.Node == node) != localSeen[id] {
					return fmt.Errorf("entity %d missing or extra in %s local frame", id, node)
				}
			}
			return nil
		})
	}
}

func rejectOtherMotionPolicies(t *testing.T, c *authorityCluster, store *authority.Store, rows ...authority.Record) {
	t.Helper()
	without := c.config
	without.MotionBarriers = nil
	raw, err := json.Marshal(without)
	if err != nil || bytes.Contains(raw, []byte("motion_barriers")) {
		t.Fatalf("compatibility configuration retained MotionBarriers: %v", err)
	}
	path := filepath.Join(c.work, "mesh-without-motion-barriers.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, binary, diagnostic string
	}{
		{name: "missing_policy", binary: c.world, diagnostic: "motion barriers differ from durable topology"},
		{name: "legacy_worker", binary: os.Getenv("DWE_TEST_LEGACY_WORLDD"), diagnostic: "invalid stored topology"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireWorkerRejectsMode(t, c, store, path, tc.binary, tc.diagnostic, rows...)
		})
	}
}

func requireWorkerRejectsMode(t *testing.T, c *authorityCluster, store *authority.Store, path, binary, diagnostic string, rows ...authority.Record) {
	t.Helper()
	if binary == "" {
		t.Skip("set DWE_TEST_LEGACY_WORLDD to an older worldd binary for mixed-version acceptance")
	}
	member, err := store.Member(c.ctx, "west")
	if err != nil {
		t.Fatal(err)
	}
	topology, err := store.TopologyState(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	address := authorityAddresses(t, 1)[0]
	ctx, cancel := context.WithTimeout(c.ctx, 8*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, binary, "-mesh", path, "-node", "west",
		"-listen", address, "-advertise", "http://"+address, "-directory", c.directory, "-store", c.store)
	out, err := command.CombinedOutput()
	var exit *exec.ExitError
	if ctx.Err() != nil || !errors.As(err, &exit) || !bytes.Contains(out, []byte(diagnostic)) ||
		bytes.Contains(out, []byte("mesh worker ready")) {
		t.Fatalf("incompatible Worker did not clearly fail before serving: %v\n%s", err, out)
	}
	if current, err := store.Member(c.ctx, "west"); err != nil || current != member {
		t.Fatalf("incompatible Worker changed live registration: %+v, %v", current, err)
	}
	if current, err := store.TopologyState(c.ctx); err != nil || !reflect.DeepEqual(current, topology) {
		t.Fatalf("incompatible Worker changed durable topology: %+v, %v", current, err)
	}
	for _, row := range rows {
		if current := failoverRecord(t, c.ctx, store, row.Authority.Entity); !reflect.DeepEqual(current, row) {
			t.Fatalf("incompatible Worker changed durable authority: %+v", current)
		}
	}
	t.Logf("Worker rejected before registration or writes: %s", bytes.TrimSpace(out))
}
