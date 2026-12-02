package workload

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

type slgDispatchRuntime struct {
	profile.PlanRuntime
	mu      sync.Mutex
	rows    map[foundation.EntityID]*entity.Record
	intents map[foundation.EntityID][]simulation.Plan
	arrive  map[foundation.EntityID]bool
	pending map[foundation.EntityID]entity.Command
	queries int
	commit  func(context.Context, foundation.EntityID) error
}

func (r *slgDispatchRuntime) Spawn(_ context.Context, spec entity.Spec) (foundation.EntityID, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := foundation.EntityID(len(r.rows) + 1)
	record, err := entity.NewRecord(id, spec)
	if err == nil {
		r.rows[id] = record
	}
	return id, err
}

func (r *slgDispatchRuntime) View(_ context.Context, id foundation.EntityID) (entity.View, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	row := r.rows[id]
	if row == nil {
		return entity.View{}, entity.ErrNotFound
	}
	if due, ok := r.pending[id]; ok && r.arrive[id] {
		if err := row.Apply(due); err != nil {
			return entity.View{}, err
		}
		delete(r.pending, id)
	}
	return row.View(), nil
}

func (r *slgDispatchRuntime) SubmitPlan(ctx context.Context, plan simulation.Plan) error {
	id := plan.Command.Target
	var result error
	if r.commit != nil {
		result = r.commit(ctx, id)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.intents[id] = append(r.intents[id], plan)
	if result == nil || errors.Is(result, authoritykv.ErrResultUnknown) {
		if err := r.rows[id].Apply(plan.Command); err != nil {
			return err
		}
		r.pending[id] = plan.Timers[0].Command
	}
	return result
}

func (r *slgDispatchRuntime) Query(context.Context, interest.Region) ([]entity.View, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queries++
	return nil, nil
}

func newDispatchScenario(t *testing.T, width, count int) (*slgScenario, *slgDispatchRuntime) {
	t.Helper()
	bounds := foundation.Bounds{Min: foundation.Vec2{}, Max: foundation.Vec2{X: 128, Y: 128}}
	config := runConfig{bounds: bounds, rounds: 3, Config: Config{
		Scenario: "slg", Distribution: "zoom", SLGTroopParallelism: width,
		Entities: count, Movers: count, Observers: 8, BatchAOI: true,
	}}
	runtime := &slgDispatchRuntime{
		rows: make(map[foundation.EntityID]*entity.Record), intents: make(map[foundation.EntityID][]simulation.Plan),
		pending: make(map[foundation.EntityID]entity.Command), arrive: make(map[foundation.EntityID]bool),
	}
	conf := slg.DefaultConfig()
	conf.Bounds = bounds
	conf.Now = func() time.Time { return time.Unix(100, 0).UTC() }
	game, err := slg.New(runtime, conf)
	if err != nil {
		t.Fatal(err)
	}
	env := &environment{config: config, report: new(Report), random: rand.New(rand.NewSource(42))}
	scenario := &slgScenario{environment: env, game: game}
	if err := scenario.seed(context.Background()); err != nil {
		t.Fatal(err)
	}
	return scenario, runtime
}

func TestSLGDispatchSeededOffersAndCameraPlanAcrossWidths(t *testing.T) {
	ctx := context.Background()
	serial, sr := newDispatchScenario(t, 1, 12)
	parallel, pr := newDispatchScenario(t, 8, 12)
	for _, r := range []*slgDispatchRuntime{sr, pr} {
		for _, id := range []foundation.EntityID{1, 4, 7} {
			r.arrive[id] = true
		}
	}
	for round := range 2 {
		serial.step(ctx, round)
		parallel.step(ctx, round)
		if !reflect.DeepEqual(sr.intents, pr.intents) || !reflect.DeepEqual(serial.troops, parallel.troops) {
			t.Fatal("dispatch width changed the requested trajectories or troop results")
		}
		timeline := parallel.report.SLGPhaseRounds[round]
		launches := 12
		if round == 1 {
			launches = 3
		}
		if timeline.Round != round || timeline.Launch.Confirmed != launches || timeline.Poll.Confirmed != 12 ||
			timeline.Poll.Arrivals != 3 || timeline.Poll.OverdueObserved != 9 || timeline.Cameras.Confirmed != 9 {
			t.Fatalf("incorrect phase accounting: %+v %+v %+v", timeline.Launch, timeline.Poll, timeline.Cameras)
		}
	}
	if parallel.report.Arrivals != 6 || parallel.report.MarchesPending != 9 || pr.queries != 2 {
		t.Fatalf("incorrect phased totals: %+v", parallel.report)
	}
	// A different set of ready troops still consumes the same RNG sequence
	// and leaves the same cameras and every shared eligible destination.
	parallel.troops[0].marching = true
	a, camerasA := serial.planDispatchRound(ctx, 2)
	b, camerasB := parallel.planDispatchRound(ctx, 2)
	if len(a) != len(b)+1 || !reflect.DeepEqual(a[1:], b) || !reflect.DeepEqual(camerasA, camerasB) ||
		serial.random.Float64() != parallel.random.Float64() {
		t.Fatal("arrival-dependent eligibility changed the offered geometry")
	}
}

func TestSLGDispatchCancellationKeepsConfirmedAndUnknownOutcomesSeparate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	scenario, runtime := newDispatchScenario(t, 4, 12)
	inflight := make(chan foundation.EntityID, 12)
	runtime.commit = func(ctx context.Context, id foundation.EntityID) error {
		inflight <- id
		<-ctx.Done()
		switch id {
		case 1:
			return nil
		case 2:
			return authoritykv.ErrResultUnknown
		default:
			return ctx.Err()
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		scenario.step(ctx, 0)
	}()
	claimed := make(map[foundation.EntityID]bool)
	for range 4 {
		select {
		case id := <-inflight:
			claimed[id] = true
		case <-ctx.Done():
			t.Fatal("dispatch did not admit four distinct in-flight requests")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("canceled dispatch did not join its workers")
	}
	if len(claimed) != 4 || len(runtime.intents) != 4 || runtime.queries != 0 || len(runtime.pending) != 2 {
		t.Fatalf("unexpected committed or attempted requests: claimed=%v pending=%v", claimed, runtime.pending)
	}
	for id, requests := range runtime.intents {
		if !claimed[id] || len(requests) != 1 {
			t.Fatalf("entity %d was offered repeatedly", id)
		}
	}
	evidence := scenario.report.SLGPhaseRounds[0]
	if evidence.Launch.Planned != 12 || evidence.Launch.Attempts != 4 || evidence.Launch.Errors != 3 ||
		evidence.Launch.Confirmed != 1 || evidence.Poll != nil || evidence.Cameras != nil ||
		scenario.report.MarchesPending != 1 || scenario.report.Arrivals != 0 ||
		!scenario.troops[0].marching || scenario.troops[1].marching {
		t.Fatalf("partial round minted or lost receipts: %+v %+v", evidence, scenario.report)
	}
	if failed := scenario.work.finish(time.Second); failed.Attempts != 4 || failed.Errors != 3 ||
		failed.FirstError != authoritykv.ErrResultUnknown.Error() {
		t.Fatalf("partial phases were counted or reported in completion order: %+v", failed)
	}
}

func TestSLGDispatchLegacyReportAndValidation(t *testing.T) {
	run, err := Run(context.Background(), Config{Scenario: "slg", Distribution: "pan", Entities: 1, Samples: 1})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(run)
	if err != nil || strings.Contains(string(data), "slg_troop_parallelism") || strings.Contains(string(data), "slg_phase_rounds") {
		t.Fatalf("legacy SLG report changed shape: %s %v", data, err)
	}
	for _, c := range []Config{
		{Scenario: "mmo", MeshPath: "unused.json", SLGTroopParallelism: 8},
		{Scenario: "slg", Distribution: "war", MeshPath: "unused.json", SLGTroopParallelism: 8},
		{Scenario: "slg", Distribution: "arrivals", MeshPath: "unused.json", SLGTroopParallelism: 8},
		{Scenario: "slg", Distribution: "zoom", SLGTroopParallelism: 8},
		{Scenario: "slg", Distribution: "pan", MeshPath: "unused.json", SLGTroopParallelism: 33},
	} {
		if _, err := c.prepare(); err == nil || !strings.Contains(err.Error(), "slg-troop-parallelism") {
			t.Fatalf("invalid phased dispatch accepted: %+v %v", c, err)
		}
	}
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := mesh.Config{
		World: "fixture", Space: "main", Bounds: bounds,
		Assignments: []mesh.Assignment{{Node: "one", Cell: "main", Bounds: bounds}},
		Secret:      "fixture", ClientToken: "client", ChunkSize: 16, IndexSize: 16,
		TickInterval: 50 * time.Millisecond, EventLimit: 8, HistoryLimit: 8, CacheLimit: 8, CacheMaxAge: time.Second,
		SimulationMode: simulation.EventDriven,
	}
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "mesh.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, width := range []int{1, 8} {
		request := Config{Scenario: "slg", Distribution: "zoom", Entities: 12, Movers: 4,
			MeshPath: path, Worlds: []string{"http://127.0.0.1:10000"}, SLGTroopParallelism: width}
		if prepared, err := request.prepare(); err != nil || prepared.SLGTroopParallelism != width || prepared.Parallelism != 1 {
			t.Fatalf("valid phased dispatch rejected or changed MMO option: %+v %v", prepared, err)
		}
	}
}

func TestFocusedCamerasPreserveSeededMarchOffers(t *testing.T) {
	ctx := context.Background()
	plain, _ := newDispatchScenario(t, 8, 12)
	focused, _ := newDispatchScenario(t, 8, 12)
	const chunk = 4
	origin := foundation.Vec2{X: 64, Y: 64}
	focused.config.SLGFocusedCameras = true
	for _, scenario := range []*slgScenario{plain, focused} {
		scenario.config.ChunkSize = chunk
		scenario.origin = origin
	}
	for round := range 3 {
		regularMarches, regularCameras := plain.planDispatchRound(ctx, round)
		focusedMarches, cameras := focused.planDispatchRound(ctx, round)
		if len(cameras) != len(regularCameras) || !reflect.DeepEqual(regularMarches, focusedMarches) {
			t.Fatal("focused cameras changed the number of observations or the offered marches")
		}
		center := origin.X + float64(round-1)*chunk
		for i, selection := range cameras {
			box := selection.Camera.Bounds
			x, y := (box.Min.X+box.Max.X)/2, (box.Min.Y+box.Max.Y)/2
			if x < center-3*chunk || x > center+3*chunk || y < origin.Y-3*chunk || y > origin.Y+3*chunk ||
				selection.Actor != regularCameras[i].Actor || selection.Camera.Zoom != regularCameras[i].Camera.Zoom {
				t.Fatalf("camera %d has invalid focus or LOD in round %d: %+v", i, round, selection)
			}
		}
	}
	if plain.random.Int63() != focused.random.Int63() {
		t.Fatal("focused cameras consumed a different portion of the seeded sequence")
	}
}
