package meshnode

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type dueReadyBatchKV struct {
	prepareTestBackend
	mu        sync.Mutex
	beforeCAS func() error
	checks    []authoritykv.Check
	cas       int
}

func (kv *dueReadyBatchKV) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	for _, write := range writes {
		if !strings.Contains(write.Key, "/records/") || write.Delete {
			continue
		}
		var record authority.Record
		if err := json.Unmarshal(write.Data, &record); err != nil {
			return false, 0, err
		}
		if record.Migration != nil && record.Migration.Stage == authority.TargetReady {
			kv.mu.Lock()
			kv.cas++
			kv.checks = slices.Clone(checks)
			change := kv.beforeCAS
			kv.beforeCAS = nil
			kv.mu.Unlock()
			if change != nil {
				if err := change(); err != nil {
					return false, 0, err
				}
			}
			break
		}
	}
	return kv.prepareTestBackend.TransactRevision(ctx, checks, writes)
}

func (kv *dueReadyBatchKV) readyCAS() (int, []authoritykv.Check) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.cas, kv.checks
}

func sealDueReadyCohort(t testing.TB, ctx context.Context, kv authoritykv.Store, width int) (*controlledHandoff, mesh.MigrationBatchNotice, []authority.Record) {
	t.Helper()
	return sealDueReadyCohortWithDeadline(t, ctx, kv, width, false)
}

func sealDueReadyCohortWithDeadline(t testing.TB, ctx context.Context, kv authoritykv.Store, width int, deadline bool) (*controlledHandoff, mesh.MigrationBatchNotice, []authority.Record) {
	t.Helper()
	fixture := newControlledHandoffCohortWithDeadline(t, ctx, kv, width, false, width, deadline)
	source, target := fixture.nodes[0], fixture.nodes[1]
	for _, worker := range fixture.nodes {
		worker.config.SimulationMode = simulation.EventDriven
		worker.config.DurableEventTimerTransfer = true
		worker.config.DurableEventTimerReadyBatch = true
		worker.config.DurableEventTimerActivation = deadline
	}
	now := time.Now().UTC()
	top := source.topology.Load()
	notice := mesh.MigrationBatchNotice{Source: source.identity()}
	rows := make([]authority.Record, 0, width)
	for _, row := range fixture.before {
		id := row.Authority.Entity
		state, err := entity.Restore(row.State)
		if err != nil {
			t.Fatal(err)
		}
		if err := state.Apply(entity.Command{Target: id, Kind: entity.SetVelocity}); err != nil {
			t.Fatal(err)
		}
		arrival := entity.Command{Target: id, Kind: entity.MoveAndSetComponent,
			Vector: foundation.Vec2{X: 1, Y: row.State.Position.Y},
			Key:    "march", Component: entity.Component{Data: []byte("arrived"), Public: true}}
		timer := authority.Timer{Group: "march", ID: "arrive", At: now.Add(-time.Second), Command: arrival}
		remaining := []authority.Timer{{Group: "march", ID: "return", At: now.Add(time.Minute), Command: arrival}}
		row, err = source.store.Commit(ctx, source.identity(), row, authority.Update{
			State: state.Snapshot(), Timers: append(slices.Clone(remaining), timer),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := state.Apply(arrival); err != nil {
			t.Fatal(err)
		}
		key, err := timer.FiringKey()
		if err != nil {
			t.Fatal(err)
		}
		migrationID, err := randomID()
		if err != nil {
			t.Fatal(err)
		}
		sealed, err := source.store.BeginDueTimerTransfer(ctx, source.identity(), row, authority.Migration{
			ID: migrationID, Target: target.identity(), TargetCell: target.member.Cell,
			GeometryVersion: top.value.EffectiveGeometryVersion(), Destination: state.Snapshot(),
			Key: &key, Effect: &arrival, Timers: remaining,
		}, now, top.revision)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, sealed)
		notice.Moves = append(notice.Moves, mesh.MigrationNotice{Entity: id, MigrationID: migrationID})
	}
	return fixture, notice, rows
}

func TestDueTimerReadyBatchChangesOnlyReadiness(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		verifyDueTimerReadyBatch(t, authoritykv.NewMemory())
	})
	if endpoint := os.Getenv("DWE_TEST_ETCD"); endpoint != "" {
		t.Run("native_etcd", func(t *testing.T) {
			backend, err := authoritykv.NewEtcd([]string{endpoint}, nil)
			if err != nil {
				t.Fatal(err)
			}
			verifyDueTimerReadyBatch(t, backend)
		})
	}
}

func verifyDueTimerReadyBatch(t *testing.T, backend prepareTestBackend) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	kv := &dueReadyBatchKV{prepareTestBackend: backend}
	f, notice, before := sealDueReadyCohort(t, ctx, kv, 4)
	source, target := f.nodes[0], f.nodes[1]
	request := func(client *http.Client, token string, req mesh.MigrationBatchNotice) error {
		return mesh.Call(ctx, client, target.member.Endpoint, readyDueTimersPath, token, req, nil)
	}
	disabled := &Node{config: target.config}
	disabled.config.DurableEventTimerReadyBatch = false
	recorder := httptest.NewRecorder()
	disabled.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, readyDueTimersPath, nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("disabled endpoint response: %d", recorder.Code)
	}
	var response *mesh.HTTPError
	if err := request(source.http, "client-token", notice); !errors.As(err, &response) || response.Status != http.StatusUnauthorized {
		t.Fatalf("peer auth was not required: %v", err)
	}
	bad := notice
	bad.Moves = slices.Clone(notice.Moves)
	bad.Moves[len(bad.Moves)-1].MigrationID = "stale-id"
	err := request(source.http, target.config.Secret, bad)
	if count, _ := kv.readyCAS(); err == nil || count != 0 {
		t.Fatalf("mixed stale batch attempted CAS: %v, attempts=%d", err, count)
	}
	bad.Moves[len(bad.Moves)-1] = bad.Moves[0]
	if err := request(source.http, target.config.Secret, bad); err == nil {
		t.Fatal("batch accepted a duplicate entity")
	}
	bad.Moves = make([]mesh.MigrationNotice, authority.MaxHandoffBatch+1)
	if err := request(source.http, target.config.Secret, bad); err == nil {
		t.Fatal("batch accepted a request above the row cap")
	}
	for _, row := range before {
		assertDueReadyRow(t, ctx, source, row, authority.Transferring)
	}

	// A previously persisted scalar Ready is a valid no-op within the cohort.
	if err := mesh.Call(ctx, source.http, target.member.Endpoint, "/internal/v2/ready", target.config.Secret, notice.Moves[0], nil); err != nil {
		t.Fatal(err)
	}
	first := assertDueReadyRow(t, ctx, source, before[0], authority.TargetReady)
	before[0] = first
	client := *source.http
	base := client.Transport
	client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
		reply, err := base.RoundTrip(request)
		if err == nil && request.URL.Path == readyDueTimersPath && reply.StatusCode == http.StatusOK {
			_ = reply.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return reply, err
	})
	if err := request(&client, target.config.Secret, notice); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected lost Ready acknowledgement: %v", err)
	}
	err = request(source.http, target.config.Secret, notice)
	count, checks := kv.readyCAS()
	if err != nil || count != 2 {
		t.Fatalf("retry should acknowledge Ready without another CAS: %v attempts=%d", err, count)
	}
	for i, row := range before {
		current := assertDueReadyRow(t, ctx, source, row, authority.TargetReady)
		if i == 0 && current.Revision != row.Revision {
			t.Fatal("Ready retry rewrote the earlier Ready row")
		}
	}
	assertDueReadyBatchCAS(t, ctx, f, checks, before)
	if got := target.localReplicas(f.bounds[1]); len(got) != 0 {
		t.Fatalf("Ready published uncommitted targets: %+v", got)
	}
}

func assertDueReadyRow(t testing.TB, ctx context.Context, source *Node, before authority.Record, stage authority.Stage) authority.Record {
	t.Helper()
	id := before.Authority.Entity
	current, err := source.store.Get(ctx, id)
	want := *before.Migration
	want.Stage = stage
	if err != nil || current.Authority != before.Authority || current.Fencing != before.Fencing ||
		!reflect.DeepEqual(current.Migration, &want) || !reflect.DeepEqual(current.State, before.State) ||
		!reflect.DeepEqual(current.Timers, before.Timers) {
		t.Fatalf("unexpected canonical row in %s: %+v err=%v", stage, current, err)
	}
	if hit, err := source.store.LookupReceipt(ctx, id, *before.Migration.Key); hit || err != nil {
		t.Fatalf("Ready changed settlement: hit=%t err=%v", hit, err)
	}
	return current
}

func assertDueReadyBatchCAS(t *testing.T, ctx context.Context, f *controlledHandoff, checks []authoritykv.Check, before []authority.Record) {
	t.Helper()
	expected := map[string]int64{
		f.prefix + "topology":             f.nodes[0].topology.Load().revision,
		f.prefix + "event-deadline-fence": 0,
		f.prefix + "placement-mode":       0,
	}
	members, err := f.kv.List(ctx, f.prefix+"members/")
	if err != nil || len(members) != 2 {
		t.Fatalf("member snapshot: %+v err=%v", members, err)
	}
	for _, member := range members {
		expected[member.Key] = member.Revision
	}
	for _, row := range before {
		key := dueReadyRecordKey(f, row.Authority.Entity)
		expected[key] = row.Revision
	}
	if len(checks) != len(expected) {
		t.Fatalf("missing or extra Ready fences: %+v", checks)
	}
	for _, check := range checks {
		if revision, found := expected[check.Key]; !found || revision != check.Revision {
			t.Fatalf("Ready did not compare %s at its exact revision: %+v", check.Key, checks)
		}
	}
}

func TestDueTimerReadyBatchFencesConcurrentChanges(t *testing.T) {
	for _, check := range []struct {
		label  string
		change func(context.Context, *controlledHandoff) error
	}{
		{"source", func(ctx context.Context, f *controlledHandoff) error {
			return replaceTimerTransferMember(ctx, f.nodes[0])
		}},
		{"target", func(ctx context.Context, f *controlledHandoff) error {
			return replaceTimerTransferMember(ctx, f.nodes[1])
		}},
		{"topology", func(ctx context.Context, f *controlledHandoff) error {
			key := f.prefix + "topology"
			row, found, err := f.kv.Get(ctx, key)
			if err != nil {
				return err
			}
			if !found {
				return authority.ErrNotFound
			}
			applied, err := f.kv.Transact(ctx, []authoritykv.Check{{Key: key, Revision: row.Revision}},
				[]authoritykv.Write{{Key: key, Data: row.Data}})
			if !applied && err == nil {
				return authority.ErrConflict
			}
			return err
		}},
	} {
		t.Run(check.label, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &dueReadyBatchKV{prepareTestBackend: authoritykv.NewMemory()}
			f, notice, before := sealDueReadyCohort(t, ctx, kv, 4)
			source, target := f.nodes[0], f.nodes[1]
			kv.mu.Lock()
			kv.beforeCAS = func() error { return check.change(ctx, f) }
			kv.mu.Unlock()
			err := mesh.Call(ctx, source.http, target.member.Endpoint, readyDueTimersPath, target.config.Secret, notice, nil)
			if count, _ := kv.readyCAS(); err == nil || count != 1 {
				t.Fatalf("stale control was accepted or CAS never attempted: %v attempts=%d", err, count)
			}
			for _, row := range before {
				assertDueReadyRow(t, ctx, source, row, authority.Transferring)
			}
		})
	}
}

// BenchmarkNativeDueTimerReadyCohort compares the same four sealed rows
// through real Worker handlers. Rows are rewound only in the fixture namespace.
func BenchmarkNativeDueTimerReadyCohort(b *testing.B) {
	if os.Getenv("DWE_BENCH_ETCD") == "" {
		b.Skip("DWE_BENCH_ETCD is not set")
	}
	for _, tc := range []struct {
		label           string
		batch, deadline bool
	}{
		{"scalar_parallel", false, false},
		{"batch", true, false},
		{"v5_scalar_parallel", false, true},
		{"v5_batch", true, true},
	} {
		b.Run(tc.label, func(b *testing.B) { benchmarkDueReadyCohort(b, tc.batch, tc.deadline) })
	}
}

func benchmarkDueReadyCohort(b *testing.B, batch, deadline bool) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	b.StopTimer()
	kv, kvRequests := controlledHandoffBackend(b)
	const width = 4
	f, notice, rows := sealDueReadyCohortWithDeadline(b, ctx, kv, width, deadline)
	source, target := f.nodes[0], f.nodes[1]
	reset := make([]authoritykv.Write, 0, 3*width)
	targetKey := base64.RawURLEncoding.EncodeToString([]byte(target.member.Node)) + "/"
	for _, row := range rows {
		key := dueReadyRecordKey(f, row.Authority.Entity)
		value, found, err := kv.Get(ctx, key)
		if err != nil || !found {
			b.Fatalf("missing fixture row: %v", err)
		}
		suffix := targetKey + strconv.FormatUint(uint64(row.Authority.Entity), 16)
		reset = append(reset, authoritykv.Write{Key: key, Data: value.Data},
			authoritykv.Write{Key: f.prefix + "work/v1/" + suffix, Delete: true})
		if deadline {
			reset = append(reset, authoritykv.Write{Key: f.prefix + "event-recovery/v1/" + suffix, Delete: true})
		}
	}
	ready := func(path string, payload any) error {
		return mesh.Call(ctx, source.http, target.member.Endpoint, path, target.config.Secret, payload, nil)
	}
	var backendCalls, peerCalls uint64
	b.ResetTimer()
	for step := range b.N {
		if step != 0 {
			if ok, err := kv.Transact(ctx, nil, reset); err != nil || !ok {
				b.Fatalf("reset sealed cohort: ok=%t err=%v", ok, err)
			}
		}
		beforeKV, beforePeer := kvRequests.Load(), f.peerRequests.Load()
		b.StartTimer()
		var outcomes [width]error
		if batch {
			outcomes[0] = ready(readyDueTimersPath, notice)
		} else {
			var wait sync.WaitGroup
			wait.Add(width)
			for i, move := range notice.Moves {
				go func() {
					defer wait.Done()
					outcomes[i] = ready("/internal/v2/ready", move)
				}()
			}
			wait.Wait()
		}
		b.StopTimer()
		for _, err := range outcomes {
			if err != nil {
				b.Fatal(err)
			}
		}
		backendCalls += kvRequests.Load() - beforeKV
		peerCalls += f.peerRequests.Load() - beforePeer
	}
	for _, row := range rows {
		assertDueReadyRow(b, ctx, source, row, authority.TargetReady)
	}
	b.ReportMetric(float64(backendCalls)/float64(b.N), "kv_http/op")
	b.ReportMetric(float64(peerCalls)/float64(b.N), "peer_http/op")
	b.ReportMetric(width, "ready_rows/op")
}

func dueReadyRecordKey(f *controlledHandoff, id foundation.EntityID) string {
	return f.prefix + "records/" + strconv.FormatUint(uint64(id), 16)
}
