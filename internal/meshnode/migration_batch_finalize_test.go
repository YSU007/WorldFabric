package meshnode

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestPeerFinalizeMotionBatchWitnessAndFallback(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		status      int
		body        string
		drop        bool
		unknown     bool
		uncommitted bool
	}{
		{name: "one-peer-call"},
		{name: "legacy-404", status: http.StatusNotFound},
		{name: "legacy-405", status: http.StatusMethodNotAllowed},
		{name: "early-ack", status: http.StatusOK, body: `{}`, unknown: true, uncommitted: true},
		{name: "application-404", status: http.StatusNotFound, body: `{"code":"entity_not_found"}`, unknown: true, uncommitted: true},
		{name: "lost-durable-ack", drop: true, unknown: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &prepareTestKV{prepareTestBackend: authoritykv.NewMemory()}
			fixture := newControlledHandoffCohort(t, ctx, kv, 1, true, 2)
			source, target := fixture.nodes[0], fixture.nodes[1]
			source.config.DurableTargetCommit = true
			before := slices.Clone(fixture.before)
			rows := slices.Clone(before)
			prepared, err := source.beginTickHandoffBatch(ctx, rows, tickHandoffTask{cell: target.member.Cell, indices: []int{0, 1}}, time.Now())
			if err != nil || prepared.prepared.Revision <= 0 || len(prepared.indices) != 2 {
				t.Fatalf("prepare delegated cohort: revision=%d, size=%d, error=%v", prepared.prepared.Revision, len(prepared.indices), err)
			}
			var paths []string
			base := source.http.Transport
			client := *source.http
			client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
				paths = append(paths, request.URL.Path)
				if request.URL.Path != finalizeMotionBatchPath {
					return base.RoundTrip(request)
				}
				body, err := request.GetBody()
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(body)
				_ = body.Close()
				var wire map[string]json.RawMessage
				if err != nil || json.Unmarshal(data, &wire) != nil {
					t.Fatalf("read finalize request: %v", err)
				}
				var notice mesh.FinalizeMotionBatchNotice
				if err := json.Unmarshal(data, &notice); err != nil || len(wire) != 3 ||
					notice.PrepareRevision != prepared.prepared.Revision || notice.Source != prepared.notice.Source ||
					!slices.Equal(notice.Moves, prepared.notice.Moves) {
					t.Fatalf("V4 did not send only the original references and Prepare revision: %v", err)
				}
				if scenario.status != 0 {
					return &http.Response{StatusCode: scenario.status, Body: io.NopCloser(strings.NewReader(scenario.body))}, nil
				}
				reply, err := base.RoundTrip(request)
				if !scenario.drop || err != nil {
					return reply, err
				}
				defer reply.Body.Close()
				if reply.StatusCode != http.StatusOK {
					t.Fatalf("target did not finish before dropping its response: %d", reply.StatusCode)
				}
				return nil, io.ErrUnexpectedEOF
			})
			source.http = &client
			kv.exactReads.Store(0)
			kv.casAttempts.Store(0)
			witnessed, err := source.executeHandoffBatch(ctx, rows, prepared)
			if want := scenario.status == 0 && !scenario.drop; (witnessed > 0) != want {
				t.Fatalf("topology witness=%d, expected valid witness=%t", witnessed, want)
			}
			if scenario.unknown {
				if !errors.Is(err, authoritykv.ErrResultUnknown) || !slices.Equal(paths, []string{finalizeMotionBatchPath}) {
					t.Fatalf("ambiguous V4 ran legacy batch or claimed success: paths=%v error=%v", paths, err)
				}
				if rows[0].Authority != before[0].Authority {
					t.Fatal("unwitnessed response changed source publication inputs")
				}
				stored, readErr := source.store.Get(ctx, before[0].Authority.Entity)
				if readErr != nil || stored.Migration == nil || (scenario.uncommitted && stored.Migration.Stage != authority.Transferring) ||
					(!scenario.uncommitted && stored.Migration.Stage != authority.Committed) {
					t.Fatalf("unconfirmed outcome was misclassified: %v", readErr)
				}
				if err := source.reconcileHandoffBatch(ctx, rows, prepared, err); err != nil {
					t.Fatal(err)
				}
			} else if scenario.status == 0 {
				if err != nil || !slices.Equal(paths, []string{finalizeMotionBatchPath}) || kv.exactReads.Load() != 3 || kv.casAttempts.Load() != 1 {
					t.Fatalf("V4 expected one peer exchange, three witnessed reads and one CAS: paths=%v reads=%d writes=%d error=%v",
						paths, kv.exactReads.Load(), kv.casAttempts.Load(), err)
				}
				if views := target.localReplicas(fixture.bounds[1]); len(views) != len(rows) {
					t.Fatalf("target did not publish before acknowledgment: %d views", len(views))
				}
			} else if err != nil || !slices.Equal(paths, []string{finalizeMotionBatchPath, readyBatchPath, activateBatchPath}) || kv.casAttempts.Load() != 2 {
				t.Fatalf("missing V4 route did not use the original batched protocol: paths=%v writes=%d error=%v", paths, kv.casAttempts.Load(), err)
			}
			for i, row := range rows {
				if !target.owns(row) || row.Authority.Epoch != before[i].Authority.Epoch+1 || row.Fencing == before[i].Fencing ||
					row.State.ViewVersion != before[i].State.ViewVersion+1 || row.Migration == nil || row.Migration.ID != prepared.notice.Moves[i].MigrationID {
					t.Fatalf("cohort row %d did not finish the original move once", i)
				}
			}
		})
	}
}

func TestPeerFinalizeMotionBatchRejectsUnauthenticatedOrUnboundedNotice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, false, 1)
	source, target := fixture.nodes[0], fixture.nodes[1]
	notice := mesh.FinalizeMotionBatchNotice{PrepareRevision: 1}
	for _, tc := range []struct {
		secret string
		want   int
	}{{"wrong", http.StatusUnauthorized}, {source.config.Secret, http.StatusBadRequest}} {
		err := mesh.Call(ctx, source.http, target.member.Endpoint, finalizeMotionBatchPath, tc.secret, notice, nil)
		var response *mesh.HTTPError
		if !errors.As(err, &response) || response.Status != tc.want {
			t.Fatalf("finalize response %v, want HTTP %d", err, tc.want)
		}
	}
}

type finalizeProjectionKV struct {
	*authoritykv.Memory
	afterPeer     atomic.Bool
	topologyReads atomic.Int32
}

func (kv *finalizeProjectionKV) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if kv.afterPeer.Load() && strings.HasSuffix(key, "/topology") {
		kv.topologyReads.Add(1)
	}
	return kv.Memory.Get(ctx, key)
}

func TestTickProjectionUsesFinalizationWitness(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cohort      int
		loseACK     bool
		mixedJobs   bool
		newTopology bool
	}{
		{name: "single cohort", cohort: handoffCohortWidth},
		{name: "parallel cohorts", cohort: handoffCohortWidth + 1},
		{name: "unconfirmed peer reply", cohort: 1, loseACK: true},
		{name: "scalar job", cohort: 1, mixedJobs: true},
		{name: "topology changed after target acknowledgement", cohort: 1, newTopology: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &finalizeProjectionKV{Memory: authoritykv.NewMemory()}
			fixture := newControlledHandoffCohort(t, ctx, kv, 8, true, tc.cohort)
			source, target := fixture.nodes[0], fixture.nodes[1]
			source.config.DurableTargetCommit = true
			if tc.mixedJobs {
				// A settled event uses the scalar slow path in addition to
				// the crossing cohort.
				source.config.DurableTickParallelism = 1
				row, err := source.store.Create(ctx, source.identity(), entity.Spec{Kind: "timer", Position: fixture.bounds[0].Min})
				if err != nil {
					t.Fatal(err)
				}
				timer := authority.Timer{
					ID: "settled", At: time.Now().Add(-time.Second),
					Command: entity.Command{Target: row.Authority.Entity, Kind: entity.Despawn},
				}
				if _, err := source.store.Commit(ctx, source.identity(), row, authority.Update{State: row.State, Timers: []authority.Timer{timer}}); err != nil {
					t.Fatal(err)
				}
			}
			client := *source.http
			base := client.Transport
			client.Transport = readyTransport(func(request *http.Request) (*http.Response, error) {
				reply, err := base.RoundTrip(request)
				if request.URL.Path != finalizeMotionBatchPath || err != nil || reply.StatusCode != http.StatusOK {
					return reply, err
				}
				if tc.newTopology {
					// Touch the stored topology to simulate a changed
					// storage fence with identical public geometry.
					topologyKey := fixture.prefix + "topology"
					row, exists, err := kv.Get(ctx, topologyKey)
					if err != nil || !exists {
						_ = reply.Body.Close()
						return nil, errors.Join(authority.ErrNotFound, err)
					}
					ok, _, err := kv.TransactRevision(ctx, []authoritykv.Check{{Key: topologyKey, Revision: row.Revision}},
						[]authoritykv.Write{{Key: topologyKey, Data: row.Data}})
					if err != nil || !ok {
						_ = reply.Body.Close()
						return nil, errors.Join(authority.ErrConflict, err)
					}
				}
				kv.afterPeer.Store(true)
				if tc.loseACK {
					_ = reply.Body.Close()
					return nil, io.ErrUnexpectedEOF
				}
				return reply, nil
			})
			source.http = &client
			err := fixture.tick(ctx, 0)
			if tc.newTopology {
				if !errors.Is(err, ErrTopologyChanging) || kv.topologyReads.Load() == 0 {
					t.Fatalf("new topology was not rechecked: %v", err)
				}
				if got := len(source.localReplicas(fixture.bounds[0])); got != tc.cohort {
					t.Fatalf("source published a change from a different topology: %d views", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, needFresh := kv.topologyReads.Load(), tc.loseACK || tc.mixedJobs; (got > 0) != needFresh {
				t.Fatalf("topology point reads after peer finalization=%d, expected fresh read=%t", got, needFresh)
			}
			if got := len(target.localReplicas(fixture.bounds[1])); got != tc.cohort {
				t.Fatalf("target published %d of %d movers", got, tc.cohort)
			}
			if got := len(source.localReplicas(fixture.bounds[0])); got != 0 {
				t.Fatalf("source still projects %d stale rows", got)
			}
			if !tc.loseACK && !tc.mixedJobs {
				fixture.verifyAndReverse(t, ctx, 0)
			}
		})
	}
}
