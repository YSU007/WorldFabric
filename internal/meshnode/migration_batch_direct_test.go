package meshnode

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestDirectMotionBatchWireAndFailurePolicy(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		status      int
		body        string
		fallback    bool
		drop        bool
		uncommitted bool
		superseded  bool
		optOut      bool
	}{
		{name: "direct"},
		{name: "legacy-404", status: http.StatusNotFound, fallback: true},
		{name: "legacy-405", status: http.StatusMethodNotAllowed, fallback: true},
		{name: "target-opted-out", fallback: true, optOut: true},
		{name: "typed-rejection", status: http.StatusConflict, body: `{"code":"direct_handoff_rejected"}`, fallback: true},
		{name: "generic-conflict", status: http.StatusConflict, body: `{"code":"stale_authority"}`, uncommitted: true},
		{name: "false-ack", status: http.StatusOK, body: `{}`, uncommitted: true},
		{name: "lost-committed-ack", drop: true},
		{name: "lost-ack-with-newer-record", drop: true, superseded: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			kv := &prepareTestKV{prepareTestBackend: authoritykv.NewMemory()}
			fixture := newControlledHandoffCohort(t, ctx, kv, 1, true, 2)
			source, target := fixture.nodes[0], fixture.nodes[1]
			source.config.DurableDirectHandoff = true
			target.config.DurableDirectHandoff = !scenario.optOut
			before := slices.Clone(fixture.before)
			var request mesh.DirectMotionBatchNotice
			var calls []string
			client := *source.http
			base := client.Transport
			client.Transport = readyTransport(func(req *http.Request) (*http.Response, error) {
				calls = append(calls, req.URL.Path)
				if req.URL.Path != directMotionBatchPath {
					return base.RoundTrip(req)
				}
				body, err := req.GetBody()
				if err != nil {
					t.Fatal(err)
				}
				defer body.Close()
				if err := json.NewDecoder(body).Decode(&request); err != nil {
					t.Fatal(err)
				}
				if request.TopologyRevision != source.topology.Load().revision || request.TopologyRevision <= 0 ||
					request.Step != source.config.TickInterval || request.Cutoff.IsZero() || request.Source != source.identity() ||
					request.Target != target.identity() || len(request.Moves) != len(before) {
					t.Fatal("V5 did not send the sampled topology and source/target pair")
				}
				for i, move := range request.Moves {
					row := before[i]
					if move.Entity != row.Authority.Entity || move.Revision != row.Revision || move.Version != row.State.Version ||
						move.Epoch != row.Authority.Epoch || move.Fence != row.Fencing || move.MigrationID == "" {
						t.Fatalf("V5 move %d did not carry the capture's authority guards", i)
					}
				}
				if scenario.status != 0 {
					return &http.Response{StatusCode: scenario.status, Body: io.NopCloser(strings.NewReader(scenario.body))}, nil
				}
				reply, err := base.RoundTrip(req)
				if !scenario.drop || err != nil {
					return reply, err
				}
				defer reply.Body.Close()
				if reply.StatusCode != http.StatusOK {
					t.Fatalf("target did not publish before its response: HTTP %d", reply.StatusCode)
				}
				if scenario.superseded {
					committed, err := target.store.Get(ctx, request.Moves[0].Entity)
					if err != nil {
						t.Fatal(err)
					}
					deleted, err := target.store.Commit(ctx, target.identity(), committed, authority.Update{State: committed.State, Deleted: true})
					if err != nil {
						t.Fatal(err)
					}
					if err := target.install(deleted); err != nil {
						t.Fatal(err)
					}
				}
				return nil, io.ErrUnexpectedEOF
			})
			source.http = &client
			kv.casAttempts.Store(0)
			err := fixture.tick(ctx, 0)
			if scenario.uncommitted {
				if !errors.Is(err, authoritykv.ErrResultUnknown) || kv.casAttempts.Load() != 0 ||
					!slices.Equal(calls, []string{directMotionBatchPath}) {
					t.Fatalf("uncertain V5 retried or claimed settlement: paths=%v writes=%d error=%v", calls, kv.casAttempts.Load(), err)
				}
				for _, row := range before {
					observed, err := source.store.Get(ctx, row.Authority.Entity)
					if err != nil || observed.Revision != row.Revision || observed.Authority != row.Authority {
						t.Fatalf("uncertain V5 mutated the source: %v", err)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("source could not observe the original IDs: %v", err)
			}
			expectedCalls := []string{directMotionBatchPath}
			expectedWrites := int32(1)
			if scenario.fallback {
				expectedCalls = append(expectedCalls, readyBatchPath, activateBatchPath)
				expectedWrites = 3
			}
			if scenario.superseded {
				expectedWrites++ // Test-only tombstone after the first commit.
			}
			if !slices.Equal(calls, expectedCalls) || kv.casAttempts.Load() != expectedWrites {
				t.Fatalf("unexpected peer or CAS replay: paths=%v, writes=%d", calls, kv.casAttempts.Load())
			}
			for i, row := range before {
				current, err := source.store.Get(ctx, row.Authority.Entity)
				if err != nil || !target.owns(current) || current.Authority.Epoch != row.Authority.Epoch+1 ||
					current.State.ViewVersion != row.State.ViewVersion+1 || current.Fencing == row.Fencing ||
					current.Deleted != (scenario.superseded && i == 0) {
					t.Fatalf("V5 repeated the step or retained the old owner for row %d: %v", i, err)
				}
				status, err := source.store.InspectMigration(ctx, row.Authority.Entity, request.Moves[i].MigrationID)
				if err != nil || status.Evidence != authority.MigrationEvidenceTerminal || status.Metadata.Stage != authority.Committed {
					t.Fatalf("missing immutable outcome for an original ID: %v", err)
				}
			}
			wantTarget := len(before)
			if scenario.superseded {
				wantTarget--
			}
			if len(source.localReplicas(fixture.bounds[0])) != 0 || len(target.localReplicas(fixture.bounds[1])) != wantTarget {
				t.Fatal("handoff did not retire the source projection after target publication")
			}
		})
	}
}

func TestDirectMotionBatchInvalidPeerAndStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 1)
	source, target := fixture.nodes[0], fixture.nodes[1]
	target.config.DurableDirectHandoff = true
	top := source.topology.Load()
	before := fixture.before[0]
	request := mesh.DirectMotionBatchNotice{
		Source: source.identity(), Target: target.identity(), Cutoff: time.Now(),
		TopologyRevision: top.revision, GeometryVersion: top.value.EffectiveGeometryVersion(), Step: 2 * target.config.TickInterval,
		Moves: []mesh.DirectMotionMove{{
			MigrationNotice: mesh.MigrationNotice{Entity: before.Authority.Entity, MigrationID: "invalid-direct"},
			Revision:        before.Revision, Epoch: before.Authority.Epoch, Version: before.State.Version, Fence: before.Fencing,
		}},
	}
	err := mesh.Call(ctx, source.http, target.member.Endpoint, directMotionBatchPath, "wrong", request, nil)
	var response *mesh.HTTPError
	if !errors.As(err, &response) || response.Status != http.StatusUnauthorized {
		t.Fatalf("non-peer request received %v, want 401", err)
	}
	err = mesh.Call(ctx, source.http, target.member.Endpoint, directMotionBatchPath, source.config.Secret, request, nil)
	if !directHandoffCanFallback(err) || directHandoffRejected(errors.Join(authoritykv.ErrResultUnknown, authority.ErrConflict)) {
		t.Fatalf("definite invalid step or ambiguous write was misclassified: %v", err)
	}
	current, err := source.store.Get(ctx, before.Authority.Entity)
	if err != nil || current.Revision != before.Revision {
		t.Fatalf("rejected peer request modified the record: %v", err)
	}
}

func TestObserveUncertainDirectHandoffRejectsSplitTerminalRevision(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixture := newControlledHandoffCohort(t, ctx, authoritykv.NewMemory(), 1, true, 2)
	source, target := fixture.nodes[0], fixture.nodes[1]
	top := source.topology.Load()
	rows := slices.Clone(fixture.before)
	request := mesh.DirectMotionBatchNotice{
		Source: source.identity(), Target: target.identity(), Cutoff: time.Now(), TopologyRevision: top.revision,
		GeometryVersion: top.value.EffectiveGeometryVersion(), Step: target.config.TickInterval,
	}
	for i, row := range rows {
		move := mesh.DirectMotionMove{
			MigrationNotice: mesh.MigrationNotice{Entity: row.Authority.Entity, MigrationID: "exact-cohort"},
			Revision:        row.Revision, Epoch: row.Authority.Epoch, Version: row.State.Version, Fence: row.Fencing,
		}
		one := request
		one.Moves = []mesh.DirectMotionMove{move}
		if err := target.store.CommitDirectTickHandoffBatch(ctx, target.identity(), one); err != nil {
			t.Fatalf("seed separate transfer %d: %v", i, err)
		}
		request.Moves = append(request.Moves, move)
	}
	if err := source.observeUncertainDirectHandoff(ctx, rows, []int{0, 1}, request, io.ErrUnexpectedEOF); !errors.Is(err, authoritykv.ErrResultUnknown) {
		t.Fatalf("individually durable moves were absorbed as an atomic cohort: %v", err)
	}
	for i, row := range rows {
		if row.Revision != fixture.before[i].Revision || row.Authority != fixture.before[i].Authority {
			t.Fatalf("unknown cohort changed source publication input %d", i)
		}
	}
}
