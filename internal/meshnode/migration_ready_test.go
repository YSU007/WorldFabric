package meshnode

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type readyTransport func(*http.Request) (*http.Response, error)

func (call readyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return call(r)
}

type readyStore struct {
	*authoritykv.Memory
	pointReads int
	loseReply  bool
}

func (kv *readyStore) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if strings.Contains(key, "/records/") {
		kv.pointReads++
	}
	return kv.Memory.Get(ctx, key)
}

func (kv *readyStore) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	ok, revision, err := kv.Memory.TransactRevision(ctx, checks, writes)
	if ok && kv.loseReply {
		kv.loseReply = false
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}

func TestHandoffReadyAcknowledgementUsesCanonicalStage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reads     int
		final     authority.Stage
		commitErr error
	}{
		{name: "ready", reads: 0, final: authority.Committed},
		{name: "target_already_committed", reads: 0, final: authority.Committed},
		{name: "ready_reply_lost", reads: 1, final: authority.Committed},
		{name: "committing_reply_lost", reads: 1, final: authority.Committed},
		{name: "early_ack", reads: 1, final: authority.Transferring, commitErr: ErrPeerUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kv := &readyStore{Memory: authoritykv.NewMemory()}
			n := newTickFixture(t, kv)
			dst := mesh.Member{Node: "east", Cell: "east", Incarnation: "ready-1", Endpoint: "http://localhost:8080"}
			target := mesh.Identity{Node: dst.Node, Incarnation: dst.Incarnation}
			transferring := startReadyHandoff(t, ctx, n, dst)
			n.http = &http.Client{Transport: readyTransport(func(req *http.Request) (*http.Response, error) {
				switch req.URL.Path {
				case "/internal/v2/ready":
					if tc.name != "early_ack" {
						ready, err := n.store.AdvanceFrom(req.Context(), target, transferring, authority.TargetReady)
						if err != nil {
							return nil, err
						}
						if tc.name == "target_already_committed" {
							if _, err := n.store.AdvanceFrom(req.Context(), target, ready, authority.Committed); err != nil {
								return nil, err
							}
						}
					}
					if tc.name == "ready_reply_lost" {
						return nil, io.ErrUnexpectedEOF
					}
					kv.loseReply = tc.name == "committing_reply_lost"
				case "/internal/v2/activate":
				default:
					return nil, errors.New("unexpected handoff request")
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})}

			kv.pointReads = 0
			outcome, err := n.driveMigration(ctx, transferring)
			if !errors.Is(err, tc.commitErr) {
				t.Fatalf("handoff returned %v, want %v", err, tc.commitErr)
			}
			if kv.pointReads != tc.reads {
				t.Fatalf("canonical point reads=%d, want %d", kv.pointReads, tc.reads)
			}
			stored := readTickMover(t, n, transferring.Authority.Entity)
			if stored.Migration == nil || outcome.Authority != stored.Authority || stored.Migration.Stage != tc.final {
				t.Fatalf("drive and canonical results disagree: %+v %+v", outcome, stored)
			}
			if tc.final == authority.Committed {
				if stored.Authority.Node != dst.Node || stored.Authority.Epoch != transferring.Authority.Epoch+1 || stored.Fencing == transferring.Fencing {
					t.Fatalf("committed handoff did not fence the source: %+v", stored)
				}
			} else if stored.Authority != transferring.Authority || stored.Fencing != transferring.Fencing {
				t.Fatalf("ACK without durable Ready changed authority: %+v", stored)
			}
		})
	}
}

func startReadyHandoff(t *testing.T, ctx context.Context, n *Node, dst mesh.Member) authority.Record {
	t.Helper()
	if err := n.store.Attach(ctx, dst); err != nil {
		t.Fatal(err)
	}
	bounds := n.config.Bounds
	top, err := n.store.ApplyTopology(ctx, mesh.TopologyPlan{
		ID: "split", ExpectedVersion: 1, Assignments: []mesh.Assignment{
			{Node: n.member.Node, Cell: n.member.Cell, Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
			{Node: dst.Node, Cell: dst.Cell, Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	start, err := n.store.Create(ctx, n.identity(), entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -5}})
	if err != nil {
		t.Fatal(err)
	}
	entityRecord, err := entity.Restore(start.State)
	if err != nil {
		t.Fatal(err)
	}
	command := entity.Command{Target: start.Authority.Entity, Kind: entity.Move, Vector: foundation.Vec2{X: 5}}
	if err := entityRecord.Apply(command); err != nil {
		t.Fatal(err)
	}
	current, err := n.store.Begin(ctx, n.identity(), start, authority.Migration{
		ID: "handoff", Target: mesh.Identity{Node: dst.Node, Incarnation: dst.Incarnation}, TargetCell: dst.Cell,
		GeometryVersion: top.EffectiveGeometryVersion(), Destination: entityRecord.Snapshot(),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, stage := range []authority.Stage{authority.Frozen, authority.Transferring} {
		current, err = n.store.AdvanceFrom(ctx, n.identity(), current, stage)
		if err != nil {
			t.Fatal(err)
		}
	}
	return current
}
