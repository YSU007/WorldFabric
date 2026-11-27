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

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestDurableTickRebuildsScopeAfterCompactedContinuation(t *testing.T) {
	for _, twice := range []bool{false, true} {
		name := "retry succeeds"
		if twice {
			name = "second compaction fails closed"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			node, store := newObservedTickFixture(t, "scoped")
			old, err := node.store.Create(ctx, node.identity(), entity.Spec{Kind: "withdrawn"})
			if err != nil {
				t.Fatal(err)
			}
			staying, err := node.store.Create(ctx, node.identity(), entity.Spec{Kind: "existing"})
			if err != nil {
				t.Fatal(err)
			}
			if err := node.tick(ctx); err != nil {
				t.Fatal(err)
			}
			initialHorizon := node.scopeRevision
			initialTopology := node.projectedTopology.Load()
			initial := projectingIDs(node)
			if initialHorizon <= 0 || initialTopology <= 0 || !slices.Equal(initial, []foundation.EntityID{old.State.ID, staying.State.ID}) {
				t.Fatalf("invalid warmed projection at %d/%d: %v", initialHorizon, initialTopology, initial)
			}
			var (
				readCalls     int
				firstKey      string
				freshFirstKey string
				scopePrefix   string
				freshRevision int64
				inserted      authority.Record
			)
			transport := readyTransport(func(req *http.Request) (*http.Response, error) {
				type rangeWire struct {
					Key      []byte `json:"key"`
					Revision int64  `json:"revision,string"`
				}
				var request rangeWire
				if err := json.NewDecoder(req.Body).Decode(&request); err != nil || req.URL.Path != "/v3/kv/range" {
					t.Fatalf("invalid scope request: %+v %v", request, err)
				}
				readCalls++
				switch readCalls {
				case 1, 3:
					if request.Revision != 0 || string(request.Key) != scopePrefix {
						t.Fatalf("scan did not start at the prefix: %+v", request)
					}
					values, revision, err := store.Memory.ListRevision(ctx, scopePrefix)
					if err != nil || len(values) != 2 {
						t.Fatalf("scan capture: %+v %v", values, err)
					}
					more := readCalls == 1 || twice
					if readCalls == 1 {
						firstKey = values[0].Key
						if revision != initialHorizon {
							t.Fatalf("first scan captured %d, projected %d", revision, initialHorizon)
						}
					} else {
						freshRevision, freshFirstKey = revision, values[0].Key
					}
					if more {
						values = values[:1]
					}
					return scopeRangeReply(t, values, revision, more), nil
				case 2:
					if request.Revision != initialHorizon || string(request.Key) != firstKey+"\x00" {
						t.Fatalf("old cursor did not pin first page: %+v", request)
					}
					if _, err := node.store.Commit(ctx, node.identity(), old, authority.Update{State: old.State, Deleted: true}); err != nil {
						t.Fatal(err)
					}
					inserted, err = node.store.Create(ctx, node.identity(), entity.Spec{Kind: "inserted"})
					if err != nil {
						t.Fatal(err)
					}
				case 4:
					if !twice || request.Revision != freshRevision || string(request.Key) != freshFirstKey+"\x00" {
						t.Fatalf("unexpected continued read: %+v", request)
					}
				default:
					t.Fatal("scope scanner exceeded its one allowed restart")
				}
				return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(strings.NewReader(
					`{"code":11,"message":"etcdserver: mvcc: required revision has been compacted"}`))}, nil
			})
			paged, err := authoritykv.NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: transport})
			if err != nil {
				t.Fatal(err)
			}
			store.scopeSnapshot = func(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
				if !strings.HasPrefix(prefix, store.prefix()+"work/v1/") {
					t.Fatalf("unexpected work scope %s", prefix)
				}
				scopePrefix = prefix
				return paged.ListRevisionWithPageSize(ctx, prefix, 2)
			}
			err = node.tick(ctx)
			if twice {
				if !errors.Is(err, authoritykv.ErrSnapshotCompacted) || readCalls != 4 || node.scopeRevision != initialHorizon ||
					node.projectedTopology.Load() != initialTopology || !slices.Equal(projectingIDs(node), initial) {
					t.Fatalf("partial inventory was consumed: calls=%d horizon=%d IDs=%v %v", readCalls, node.scopeRevision, projectingIDs(node), err)
				}
				store.scopeSnapshot = nil
				if err := node.tick(ctx); err != nil {
					t.Fatal(err)
				}
			} else if err != nil || readCalls != 3 {
				t.Fatalf("one compaction interrupted the Worker tick: calls=%d err=%v", readCalls, err)
			}
			want := []foundation.EntityID{staying.State.ID, inserted.State.ID}
			if node.scopeRevision != freshRevision || node.scopeRevision <= initialHorizon || !slices.Equal(projectingIDs(node), want) {
				t.Fatalf("failed to install complete new inventory: horizon=%d want=%d IDs=%v want=%v",
					node.scopeRevision, freshRevision, projectingIDs(node), want)
			}
		})
	}
}

func projectingIDs(node *Node) []foundation.EntityID {
	replicas := node.localReplicas(node.config.Bounds)
	ids := make([]foundation.EntityID, len(replicas))
	for i, replica := range replicas {
		ids[i] = replica.View.ID
	}
	return ids
}

func scopeRangeReply(t *testing.T, values []authoritykv.Value, revision int64, more bool) *http.Response {
	t.Helper()
	type wireValue struct {
		Key      []byte `json:"key"`
		Data     []byte `json:"value"`
		Revision int64  `json:"mod_revision,string"`
	}
	var reply struct {
		Header struct {
			Revision int64 `json:"revision,string"`
		} `json:"header"`
		Rows []wireValue `json:"kvs"`
		More bool        `json:"more"`
	}
	reply.Header.Revision, reply.More = revision, more
	for _, val := range values {
		reply.Rows = append(reply.Rows, wireValue{Key: []byte(val.Key), Data: val.Data, Revision: val.Revision})
	}
	raw, err := json.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(raw)))}
}
