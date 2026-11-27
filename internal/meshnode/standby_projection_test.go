package meshnode

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/protocol/mesh"
)

type standbyProjectionKV struct {
	*authoritykv.Memory
	beforeRecords func(context.Context)
	afterRecords  func(context.Context)
}

func (kv *standbyProjectionKV) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	records := len(keys) != 0 && strings.Contains(keys[0], "/records/")
	if records && kv.beforeRecords != nil {
		kv.beforeRecords(ctx)
	}
	rows, err := kv.Memory.GetMany(ctx, keys)
	if records && kv.afterRecords != nil {
		kv.afterRecords(ctx)
	}
	return rows, err
}

type standbyProjectionFixture struct {
	kv      *standbyProjectionKV
	standby *Node
	primary mesh.Member
	prefix  string
	layout  mesh.Topology
	record  authority.Record
	command mesh.CommandRequest
}

func newStandbyProjectionFixture(t *testing.T, ctx context.Context) *standbyProjectionFixture {
	t.Helper()
	kv := &standbyProjectionKV{Memory: authoritykv.NewMemory()}
	const namespace = "standby-projection"
	store, err := authority.New(kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	workIndex, err := store.EnsureRevisionedWorkIndex(ctx)
	if err != nil {
		t.Fatal(err)
	}
	primary := mesh.Member{Node: "west", Cell: "west", Incarnation: "primary-1", Endpoint: "http://primary"}
	spare := mesh.Member{Node: "spare", Cell: "west", Incarnation: "spare-1", Endpoint: "http://spare"}
	for _, member := range []mesh.Member{primary, spare} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -5, Y: -5}, Max: foundation.Vec2{X: 5, Y: 5}}
	layout, err := store.EnsureTopology(ctx, bounds, []mesh.Assignment{{Node: primary.Node, Cell: primary.Cell, Bounds: bounds}})
	if err != nil {
		t.Fatal(err)
	}
	before, err := store.Create(ctx, mesh.Identity{Node: primary.Node, Incarnation: primary.Incarnation}, entity.Spec{Kind: "stationary"})
	if err != nil {
		t.Fatal(err)
	}
	command := mesh.CommandRequest{ID: "known", Command: entity.Command{Target: before.Authority.Entity, Kind: entity.SetVelocity}}
	key, err := operationKey("command:", command.ID, command.Command)
	if err != nil {
		t.Fatal(err)
	}
	before, err = store.Commit(ctx, mesh.Identity{Node: primary.Node, Incarnation: primary.Incarnation},
		before, authority.Update{State: before.State, Key: key, Effect: &command.Command})
	if err != nil {
		t.Fatal(err)
	}
	node := &Node{
		config: mesh.Config{Bounds: bounds, Standby: []mesh.Standby{{Node: spare.Node, Cell: spare.Cell}}},
		member: spare, store: store, workIndex: workIndex, known: make(map[foundation.EntityID]knownProjection),
		feed: meshreplica.NewFeed(spare.Incarnation, 64),
	}
	top, err := newTopology(layout)
	if err != nil {
		t.Fatal(err)
	}
	node.topology.Store(top)

	// Construct the exact durable state between a bounded rewrite and the
	// final topology commit. The record and marker revisions will remain
	// unchanged at publication.
	prefix := "authority/" + base64.RawURLEncoding.EncodeToString([]byte(namespace)) + "/"
	id := strconv.FormatUint(uint64(before.Authority.Entity), 16)
	rowKey := prefix + "records/" + id
	workKey := func(owner foundation.NodeID) string {
		return prefix + "work/v1/" + base64.RawURLEncoding.EncodeToString([]byte(owner)) + "/" + id
	}
	before.Authority.Node = spare.Node
	before.Authority.Incarnation = spare.Incarnation
	before.Authority.Endpoint = spare.Endpoint
	before.Authority.Epoch++
	before.Fencing = "prepared-standby"
	raw, err := json.Marshal(before)
	if err != nil {
		t.Fatal(err)
	}
	applied, revision, err := kv.TransactRevision(ctx, []authoritykv.Check{{Key: rowKey, Revision: before.Revision}}, []authoritykv.Write{
		{Key: rowKey, Data: raw},
		{Key: workKey(primary.Node), Delete: true},
		{Key: workKey(spare.Node), Data: []byte{1}},
	})
	if err != nil || !applied {
		t.Fatalf("stage fixture: applied=%t error=%v", applied, err)
	}
	before.Revision = revision
	return &standbyProjectionFixture{
		kv: kv, standby: node, primary: primary, prefix: prefix, layout: layout, record: before, command: command,
	}
}

func (f *standbyProjectionFixture) publish(t *testing.T, ctx context.Context, node foundation.NodeID) *meshTopology {
	t.Helper()
	f.layout.Version++
	f.layout.Assignments[0].Node = node
	raw, err := json.Marshal(f.layout)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := f.kv.Transact(ctx, nil, []authoritykv.Write{{Key: f.prefix + "topology", Data: raw}}); err != nil || !applied {
		t.Fatalf("publish fixture: applied=%t error=%v", applied, err)
	}
	top, err := f.standby.currentTopology(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return top
}

func TestStandbyWaitsForLayoutBeforeProjectingOrRouting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := newStandbyProjectionFixture(t, ctx)
	n, id := f.standby, f.record.Authority.Entity
	top := n.topology.Load()
	if err := n.ready(ctx); err != nil {
		t.Fatalf("idle registration readiness: %v", err)
	}
	if err := n.hydrateTopology(ctx, top); err != nil {
		t.Fatal(err)
	}
	if err := n.tick(ctx); !errors.Is(err, ErrInactiveCell) {
		t.Fatalf("inactive tick returned %v", err)
	}
	if n.scopeRevision != 0 || n.projectedTopology.Load() != 0 || len(n.localReplicas(f.layout.Bounds)) != 0 {
		t.Fatalf("consumed provisional work: horizon=%d layout=%d", n.scopeRevision, n.projectedTopology.Load())
	}
	if _, err := n.replicaFrame(ctx, mesh.ReplicaRequest{Bounds: f.layout.Bounds}); !errors.Is(err, ErrInactiveCell) {
		t.Fatalf("inactive replica frame returned %v", err)
	}
	if raw, err := n.store.Get(ctx, id); err != nil || raw.Authority != f.record.Authority {
		t.Fatalf("recovery lost raw record: %+v, %v", raw.Authority, err)
	}
	if _, err := n.systemView(ctx, id); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("system view exposed staged state: %v", err)
	}
	if _, err := n.Command(ctx, f.command); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("ingress replay exposed staged authority: %v", err)
	}
	if _, err := n.commandLocal(ctx, f.record, f.command); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("routed velocity replay exposed staged authority: %v", err)
	}
	if err := n.Timer(ctx, mesh.TimerRequest{ID: "later", At: time.Now().Add(time.Hour), Command: f.command.Command}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("timer routed to inactive owner: %v", err)
	}

	published := f.publish(t, ctx, n.member.Node)
	if err := n.ready(ctx); err != nil {
		t.Fatalf("published registration readiness: %v", err)
	}
	views, err := n.Query(ctx, published.value.Bounds)
	if err != nil || len(views) != 1 || views[0].ID != id || views[0].Version != f.record.State.ViewVersion {
		t.Fatalf("first post-publication query: %+v, %v", views, err)
	}
	if n.known[id].revision != f.record.Revision || n.known[id].replica.Epoch != f.record.Authority.Epoch {
		t.Fatalf("static staged revision was not projected at publication: %+v", n.known[id])
	}
	if got, err := n.Command(ctx, f.command); err != nil || got != f.record.Authority {
		t.Fatalf("published replay: %+v, %v", got, err)
	}
}

func TestStandbyDiscardsHorizonWhenLayoutChangesDuringRead(t *testing.T) {
	for _, path := range []string{"hydrate", "tick"} {
		t.Run(path, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			f := newStandbyProjectionFixture(t, ctx)
			n := f.standby
			top := f.publish(t, ctx, n.member.Node)
			captured, resume := make(chan struct{}), make(chan struct{})
			defer closeUnlessClosed(resume)
			f.kv.afterRecords = func(ctx context.Context) {
				close(captured)
				select {
				case <-ctx.Done():
				case <-resume:
				}
			}
			done := make(chan error, 1)
			go func() {
				if path == "tick" {
					done <- n.tick(ctx)
					return
				}
				done <- n.hydrateTopology(ctx, top)
			}()
			select {
			case <-captured:
			case <-ctx.Done():
				t.Fatal("worker did not read its work rows")
			}
			f.publish(t, ctx, f.primary.Node)
			close(resume)
			if err := <-done; !errors.Is(err, ErrTopologyChanging) {
				t.Fatalf("racing layout read: %v", err)
			}
			if n.scopeRevision != 0 || n.projectedTopology.Load() != 0 || len(n.localReplicas(f.layout.Bounds)) != 0 {
				t.Fatalf("published a stale work horizon: horizon=%d layout=%d", n.scopeRevision, n.projectedTopology.Load())
			}
		})
	}
}

func TestStandbySettlesDueTimerOnceAfterPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := newStandbyProjectionFixture(t, ctx)
	n, record := f.standby, f.record
	command := entity.Command{Target: record.Authority.Entity, Kind: entity.SetComponent, Key: "done",
		Component: entity.Component{Public: true, Data: []byte("single settlement")}}
	timer := authority.Timer{ID: "due-while-staged", At: time.Unix(1, 0), Command: command}
	record.Timers = []authority.Timer{timer}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	id := strconv.FormatUint(uint64(record.Authority.Entity), 16)
	recordKey := f.prefix + "records/" + id
	workKey := f.prefix + "work/v1/" + base64.RawURLEncoding.EncodeToString([]byte(n.member.Node)) + "/" + id
	applied, err := f.kv.Transact(ctx, []authoritykv.Check{{Key: recordKey, Revision: record.Revision}}, []authoritykv.Write{
		{Key: recordKey, Data: raw}, {Key: workKey, Data: []byte{1}},
	})
	if err != nil || !applied {
		t.Fatalf("add staged timer: %t %v", applied, err)
	}
	key, err := operationKey("fire:", timer.ID, command)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.tick(ctx); !errors.Is(err, ErrInactiveCell) {
		t.Fatalf("unpublished standby tick: %v", err)
	}
	if settled, err := n.store.LookupReceipt(ctx, record.Authority.Entity, *key); err != nil || settled {
		t.Fatalf("timer settled before publication: %t %v", settled, err)
	}
	f.publish(t, ctx, n.member.Node)
	for range 2 {
		if err := n.tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	got, err := n.store.Get(ctx, record.Authority.Entity)
	if err != nil || len(got.Timers) != 0 || got.State.Version != record.State.Version+1 ||
		string(got.State.Components[command.Key].Data) != "single settlement" ||
		got.Authority != record.Authority || got.Fencing != record.Fencing {
		t.Fatalf("bad recovered timer state: %+v %v", got, err)
	}
	if settled, err := n.store.LookupReceipt(ctx, record.Authority.Entity, *key); err != nil || !settled {
		t.Fatalf("timer settlement receipt missing: %t %v", settled, err)
	}
}
