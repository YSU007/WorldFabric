package authority

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestEventMarkerUnionMatchesCurrentSet(t *testing.T) {
	const width = 5
	for priorMask := range 1 << width {
		for currentMask := range 1 << width {
			var prior, current, changes []eventWorkMarker
			for bit := range width {
				id := foundation.EntityID(bit + 1)
				wasPresent := priorMask&(1<<bit) != 0
				isPresent := currentMask&(1<<bit) != 0
				marker := eventWorkMarker{id: id, revision: 1}
				if wasPresent {
					prior = append(prior, marker)
				}
				if isPresent {
					if !wasPresent || bit%2 == 0 {
						marker.revision = 2
						changes = append(changes, marker)
					}
					current = append(current, marker)
				}
			}
			got, proved := unionWorkMarkers(prior, changes, int64(len(current)))
			if proved != (priorMask&^currentMask == 0) || (proved && !slices.Equal(got, current)) {
				t.Fatalf("prior=%05b current=%05b, union=%+v proof=%t", priorMask, currentMask, got, proved)
			}
		}
	}
}

func TestEventMarkerDeltaRetainsCompleteInventoryBeyondOnePage(t *testing.T) {
	ctx := context.Background()
	store, index, actor, _ := tickWorkFixture(t, true)
	const count = workTickMarkerPage + 1
	first := createAt(t, store, actor, 2)
	for i := 1; i < count; i++ {
		createAt(t, store, actor, 2)
	}
	cold, _, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || stats.FullMarkerRows != count || stats.MarkerDeltaAttempts != 0 || len(cold.Records) != count {
		t.Fatalf("cold inventory rows=%d stats=%+v err=%v", len(cold.Records), stats, err)
	}
	warm, proof, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || proof == nil || stats.MarkerDeltaAttempts != 1 || stats.MarkerDeltaProofs != 1 ||
		stats.FullMarkerRows != 0 || stats.MarkerDeltaRows != 0 || stats.CanonicalRequests != 0 || stats.MarkerRows != count ||
		!slices.Equal(warm.Indexed, cold.Indexed) {
		t.Fatalf("warm inventory rows=%d stats=%+v proof=%t err=%v", len(warm.Indexed), stats, proof != nil, err)
	}
	if _, err := store.Commit(ctx, actor, first, Update{State: first.State, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	added := createAt(t, store, actor, 2)
	after, _, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || stats.FullMarkerRows != count || stats.MarkerDeltaAttempts != 1 || stats.MarkerDeltaFallbacks != 1 ||
		stats.MarkerDeltaRows != 1 || stats.MarkerDeltaProofs != 0 || after.Revision < added.Revision ||
		len(after.Indexed) != count || slices.Contains(after.Indexed, first.Authority.Entity) ||
		!slices.Contains(after.Indexed, added.Authority.Entity) {
		t.Fatalf("same-size replacement did not refresh complete membership: stats=%+v revision=%d err=%v", stats, after.Revision, err)
	}
	again, _, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || stats.MarkerDeltaProofs != 1 || stats.FullMarkerRows != 0 || !slices.Equal(after.Indexed, again.Indexed) {
		t.Fatalf("did not resume delta reads after complete fallback: %+v %v", stats, err)
	}
}

func TestEventMarkerDeltaOrdersMixedWidthTimerMarkersByEntity(t *testing.T) {
	ctx := context.Background()
	store, index, actor, _ := tickWorkFixture(t, true)
	const left, right = foundation.EntityID(0xf), foundation.EntityID(0x10)
	rows := make(map[foundation.EntityID]Record, 2)
	for i := foundation.EntityID(1); i <= right; i++ {
		row := createAt(t, store, actor, 2)
		if row.Authority.Entity == left || row.Authority.Entity == right {
			rows[row.Authority.Entity] = row
		}
	}
	base, _, _, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || len(base.Indexed) != int(right) || len(rows) != 2 {
		t.Fatalf("incomplete marker baseline: %v", err)
	}
	at := time.Unix(1000, 0).UTC()
	for _, id := range []foundation.EntityID{left, right} {
		row := rows[id]
		updated, err := store.Commit(ctx, actor, row, Update{State: row.State, Timers: []Timer{{
			ID: "arrive", At: at, Command: entity.Command{Target: id, Kind: entity.Move, Vector: foundation.Vec2{X: 3}},
		}}})
		if err != nil {
			t.Fatal(err)
		}
		rows[id] = updated
	}
	work, proof, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || proof == nil || stats.MarkerDeltaRows != 2 || stats.MarkerDeltaProofs != 1 ||
		stats.MarkerDeltaFallbacks != 0 || stats.FullMarkerRows != 0 || stats.CanonicalRequests != 1 ||
		!slices.Equal(work.Indexed, base.Indexed) {
		t.Fatalf("mixed-width timers did not use the complete delta: stats=%+v error=%v", stats, err)
	}
	for _, id := range []foundation.EntityID{left, right} {
		row := work.Records[id-1]
		if row.Authority != rows[id].Authority || row.Revision != rows[id].Revision ||
			len(row.Timers) != 1 || row.Timers[0].Command.Target != id || !row.Timers[0].At.Equal(at) {
			t.Fatalf("timer for entity %x was lost or assigned to a different row", id)
		}
	}
}

type recordedEventMarkerReads struct {
	*recordedTickWorkReads
	afterDelta     func()
	deltaError     error
	deltaRevision  int64
	duplicateDelta bool
}

func (k *recordedEventMarkerReads) ListPrefixChanges(ctx context.Context, prefix string, after int64, limit int, keys []string) (authoritykv.PrefixChangesSnapshot, error) {
	if k.deltaError != nil {
		return authoritykv.PrefixChangesSnapshot{Revision: k.deltaRevision}, k.deltaError
	}
	result, err := k.Memory.ListPrefixChanges(ctx, prefix, after, limit, keys)
	if k.duplicateDelta && len(result.Changes) > 0 {
		result.Changes = append(result.Changes, result.Changes[0])
	}
	if k.afterDelta != nil {
		action := k.afterDelta
		k.afterDelta = nil
		action()
	}
	return result, err
}

func TestEventMarkerDeltaRejectsDuplicateDecodedIDs(t *testing.T) {
	ctx := context.Background()
	store, index, actor, ordinary := tickWorkFixture(t, true)
	kv := &recordedEventMarkerReads{recordedTickWorkReads: ordinary, duplicateDelta: true}
	store.kv = kv
	first := createAt(t, store, actor, 2)
	createAt(t, store, actor, 2)
	if _, _, _, err := index.ListForMarkerDeltaEventTick(ctx, actor); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit(ctx, actor, first, Update{State: first.State}); err != nil {
		t.Fatal(err)
	}
	work, _, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if !errors.Is(err, ErrWorkIndexSchema) || work.Revision != 0 || stats.MarkerDeltaRows != 2 || stats.MarkerDeltaFallbacks != 0 {
		t.Fatalf("duplicate marker escaped validation: stats=%+v err=%v", stats, err)
	}
}

func TestEventMarkerDeltaRefreshesControlsAfterLaterCanonicalRead(t *testing.T) {
	ctx := context.Background()
	store, index, actor, ordinary := tickWorkFixture(t, true)
	kv := &recordedEventMarkerReads{recordedTickWorkReads: ordinary}
	store.kv = kv
	first := createAt(t, store, actor, 2)
	if _, _, _, err := index.ListForMarkerDeltaEventTick(ctx, actor); err != nil {
		t.Fatal(err)
	}
	state, err := entity.Restore(first.State)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(entity.Command{Target: first.Authority.Entity, Kind: entity.SetComponent, Key: "private",
		Component: entity.Component{Data: []byte("changed")}}); err != nil {
		t.Fatal(err)
	}
	change, err := store.Commit(ctx, actor, first, Update{State: state.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	topology, found, err := kv.Get(ctx, store.topologyKey())
	if err != nil || !found {
		t.Fatal("could not read fixture topology")
	}
	newMember := testMember(actor.Node, "cell", "worker-restart")
	var topologyRevision int64
	kv.afterDelta = func() {
		if err := store.Detach(ctx, actor); err != nil {
			t.Fatal(err)
		}
		if err := store.Attach(ctx, newMember); err != nil {
			t.Fatal(err)
		}
		applied, revision, err := kv.TransactRevision(ctx, nil, []authoritykv.Write{{Key: topology.Key, Data: topology.Data}})
		if !applied || err != nil {
			t.Fatalf("change fixture topology revision: %t %v", applied, err)
		}
		topologyRevision = revision
	}
	sample, proof, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || proof == nil || stats.MarkerDeltaProofs != 1 || stats.MarkerDeltaRows != 1 ||
		stats.CanonicalRequests != 1 || sample.Revision != change.Revision || len(sample.Records) != 1 ||
		string(sample.Records[0].State.Components["private"].Data) != "changed" {
		t.Fatalf("event refresh did not carry the changed canonical row: stats=%+v proof=%t error=%v", stats, proof != nil, err)
	}
	if _, _, err := proof.Topology(ctx, false); !errors.Is(err, ErrNoMember) {
		t.Fatalf("retired incarnation accepted controls from before exact read: %v", err)
	}
	sample, current, stats, err := index.ListForMarkerDeltaEventTick(ctx, mesh.Identity{Node: newMember.Node, Incarnation: newMember.Incarnation})
	if err != nil || current == nil || stats.MarkerDeltaProofs != 1 || stats.CanonicalRequests != 0 {
		t.Fatalf("current member did not use a live marker proof: %+v %v", stats, err)
	}
	observed, _, err := current.Topology(ctx, false)
	if err != nil || observed.Revision != topologyRevision || sample.Revision < observed.Revision {
		t.Fatalf("current controls did not bind the newer topology: %+v %v", observed, err)
	}
}

func TestEventMarkerDeltaFallbackRejectsAnOlderCompleteHorizon(t *testing.T) {
	ctx := context.Background()
	store, index, actor, ordinary := tickWorkFixture(t, true)
	kv := &recordedEventMarkerReads{recordedTickWorkReads: ordinary}
	store.kv = kv
	createAt(t, store, actor, 2)
	base, _, _, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil {
		t.Fatal(err)
	}
	kv.deltaError, kv.deltaRevision = authoritykv.ErrReadLimit, base.Revision+1
	work, _, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if !errors.Is(err, ErrWorkIndexSchema) || work.Revision != 0 || stats.MarkerDeltaFallbacks != 1 {
		t.Fatalf("falling back below observed revision accepted: stats=%+v err=%v", stats, err)
	}
}

func TestEventMarkerDeltaNoExactFallbackRechecksIncarnation(t *testing.T) {
	ctx := context.Background()
	store, index, actor, ordinary := tickWorkFixture(t, true)
	kv := &recordedEventMarkerReads{recordedTickWorkReads: ordinary}
	store.kv = kv
	createAt(t, store, actor, 2)
	if _, _, _, err := index.ListForMarkerDeltaEventTick(ctx, actor); err != nil {
		t.Fatal(err)
	}
	kv.deltaError = authoritykv.ErrReadLimit
	if err := store.Detach(ctx, actor); err != nil {
		t.Fatal(err)
	}
	member := testMember(actor.Node, "cell", "restarted")
	if err := store.Attach(ctx, member); err != nil {
		t.Fatal(err)
	}
	work, proof, stats, err := index.ListForMarkerDeltaEventTick(ctx, actor)
	if err != nil || proof == nil || len(work.Indexed) != 1 || stats.FullMarkerRows != 1 ||
		stats.MarkerDeltaFallbacks != 1 || stats.CanonicalRequests != 0 {
		t.Fatalf("full fallback did not take the no-canonical path: stats=%+v err=%v", stats, err)
	}
	if _, _, err := proof.Topology(ctx, false); !errors.Is(err, ErrNoMember) {
		t.Fatalf("fallback accepted the retired incarnation: %v", err)
	}
}
