package authority

import (
	"context"
	"errors"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// The wrapper retains the native exact/scoped reads and all etcd comparisons.
// Its one-shot hooks set the order of the competing transactions or hide the
// successful page acknowledgement after real etcd has committed the writes.
type nativeMotionPageKV struct {
	*authoritykv.Etcd
	pageKey     string
	beforePage  func()
	losePageACK bool
	lostAt      int64
	lastWrites  []authoritykv.Write
}

func (k *nativeMotionPageKV) TransactRevision(ctx context.Context, checks []authoritykv.Check,
	writes []authoritykv.Write,
) (bool, int64, error) {
	hasPageWrite := k.pageKey != "" && slices.ContainsFunc(writes, func(w authoritykv.Write) bool {
		return w.Key == k.pageKey
	})
	if hasPageWrite {
		k.lastWrites = slices.Clone(writes)
		if hook := k.beforePage; hook != nil {
			k.beforePage = nil
			hook()
		}
	}
	ok, revision, err := k.Etcd.TransactRevision(ctx, checks, writes)
	if hasPageWrite && k.losePageACK && ok && err == nil && revision > 0 {
		k.losePageACK = false
		k.lostAt = revision
		return false, 0, authoritykv.ErrResultUnknown
	}
	return ok, revision, err
}

func TestNativeStickyMotionPageAuthorityMaterializationAndUnknownCommit(t *testing.T) {
	endpoint := os.Getenv("DWE_TEST_ETCD")
	if endpoint == "" {
		t.Skip("requires native etcd")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	etcd, err := authoritykv.NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	unique, err := newFence()
	if err != nil {
		t.Fatal(err)
	}
	namespace, shape := "native-sticky-motion-page-"+unique, stickyBoundaryShape()
	backend := &nativeMotionPageKV{Etcd: etcd}
	store, err := OpenStickyMotionPageTopology(ctx, backend, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	west, east := testMember("one", "west", "motion-page-west"), testMember("two", "east", "motion-page-east")
	for _, member := range []mesh.Member{west, east} {
		if err := store.Attach(ctx, member); err != nil {
			t.Fatal(err)
		}
	}
	source := memberIdentity(west)
	a, b := createMover(t, store, source, 2), createMover(t, store, source, 9.5)
	still := createAt(t, store, source, 4)
	pageKey := store.motionPages.pageKey(source.Node, a.Authority.Entity)
	if pageKey != store.motionPages.pageKey(source.Node, b.Authority.Entity) ||
		pageKey != store.motionPages.pageKey(source.Node, still.Authority.Entity) {
		t.Fatal("fixture must share one owner page")
	}
	backend.pageKey = pageKey
	baseKey := func(row Record) string {
		return store.motionPages.physicalRecordKey(store.recordKey(row.Authority.Entity))
	}
	raw := func(key string) authoritykv.Value {
		t.Helper()
		row, found, err := etcd.Get(ctx, key)
		if err != nil || !found || row.Revision <= 0 {
			t.Fatalf("expected populated physical key %q at a real revision: found=%t error=%v", key, found, err)
		}
		return row
	}
	bases := []authoritykv.Value{raw(baseKey(a)), raw(baseKey(b)), raw(baseKey(still))}
	now, step := time.Now().UTC(), time.Second
	cohort := func(s *Store, ids ...foundation.EntityID) (*MotionWriter, []Record) {
		t.Helper()
		writer, err := s.PrepareMotion(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		all, err := s.ListTick(ctx)
		if err != nil {
			t.Fatal(err)
		}
		rows := make([]Record, 0, len(ids))
		for _, id := range ids {
			index := slices.IndexFunc(all, func(r Record) bool { return r.Authority.Entity == id })
			if index < 0 || !writer.Accepts(all[index], now, step) {
				t.Fatalf("sample is missing an eligible scoped mover %d", id)
			}
			rows = append(rows, all[index])
		}
		return writer, rows
	}
	assertStep := func(before, after Record) {
		t.Helper()
		expected := before.State
		expected.Position.X += before.State.Velocity.X
		expected.Version++
		expected.ViewVersion++
		if after.Authority != before.Authority || after.Fencing != before.Fencing || after.Revision <= before.Revision ||
			!reflect.DeepEqual(after.State, expected) || !reflect.DeepEqual(after.Timers, before.Timers) {
			t.Fatalf("expected one fenced motion step: before=%+v after=%+v", before, after)
		}
	}
	writer, sample := cohort(store, a.Authority.Entity, b.Authority.Entity)
	written, err := writer.Commit(ctx, sample, now, step)
	if err != nil || len(written) != 2 {
		t.Fatalf("native page write: records=%d error=%v", len(written), err)
	}
	assertStep(a, written[0])
	assertStep(b, written[1])
	firstPage := raw(pageKey)
	if len(backend.lastWrites) != 1 || backend.lastWrites[0].Key != pageKey ||
		written[0].Revision != firstPage.Revision || written[1].Revision != firstPage.Revision {
		t.Fatalf("expected one physical put at both acknowledged revisions: writes=%d page=%d ack=[%d,%d]",
			len(backend.lastWrites), firstPage.Revision, written[0].Revision, written[1].Revision)
	}
	for _, base := range bases {
		if !reflect.DeepEqual(raw(base.Key), base) {
			t.Fatalf("page-only transaction rewrote canonical base %q", base.Key)
		}
	}

	// A bounded canonical scan materializes motion at the exact raw base
	// snapshot, including when the same physical page serves two cursors.
	prefix, cursor := store.motionPages.recordPrefix, ""
	for i, expected := range []Record{written[0], written[1], still} {
		page, more, err := authoritykv.ReadPage(ctx, store.kv, prefix, cursor, 1)
		if err != nil || len(page) != 1 || more != (i < 2) {
			t.Fatalf("read authoritative cursor %d: %d %t %v", i, len(page), more, err)
		}
		record, err := decodeRecord(page[0])
		if err != nil || !reflect.DeepEqual(record.State, expected.State) || record.Revision != expected.Revision ||
			page[0].Key != store.recordKey(expected.Authority.Entity) {
			t.Fatalf("read materialized row at cursor %d: %+v %v", i, record, err)
		}
		cursor = page[0].Key
	}

	// The legacy record namespace never exposes the stale physical base.
	legacy, err := New(etcd, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Get(ctx, b.Authority.Entity); !errors.Is(err, ErrNotFound) {
		t.Fatalf("legacy Get exposed a base without its compact motion page: %v", err)
	}
	if _, err := OpenStickyTopology(ctx, etcd, namespace, shape); !errors.Is(err, ErrPlacementMode) {
		t.Fatalf("legacy sticky opener accepted a compact namespace: %v", err)
	}

	reopened, err := OpenStickyMotionPageTopology(ctx, etcd, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	overSeam, placement, err := reopened.GetActivePlacement(ctx, b.Authority.Entity)
	if err != nil || !reflect.DeepEqual(overSeam, written[1]) || placement.Cell != "east" ||
		overSeam.Authority.Cell != "west" || overSeam.State.Position.X != 10.5 {
		t.Fatalf("fresh store did not recover position, placement and separate authority: %+v %+v %v", overSeam, placement, err)
	}
	if stationary := storedRecord(t, reopened, still.Authority.Entity); !reflect.DeepEqual(stationary, still) {
		t.Fatalf("same-page inactive entity acquired a phantom revision or position: %+v", stationary)
	}

	// A scalar command that still references the old base must lose once
	// the page is authoritative, even though the physical base is untouched.
	obsoleteReceipt := commandKey("command:stale-base", "unused original request")
	stale, err := entity.Restore(a.State)
	if err != nil {
		t.Fatal(err)
	}
	scalarChange := entity.Command{Target: a.Authority.Entity, Kind: entity.SetComponent, Key: "scalar",
		Component: entity.Component{Public: true, Data: []byte("materialized")}}
	if err := stale.Apply(scalarChange); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.Commit(ctx, source, a, Update{State: stale.Snapshot(), Key: &obsoleteReceipt, Effect: &scalarChange}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale scalar snapshot overwrote a newer page: %v", err)
	}
	if found, err := reopened.LookupReceipt(ctx, a.Authority.Entity, obsoleteReceipt); err != nil || found {
		t.Fatalf("rejected scalar fabricated a receipt: found=%t error=%v", found, err)
	}

	// The symmetric race stops the old page CAS after a scalar command
	// materializes A. B must not move as a partial result of that loser.
	writer, sample = cohort(store, a.Authority.Entity, b.Authority.Entity)
	var materialized Record
	scalarReceipt := commandKey("command:materialize", "native scalar writer")
	backend.beforePage = func() {
		current := storedRecord(t, reopened, a.Authority.Entity)
		state, err := entity.Restore(current.State)
		if err != nil {
			t.Fatal(err)
		}
		if err := state.Apply(scalarChange); err != nil {
			t.Fatal(err)
		}
		timer := Timer{ID: "retained-native-timer", At: now.Add(time.Hour), Command: scalarChange}
		materialized, err = reopened.Commit(ctx, source, current, Update{
			State: state.Snapshot(), Timers: []Timer{timer}, Key: &scalarReceipt, Effect: &scalarChange,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if results, err := writer.Commit(ctx, sample, now, step); !errors.Is(err, ErrConflict) || len(results) != 0 ||
		backend.beforePage != nil || materialized.Revision <= written[0].Revision {
		t.Fatalf("stale page succeeded after competing scalar: records=%d error=%v", len(results), err)
	}
	decoded, err := decodeRecord(raw(baseKey(a)))
	if err != nil || !reflect.DeepEqual(decoded, materialized) || decoded.State.Position != written[0].State.Position ||
		len(decoded.Timers) != 1 || !reflect.DeepEqual(raw(pageKey), firstPage) ||
		!reflect.DeepEqual(storedRecord(t, reopened, b.Authority.Entity), written[1]) {
		t.Fatalf("scalar did not materialize exact live position/timer or stale page partly applied: %+v %v", decoded, err)
	}

	writer, sample = cohort(store, b.Authority.Entity)
	backend.losePageACK = true
	if results, err := writer.Commit(ctx, sample, now, step); !errors.Is(err, authoritykv.ErrResultUnknown) ||
		len(results) != 0 || backend.lostAt <= materialized.Revision {
		t.Fatalf("lost durable page ACK became a known result: records=%d error=%v", len(results), err)
	}
	recovered, err := OpenStickyMotionPageTopology(ctx, etcd, namespace, shape)
	if err != nil {
		t.Fatal(err)
	}
	afterUnknown := storedRecord(t, recovered, b.Authority.Entity)
	assertStep(written[1], afterUnknown)
	if afterUnknown.Revision != backend.lostAt || raw(pageKey).Revision != backend.lostAt ||
		!reflect.DeepEqual(storedRecord(t, recovered, a.Authority.Entity), materialized) {
		t.Fatal("a later page commit resurrected A's obsolete entry or lost B's confirmed native write")
	}
	if _, err := writer.Commit(ctx, sample, now, step); !errors.Is(err, ErrConflict) {
		t.Fatalf("retrying the exact ambiguous cohort advanced B twice: %v", err)
	}
	if got := storedRecord(t, recovered, b.Authority.Entity); !reflect.DeepEqual(got, afterUnknown) {
		t.Fatalf("replayed page changed the acknowledged record: %+v", got)
	}

	west.Incarnation = "motion-page-west-reopened"
	if err := recovered.Attach(ctx, west); err != nil {
		t.Fatal(err)
	}
	reattached, err := recovered.Recover(ctx, memberIdentity(west), b.Authority.Entity)
	if err != nil || reattached.Authority.Epoch != afterUnknown.Authority.Epoch+1 ||
		reattached.Authority.Incarnation != west.Incarnation || reattached.Fencing == afterUnknown.Fencing ||
		!reflect.DeepEqual(reattached.State, afterUnknown.State) || reattached.Revision <= afterUnknown.Revision {
		t.Fatalf("new incarnation did not recover persisted overlay into a fenced row: %+v %v", reattached, err)
	}
	if _, err := recovered.Commit(ctx, source, afterUnknown, Update{State: afterUnknown.State}); !errors.Is(err, ErrFenced) {
		t.Fatalf("old incarnation could commit over a recovered row: %v", err)
	}
	if found, err := recovered.LookupReceipt(ctx, a.Authority.Entity, scalarReceipt); err != nil || !found {
		t.Fatalf("page materialization or recovery lost the scalar receipt: found=%t error=%v", found, err)
	}
	t.Logf("native compact motion used one physical write for two movers; page=%d scalar=%d unknown_commit=%d recovered=%d",
		firstPage.Revision, materialized.Revision, afterUnknown.Revision, reattached.Revision)
}
