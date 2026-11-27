package authoritykv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func exerciseStore(t *testing.T, store Store) {
	t.Helper()
	ctx := context.Background()
	if _, present, err := store.Get(ctx, "entity/a"); present || err != nil {
		t.Fatalf("missing read = present %v, err %v", present, err)
	}

	src := []byte{1, 0, 255}
	checks := []Check{{Key: "entity/a"}, {Key: "entity/b"}}
	writes := []Write{{Key: "entity/a", Data: src}, {Key: "entity/b", Data: []byte("b")}}
	if ok, err := store.Transact(ctx, checks, writes); !ok || err != nil {
		t.Fatalf("transaction = %v, %v", ok, err)
	}
	src[0] = 0
	a, present, err := store.Get(ctx, "entity/a")
	if err != nil || !present || a.Key != "entity/a" || a.Revision == 0 || !bytes.Equal(a.Data, []byte{1, 0, 255}) {
		t.Fatalf("binary read = %+v, %v, %v", a, present, err)
	}
	a.Data[2] = 0
	list, err := store.List(ctx, "entity/")
	if err != nil || len(list) != 2 || list[0].Key != "entity/a" || list[1].Key != "entity/b" ||
		list[0].Revision != list[1].Revision || !bytes.Equal(list[0].Data, []byte{1, 0, 255}) {
		t.Fatalf("list = %+v, %v", list, err)
	}

	if ok, err := store.Transact(ctx, checks, []Write{{Key: "entity/a", Delete: true}}); ok || err != nil {
		t.Fatalf("stale transaction = %v, %v", ok, err)
	}
	if _, present, err := store.Get(ctx, "entity/a"); !present || err != nil {
		t.Fatalf("failed transaction mutated storage: present %v, err %v", present, err)
	}

	checks = []Check{{Key: "entity/a", Revision: a.Revision}}
	writes = []Write{{Key: "entity/a", Delete: true}, {Key: "entity/b", Data: []byte("new")}}
	if ok, err := store.Transact(ctx, checks, writes); !ok || err != nil {
		t.Fatalf("atomic delete and update = %v, %v", ok, err)
	}
	list, err = store.List(ctx, "entity/")
	if err != nil || len(list) != 1 || list[0].Key != "entity/b" ||
		list[0].Revision <= a.Revision || string(list[0].Data) != "new" {
		t.Fatalf("post-transaction list = %+v, %v", list, err)
	}
	if store, ok := store.(RevisionStore); ok {
		exerciseWriteRevision(t, store)
	}
}

func exerciseWriteRevision(t *testing.T, store RevisionStore) {
	t.Helper()
	ctx := context.Background()
	checks := []Check{{Key: "revision/a"}, {Key: "revision/b"}}
	writes := []Write{{Key: "revision/a", Data: []byte("a")}, {Key: "revision/b", Data: []byte("b")}}
	applied, revision, err := store.TransactRevision(ctx, checks, writes)
	if err != nil || !applied || revision <= 0 {
		t.Fatalf("missing successful write revision: %v %d %v", applied, revision, err)
	}
	for _, write := range writes {
		value, found, err := store.Get(ctx, write.Key)
		if err != nil || !found || value.Revision != revision {
			t.Fatalf("revision acknowledgement differs from %s: %+v %v", write.Key, value, err)
		}
	}
	if applied, revision, err := store.TransactRevision(ctx, checks, writes); err != nil || applied || revision != 0 {
		t.Fatalf("failed comparison reported a write revision: %v %d %v", applied, revision, err)
	}
}

func TestMemoryStore(t *testing.T) {
	exerciseStore(t, NewMemory())
}

func TestMemoryPrefixAndInputValidation(t *testing.T) {
	ctx := context.Background()
	s := NewMemory()
	writes := []Write{{Key: "a\xff"}, {Key: "a\xff\x00"}, {Key: "b"}, {Key: "\xff"}, {Key: "\xff\x00"}, {Key: "\x00"}}
	if ok, err := s.Transact(ctx, nil, writes); !ok || err != nil {
		t.Fatalf("transaction = %v, %v", ok, err)
	}
	for _, tc := range []struct {
		prefix string
		want   []string
	}{
		{prefix: "", want: []string{"\x00", "a\xff", "a\xff\x00", "b", "\xff", "\xff\x00"}},
		{prefix: "\xff", want: []string{"\xff", "\xff\x00"}},
		{prefix: "a\xff", want: []string{"a\xff", "a\xff\x00"}},
	} {
		values, err := s.List(ctx, tc.prefix)
		if got := keys(values); err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("List(%q) = %q, %v; want %q", tc.prefix, got, err, tc.want)
		}
	}

	bad := []struct {
		checks []Check
		writes []Write
	}{
		{checks: []Check{{}}},
		{checks: []Check{{Key: "x", Revision: -1}}},
		{writes: []Write{{}}},
		{writes: []Write{{Key: "x"}, {Key: "x", Delete: true}}},
		{writes: []Write{{Key: "x", Delete: true, Data: []byte("not allowed")}}},
	}
	for _, input := range bad {
		if ok, err := s.Transact(ctx, input.checks, input.writes); ok || !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid transaction = %v, %v", ok, err)
		}
	}
	if _, _, err := s.Get(ctx, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty key read error = %v", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if ok, err := s.Transact(canceled, nil, []Write{{Key: "canceled"}}); ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled transaction = %v, %v", ok, err)
	}
}

func TestMemoryConcurrentTransactionsExposeConsistentState(t *testing.T) {
	s := NewMemory()
	ctx := context.Background()
	var wg sync.WaitGroup
	var successful atomic.Int32
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			value := []byte(fmt.Sprint(i))
			checks := []Check{{Key: "a"}, {Key: "b"}}
			writes := []Write{{Key: "a", Data: value}, {Key: "b", Data: value}}
			ok, err := s.Transact(ctx, checks, writes)
			if err != nil {
				t.Error(err)
			}
			if ok {
				successful.Add(1)
			}
			list, err := s.List(ctx, "")
			if err != nil || len(list) != 2 || !bytes.Equal(list[0].Data, list[1].Data) || list[0].Revision != list[1].Revision {
				t.Errorf("inconsistent view %+v, %v", list, err)
			}
		}()
	}
	wg.Wait()
	if amount := successful.Load(); amount != 1 {
		t.Fatalf("simultaneous transactions succeeded %d times", amount)
	}
}

func keys(values []Value) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		result = append(result, value.Key)
	}
	return result
}
