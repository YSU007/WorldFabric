package authoritykv

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
)

func TestMemoryExactMixedReadUsesIndependentRevisions(t *testing.T) {
	ctx := context.Background()
	store := NewMemory()
	put := func(writes ...Write) int64 {
		t.Helper()
		ok, revision, err := store.TransactRevision(ctx, nil, writes)
		if !ok || err != nil {
			t.Fatalf("populate exact read: %t, %v", ok, err)
		}
		return revision
	}
	first := put(Write{Key: "control"}, Write{Key: "unchanged"}, Write{Key: "moving"})
	later := put(Write{Key: "moving", Data: []byte("new")}, Write{Key: "unchanged"})
	requested := []string{"control", "missing", "unchanged", "moving"}
	filters := map[string]int64{"unchanged": later, "moving": first}
	values, revision, err := store.GetManyFiltered(ctx, requested, filters)
	if err != nil || revision != later || !slices.Equal(keys(values), []string{"control", "moving"}) ||
		values[0].Revision != first || values[1].Revision != later || string(values[1].Data) != "new" {
		t.Fatalf("mixed read %+v at %d: %v", values, revision, err)
	}
	filters["missing"] = first
	if values, revision, err := store.GetManyFiltered(ctx, requested, filters); len(values) != 0 || revision != 0 ||
		!errors.Is(err, ErrReadMissing) {
		t.Fatalf("failed existence compare returned %+v at %d: %v", values, revision, err)
	}
	for _, invalid := range []map[string]int64{{"not-requested": first}, {"unchanged": 0}, {"unchanged": math.MaxInt64}} {
		if _, _, err := store.GetManyFiltered(ctx, requested, invalid); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid revision filter accepted: %v, error %v", invalid, err)
		}
	}
	if _, _, err := store.GetManyFiltered(ctx, requested, map[string]int64{"moving": later + 1}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("older snapshot accepted: %v", err)
	}
}

func TestEtcdMixedReadRejectsOldRevisionAndUnfilteredValue(t *testing.T) {
	filter := exactReadFilter{after: map[string]int64{"b": 3}}
	requested := []string{"a", "b"}
	const headerTooOld = `{"header":{"revision":"2"},"succeeded":true,"responses":[{"response_range":{}},{"response_range":{}}]}`
	const unfiltered = `{"header":{"revision":"4"},"succeeded":true,"responses":[{"response_range":{}},{"response_range":{"kvs":[{"key":"Yg==","mod_revision":"3"}]}}]}`
	for _, reply := range []string{headerTooOld, unfiltered} {
		if _, _, err := decodeExactRead([]byte(reply), requested, filter, 3); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("invalid mixed read accepted: %s, error %v", reply, err)
		}
	}
	const missing = `{"header":{"revision":"4"},"succeeded":false}`
	if _, _, err := decodeExactRead([]byte(missing), requested, filter, 3); !errors.Is(err, ErrReadMissing) {
		t.Fatalf("missing filtered key not detected: %v", err)
	}
}
