package v1

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestWideViewportRejectsIncompleteOrMismatchedCaptures(t *testing.T) {
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}}
	query := Query{World: "world", Space: "space", Bounds: bounds, Limit: MaxPage + 1}
	tick, stamp := foundation.TickID(1), foundation.SimTime(time.Second)
	snapshot := Snapshot{WorldID: query.World, SpaceID: query.Space, InstanceID: "instance",
		TopologyVersion: 1, Tick: &tick, SimTimeNS: &stamp, SampledAt: time.Now().UTC(),
		Entities: make([]Entity, query.Limit)}
	for i := range snapshot.Entities {
		snapshot.Entities[i] = Entity{ID: foundation.EntityID(i + 1), Position: foundation.Vec2{X: 1}}
	}
	parts, err := encodeWideViewport(snapshot, query)
	if err != nil || len(parts) != 3 {
		t.Fatalf("expected a manifest and two bounded parts: %d %v", len(parts), err)
	}
	full := bytes.Join(parts, nil)
	got, err := readWideViewport(bytes.NewReader(full), query, "instance")
	if err != nil || len(got.Entities) != query.Limit || got.Entities[MaxPage].ID != MaxPage+1 {
		t.Fatalf("valid capture failed: %v %v", len(got.Entities), err)
	}
	withDuplicate := bytes.Join([][]byte{parts[0], parts[1], []byte(`[{"id":"1","position":{"X":1,"Y":0}}]` + "\n")}, nil)
	withOutOfBounds := bytes.Join([][]byte{parts[0], parts[1], []byte(`[{"id":"513","position":{"X":9,"Y":0}}]` + "\n")}, nil)
	for _, test := range []struct {
		name     string
		payload  []byte
		instance string
	}{
		{"missing part", bytes.Join(parts[:2], nil), "instance"},
		{"repeated entity", withDuplicate, "instance"},
		{"outside query", withOutOfBounds, "instance"},
		{"extra part", bytes.Join(append(parts, parts[2]), nil), "instance"},
		{"wrong instance", full, "other"},
		{"unknown version", bytes.Replace(full, []byte(`"version":"v1"`), []byte(`"version":"v2"`), 1), "instance"},
		{"oversized line", []byte(strings.Repeat("x", MaxPayload+1)), "instance"},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := readWideViewport(bytes.NewReader(test.payload), query, test.instance)
			if !errors.Is(err, ErrUnavailable) || len(got.Entities) != 0 {
				t.Fatalf("returned a partial or foreign snapshot: %v %v", len(got.Entities), err)
			}
		})
	}
}

type gatedWideViewport struct {
	Backend
	entered chan struct{}
}

func (fixture gatedWideViewport) WideViewport(ctx context.Context, _ Query) (Snapshot, error) {
	select {
	case fixture.entered <- struct{}{}:
	case <-ctx.Done():
		return Snapshot{}, ctx.Err()
	}
	<-ctx.Done()
	return Snapshot{}, ctx.Err()
}

func TestWideViewportAdmissionIsBoundedAndReleasesOnCancel(t *testing.T) {
	fixture := gatedWideViewport{entered: make(chan struct{}, 1)}
	server := httptest.NewServer(Handler(fixture))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	query := Query{World: "world", Space: "space", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}}, Limit: MaxWideViewport}
	first, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	done := make(chan error, 1)
	go func() {
		_, err := client.WideViewport(first, query)
		done <- err
	}()
	select {
	case <-fixture.entered:
	case <-ctx.Done():
		t.Fatal("first capture was not admitted")
	}
	if _, err := client.WideViewport(ctx, query); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("concurrent capture exceeded admission limit: %v", err)
	}
	cancelFirst()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel did not reach caller: %v", err)
	}
	next, cancelNext := context.WithCancel(ctx)
	defer cancelNext()
	for ctx.Err() == nil {
		retry := make(chan error, 1)
		go func() {
			_, err := client.WideViewport(next, query)
			retry <- err
		}()
		select {
		case <-fixture.entered:
			cancelNext()
			<-retry
			return
		case err := <-retry:
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("unexpected response during wide capture cleanup: %v", err)
			}
			time.Sleep(time.Millisecond)
		case <-ctx.Done():
		}
	}
	t.Fatal("wide capture slot did not return after cancellation")
}

func TestWideManifestSeparatesLogicalTicksAndWorkerPublication(t *testing.T) {
	query := Query{World: "world", Space: "space", Limit: 1}
	sequence, count := uint64(11), 1
	worker := Snapshot{WorldID: query.World, SpaceID: query.Space, InstanceID: "worker-a",
		TopologyVersion: 2, SampledAt: time.Now().UTC(), CountScope: "worker-projection",
		ProjectionSequence: &sequence, TotalEntities: &count}
	if !validViewportManifest(worker, query, 1) {
		t.Fatal("a confirmed Worker projection has a valid capture clock")
	}
	tick := foundation.TickID(42)
	worker.Tick = &tick
	if validViewportManifest(worker, query, 1) {
		t.Fatal("mixed logical time and Worker publication were accepted")
	}
	worker.Tick = nil
	sequence = 0
	if validViewportManifest(worker, query, 1) {
		t.Fatal("unpublished rows were accepted")
	}
	count = 0
	if !validViewportManifest(worker, query, 0) {
		t.Fatal("a live Worker with an empty projection could not return its topology")
	}
}
