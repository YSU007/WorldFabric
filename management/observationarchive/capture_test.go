package observationarchive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestCaptureObservationRecordsAnActualRuntimeChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 16, Y: 16}}
	kernel, err := world.New(world.Config{ID: "captured-world", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "only", Bounds: bounds, ChunkSize: 4, IndexSize: 2,
		TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("space")
	id, err := space.Spawn(ctx, entity.Spec{Kind: "recorded", Position: foundation.Vec2{X: 1, Y: 2}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.NewWithProfileVersion(kernel, "recorded-profile", "v1")
	if err != nil {
		t.Fatal(err)
	}
	management := v1.Handler(backend)
	var updated sync.Once
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		management.ServeHTTP(w, r)
		if r.URL.Path == v1.Prefix+"/snapshot" {
			updated.Do(func() {
				if err := space.Apply(ctx, entity.Command{Kind: entity.Move, Target: id, Vector: foundation.Vec2{X: 5, Y: 2}}); err != nil {
					t.Error(err)
				}
			})
		}
	}))
	defer service.Close()
	client, err := v1.NewClient(service.URL, service.Client())
	if err != nil {
		t.Fatal(err)
	}
	query := v1.Query{World: "captured-world", Space: "space", Bounds: bounds, Limit: 8}
	options := CaptureOptions{Frames: 2, Interval: 250 * time.Millisecond}
	wire, err := CaptureObservation(ctx, client, query, options)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := Inspect(bytes.NewReader(wire))
	if err != nil || summary.Snapshots != 1 || summary.Deltas != 1 || summary.ProfileVersion != "v1" || summary.Integrity != "verified" {
		t.Fatalf("invalid captured archive summary: %+v %v", summary, err)
	}
	var envelope observationEnvelope
	var archive observationArchive
	if json.Unmarshal(wire, &envelope) != nil || json.Unmarshal([]byte(envelope.Data), &archive) != nil {
		t.Fatal("capture did not produce the standard archive")
	}
	initial, delta := archive.Entries[0].Frame, archive.Entries[1].Frame
	if len(initial.Snapshot.Entities) != 1 || len(delta.Delta.Upsert) != 1 ||
		initial.Snapshot.Entities[0].ID != id || initial.Snapshot.Entities[0].Position.X != 1 ||
		delta.Delta.Upsert[0].ID != id || delta.Delta.Upsert[0].Position.X != 5 {
		t.Fatalf("archive does not reconstruct the actual Runtime transition: %+v %+v", initial, delta)
	}
	options.InstanceID = "replaced-instance"
	if _, err := CaptureObservation(ctx, client, query, options); !errors.Is(err, v1.ErrNotFound) {
		t.Fatalf("capture accepted the wrong instance: %v", err)
	}
	options.InstanceID = summary.InstanceID
	limited, stop := context.WithTimeout(ctx, 80*time.Millisecond)
	defer stop()
	if partial, err := CaptureObservation(limited, client, query, options); !errors.Is(err, context.DeadlineExceeded) || len(partial) != 0 {
		t.Fatalf("deadline extrapolated or exported a partial recording: %v", err)
	}
}
