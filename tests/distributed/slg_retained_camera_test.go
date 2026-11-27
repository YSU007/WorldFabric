package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/meshreplica"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/profiles/slg"
	"distributed_world_engine/protocol/mesh"
)

func TestSLGCamerasRetainRemoteTrajectoryCandidates(t *testing.T) {
	c := startAuthorityCluster(t, func(config *mesh.Config) { config.SimulationMode = simulation.EventDriven })
	ops := authorityAddresses(t, 1)[0]
	c.westProcess.stop()
	c.westProcess = c.startWorkerAtStore("west-retained-camera", "west", c.store, "-ops-listen", ops)
	var regions, bitmaps atomic.Int32
	client := *c.client
	client.Transport = guardedInputTransport{RoundTripper: c.client.Transport, afterResponse: func(request *http.Request, response *http.Response) error {
		if request.URL.Path != mesh.ObservedCandidateQueryPath || response.StatusCode != http.StatusOK {
			return nil
		}
		body, err := request.GetBody()
		if err != nil {
			return err
		}
		defer body.Close()
		var sent mesh.ObservedCandidateQuery
		if err := json.NewDecoder(body).Decode(&sent); err != nil {
			return err
		}
		if sent.GlobalKind != slg.KindTroop || !mesh.Authorized(request, c.config.Secret) {
			return errors.New("retained camera lost the global route selector or trusted credential")
		}
		if sent.ChunkCoverage == nil {
			regions.Add(1)
		} else {
			bitmaps.Add(1)
		}
		return nil
	}}
	runtime, err := profilemesh.New(c.config, []string{c.west}, &client)
	if err != nil {
		t.Fatal(err)
	}
	conf := slg.DefaultConfig()
	conf.Bounds, conf.ChunkSize, conf.CameraChunkCoverage = c.config.Bounds, c.config.ChunkSize, true
	departure := time.Now().UTC().Add(time.Hour)
	now := departure
	conf.Now = func() time.Time { return now }
	game, err := slg.New(runtime, conf)
	if err != nil {
		t.Fatal(err)
	}
	const blue, red = "blue", "red"
	troop, err := game.AddTroop(c.ctx, blue, "crossing", foundation.Vec2{X: 12}, 20)
	if err != nil {
		t.Fatal(err)
	}
	// The half-way point is exactly representable for the zero-area camera.
	if err := game.March(c.ctx, blue, slg.MarchRequest{ID: "retain-crossing", Troop: troop, Speed: 2,
		Waypoints: []foundation.Vec2{{X: -20}}}); err != nil {
		t.Fatal(err)
	}
	resource, err := game.AddResource(c.ctx, "landmark", foundation.Vec2{X: -4}, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, store := failoverStore(t, c.config, []string{c.store})
	original := slgRecord(t, c.ctx, store, troop)
	if original.Authority.Node != "east" || original.State.Position.X != 12 {
		t.Fatalf("remote trajectory anchor is absent: %+v", original)
	}
	detailBounds := cameraDot(-4, 0)
	chunk := foundation.GridCoord{X: -1}
	requests := []slg.CameraRequest{
		{Actor: blue, Camera: slg.Camera{Bounds: detailBounds}},
		{Actor: red, Camera: slg.Camera{Bounds: detailBounds}},
		{Actor: blue, Camera: slg.Camera{Chunks: []foundation.GridCoord{chunk}, Zoom: 2}},
	}
	first := &profile.Observer{ID: strings.Repeat("a", 32)}
	second := &profile.Observer{ID: strings.Repeat("b", 32)}
	capture := func(observer *profile.Observer, batch []slg.CameraRequest) []slg.Scene {
		t.Helper()
		var seen []slg.Scene
		waitFor(t, c.ctx, "retained and full camera captures agree", func(ctx context.Context) error {
			observer.Serial++
			frame, err := game.CaptureCamerasObserved(ctx, observer, batch)
			if err != nil {
				return err
			}
			if observer.Route != c.west {
				return errors.New("capture did not retain the remote candidate set")
			}
			full, err := game.CameraSnapshot(ctx)
			if err != nil {
				return err
			}
			seen = make([]slg.Scene, len(batch))
			for i, request := range batch {
				got, err := frame.Scene(ctx, i)
				if err != nil {
					return err
				}
				want, err := full.Camera(ctx, request.Actor, request.Camera)
				if err != nil || !reflect.DeepEqual(got, want) {
					return fmt.Errorf("camera %d: retained=%+v full=%+v error=%v", i, got, want, err)
				}
				seen[i] = got
			}
			return nil
		})
		return seen
	}
	now = departure.Add(7 * time.Second)
	before := capture(first, requests)
	if len(before[0].Entities) != 1 || before[0].Entities[0].ID != resource {
		t.Fatalf("troop was visible before it entered the detail camera: %+v", before)
	}
	now = departure.Add(8 * time.Second)
	visible := capture(first, requests)
	if len(visible[0].Entities) != 2 || len(visible[1].Entities) != 1 || visible[1].Entities[0].ID != resource ||
		!reflect.DeepEqual(visible[2].Chunks, []slg.ChunkSummary{{Coord: chunk, Resources: 1, Troops: 1}}) {
		t.Fatalf("trajectory, fog or aggregate mismatch: %+v", visible)
	}
	for _, view := range visible[0].Entities {
		if view.ID == troop && (view.Position.X != -4 || view.Components[slg.RouteKey] != nil || view.Components[slg.OwnerKey] != nil) {
			t.Fatalf("interpolation or projected fields are wrong: %+v", view)
		}
	}
	if current := slgRecord(t, c.ctx, store, troop); current.Revision != original.Revision || current.Authority != original.Authority {
		t.Fatalf("camera changed the remote trajectory anchor: %+v", current)
	}
	_ = capture(second, requests)
	assertSLGRetainedRegions(t, c, ops, 1, 2)
	first.Serial++
	game.ReleaseCameraObservation(c.ctx, first)
	assertSLGRetainedRegions(t, c, ops, 1, 1)
	large := slices.Clone(requests)
	for i := range profile.MaxCandidateRegions + 1 {
		large = append(large, slg.CameraRequest{Actor: blue, Camera: slg.Camera{Bounds: cameraDot(float64(i)/16, -24)}})
	}
	if got := capture(second, large); !reflect.DeepEqual(got[:len(visible)], visible) || regions.Load() == 0 || bitmaps.Load() == 0 {
		t.Fatalf("bitmap capture changed equivalent visible scenes or was not used: regions=%d bitmaps=%d", regions.Load(), bitmaps.Load())
	}
	assertSLGRetainedRegions(t, c, ops, 1, 1)
	// The bitmap capture is now inactive. The live Worker must reclaim it
	// without another request from this observer.
	waitForTime(t, c.ctx, time.Now().Add(meshreplica.ObservationTTL))
	assertSLGRetainedRegions(t, c, ops, 0, 0)
	second.Serial++
	game.ReleaseCameraObservation(c.ctx, second)
	var status *mesh.HTTPError
	if err := mesh.Call(c.ctx, c.client, c.west, mesh.ObservedCandidateQueryPath, c.config.ClientToken,
		mesh.ObservedCandidateQuery{}, nil); !errors.As(err, &status) || status.Status != http.StatusUnauthorized {
		t.Fatalf("untrusted client accessed internal candidate projections: %v", err)
	}
	t.Logf("real Worker retained %d rectangle requests and %d bitmap requests; shared references 1/2 → 1/1 → 0/0",
		regions.Load(), bitmaps.Load())
}

func cameraDot(x, y float64) foundation.Bounds {
	point := foundation.Vec2{X: x, Y: y}
	return foundation.Bounds{Min: point, Max: point}
}

func assertSLGRetainedRegions(t *testing.T, c *authorityCluster, ops string, regions, refs int) {
	t.Helper()
	waitFor(t, c.ctx, "SLG retained region counts", func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ops+"/metrics", nil)
		if err != nil {
			return err
		}
		response, err := c.client.Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		if err != nil {
			return err
		}
		text := string(body)
		if response.StatusCode != http.StatusOK || !strings.Contains(text, fmt.Sprintf("\ndwe_world_retained_regions %d\n", regions)) ||
			!strings.Contains(text, fmt.Sprintf("\ndwe_world_retained_observer_refs %d\n", refs)) {
			return fmt.Errorf("expected %d retained regions and %d observer refs", regions, refs)
		}
		return nil
	})
}
