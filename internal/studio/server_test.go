package studio

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/studio/scenarios"
	v1 "distributed_world_engine/management/v1"
)

func connectStream(ctx context.Context, service *httptest.Server, caps v1.Capabilities, origin string) (*websocket.Conn, *http.Response, error) {
	values := url.Values{"world": {string(caps.WorldID)}, "space": {string(caps.Spaces[0].ID)},
		"instance": {caps.InstanceID}, "bounds": {"-64,-40,64,40"}}
	return websocket.Dial(ctx, "ws"+strings.TrimPrefix(service.URL, "http")+Prefix+"/stream?"+values.Encode(),
		&websocket.DialOptions{HTTPHeader: http.Header{"Origin": {origin}}})
}

func TestLiveManagementConnectionAndReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	game := scenarios.New(ctx)
	defer game.Stop()
	initial, err := game.Load(ctx, "mmo-seamless")
	if err != nil {
		t.Fatal(err)
	}
	_, backend := game.Active()
	engine := httptest.NewServer(localhttp.Guard(v1.Handler(backend)))
	defer engine.Close()
	upstream, err := v1.NewClient(engine.URL, engine.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := upstream.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(New(ctx, upstream, nil, 100*time.Millisecond).Handler(http.NotFoundHandler()))
	defer service.Close()
	ws, _, err := connectStream(ctx, service, caps, service.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	var frame v1.Frame
	if err := wsjson.Read(ctx, ws, &frame); err != nil || frame.Type != "snapshot" || frame.Snapshot == nil {
		t.Fatalf("initial frame %+v %v", frame, err)
	}
	streamID := frame.StreamID
	actor, err := upstream.Entity(ctx, caps.WorldID, caps.Spaces[0].ID, initial.Actor)
	if err != nil || actor.SpatialCell != "west" || actor.AuthorityCell != "west" {
		t.Fatalf("initial entity %+v %v", actor, err)
	}
	result, err := game.Command(ctx, scenarios.Command{
		InstanceID: initial.InstanceID, ID: "cross", Action: "move", Vector: foundation.Vec2{X: 12},
	})
	if err != nil || !result.Accepted {
		t.Fatalf("movement request %+v %v", result, err)
	}
	previous := frame.Sequence
	for {
		frame = v1.Frame{}
		if err := wsjson.Read(ctx, ws, &frame); err != nil || frame.Type != "delta" || frame.Delta == nil ||
			frame.Sequence != previous+1 || frame.Base != previous {
			t.Fatalf("delta frame %+v %v", frame, err)
		}
		previous = frame.Sequence
		found := false
		for _, event := range frame.Delta.Events {
			if event.Type == "observed.authority.changed" && event.EntityID == initial.Actor {
				if event.WorldID != caps.WorldID || event.CellID != "east" || event.Epoch <= actor.Epoch {
					t.Fatalf("authority event %+v", event)
				}
				found = true
			}
		}
		if found {
			break
		}
	}
	if err := ws.Close(websocket.StatusNormalClosure, "reconnect"); err != nil {
		t.Fatal(err)
	}
	reconnect, _, err := connectStream(ctx, service, caps, service.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer reconnect.CloseNow()
	frame = v1.Frame{}
	if err := wsjson.Read(ctx, reconnect, &frame); err != nil || frame.StreamID == streamID || frame.Sequence != 1 || frame.Snapshot == nil {
		t.Fatalf("resync %+v %v", frame, err)
	}
	for _, e := range frame.Snapshot.Entities {
		if e.ID == initial.Actor && e.SpatialCell == "east" && e.AuthorityCell == "east" && e.Epoch > actor.Epoch {
			return
		}
	}
	t.Fatal("reconnected snapshot lost the observed authority")
}

func TestStreamAdmissionAndMutationAuthorization(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	game := scenarios.New(ctx)
	defer game.Stop()
	if _, err := game.Load(ctx, "mmo-seamless"); err != nil {
		t.Fatal(err)
	}
	_, backend := game.Active()
	caps, err := backend.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(New(ctx, nil, game, time.Second).Handler(http.NotFoundHandler()))
	defer service.Close()
	_, denied, err := connectStream(ctx, service, caps, "https://invalid.example")
	if err == nil || denied == nil || denied.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin websocket admitted: %v %v", denied, err)
	}
	connections := make([]*websocket.Conn, 0, 8)
	for range 8 {
		ws, _, err := connectStream(ctx, service, caps, service.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer ws.CloseNow()
		connections = append(connections, ws)
	}
	_, busy, err := connectStream(ctx, service, caps, service.URL)
	if err == nil || busy == nil || busy.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("excess observer admitted: %v %v", busy, err)
	}
	if err := connections[0].Close(websocket.StatusNormalClosure, "release"); err != nil {
		t.Fatal(err)
	}
	for {
		ws, _, err := connectStream(ctx, service, caps, service.URL)
		if err == nil {
			defer ws.CloseNow()
			break
		}
		if ctx.Err() != nil {
			t.Fatal("observer slot not released")
		}
		time.Sleep(10 * time.Millisecond)
	}

	body, _ := json.Marshal(map[string]string{"id": "slg-march"})
	for _, origin := range []string{"", "https://invalid.example"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, service.URL+Prefix+"/scenario", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := service.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("mutation origin %q admitted with status %d", origin, resp.StatusCode)
		}
	}
}

func TestSlowConsumerWriteStopsAtDeadline(t *testing.T) {
	// Use the same WebSocket write timeout against an upgraded connection that
	// never drains application frames. The producer must release its handler.
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	blocked := make(chan error, 1)
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err == nil {
			defer conn.CloseNow()
			writeCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			payload := bytes.Repeat([]byte{'x'}, 512<<10)
			for err == nil {
				err = conn.Write(writeCtx, websocket.MessageBinary, payload)
			}
		}
		blocked <- err
	}))
	defer service.Close()
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(service.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	select {
	case err := <-blocked:
		if err == nil {
			t.Fatal("slow consumer unexpectedly succeeded")
		}
	case <-ctx.Done():
		t.Fatal("slow consumer blocked producer past its deadline")
	}
}
