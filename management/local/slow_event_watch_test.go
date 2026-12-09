package local_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

type managementWriteTimeout struct {
	elapsed time.Duration
	ticks   uint64
}

// The unbuffered pipe supplies deterministic backpressure to the real HTTP
// handler. No writes or deadlines are replaced.
type singleManagementConnection struct {
	net.Conn
	accepted bool
	done     chan struct{}
	once     sync.Once
}

func (l *singleManagementConnection) Accept() (net.Conn, error) {
	if l.accepted {
		<-l.done
		return nil, net.ErrClosed
	}
	l.accepted = true
	return l.Conn, nil
}

func (l *singleManagementConnection) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *singleManagementConnection) Addr() net.Addr { return l.Conn.LocalAddr() }

type constrainedManagementConn struct {
	net.Conn
	ticks    *atomic.Uint64
	deadline chan managementWriteTimeout
}

func (c constrainedManagementConn) Write(p []byte) (int, error) {
	start, before := time.Now(), c.ticks.Load()
	n, err := c.Conn.Write(p)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		result := managementWriteTimeout{elapsed: time.Since(start), ticks: c.ticks.Load() - before}
		select {
		case c.deadline <- result:
		default:
		}
	}
	return n, err
}

func TestStalledManagementEventTransportDoesNotPauseLiveSimulation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	const (
		worldID = "slow-subscriber"
		spaceID = "overworld"
	)
	kernel, err := world.New(world.Config{ID: worldID, CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: spaceID, Cell: "origin", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 2, IndexSize: 1, EventLimit: 8, TickInterval: 20 * time.Millisecond,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space(spaceID)
	runtime, err := profile.NewLocal(space, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	id, err := runtime.Spawn(ctx, entity.Spec{Kind: "actor"})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "bounded-event-test")
	if err != nil {
		t.Fatal(err)
	}
	var ticks atomic.Uint64
	runtimeDone := make(chan error, 1)
	go func() {
		runtimeDone <- space.Run(ctx, func(result world.TickResult) error {
			ticks.Store(uint64(result.Tick))
			return nil
		})
	}()
	defer func() {
		cancel()
		if err := <-runtimeDone; !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("live Space stopped unexpectedly: %v", err)
		}
	}()

	connection, deadline := openConstrainedManagement(t, v1.Handler(backend), &ticks)
	path := "/management/v1/events/watch?world=" + worldID + "&space=" + spaceID
	if _, err := fmt.Fprintf(connection, "GET %s HTTP/1.1\r\nHost: studio.local\r\nConnection: close\r\n\r\n", path); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("unexpected event watch handshake: %d %s", response.StatusCode, response.Header.Get("Content-Type"))
	}
	var consumed v1.EventPage
	if err := json.NewDecoder(response.Body).Decode(&consumed); err != nil {
		t.Fatal(err)
	}
	// The raw client now stops reading. The process continues to apply real
	// authoritative changes and the transport timeout releases its watch.
	const changes = 1024
	for i := range changes {
		command := entity.Command{Target: id, Kind: entity.SetComponent, Key: "counter",
			Component: entity.Component{Public: true, Data: []byte(fmt.Sprint(i))}}
		if err := runtime.Apply(ctx, fmt.Sprintf("update-%d", i), command); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case result := <-deadline:
		if result.elapsed < time.Second || result.ticks < 10 {
			t.Fatalf("connection did not remain backpressured while the Runtime advanced: %+v", result)
		}
		t.Logf("event write timed out after %s while the live simulation advanced %d ticks", result.elapsed, result.ticks)
	case <-ctx.Done():
		t.Fatal("the stalled connection never exercised the real write deadline")
	}
	// Drain only after the real deadline. The current transport must have
	// finite output and the next transport resumes with explicit loss evidence.
	if _, err := io.Copy(io.Discard, response.Body); err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	resumed, err := backend.Events(ctx, v1.EventQuery{World: worldID, Space: spaceID, After: consumed.Next, Limit: 2})
	if err != nil || resumed.Next.Generation != consumed.Next.Generation || !slices.Contains(resumed.Gap, "overwritten") ||
		resumed.Overwritten <= consumed.Next.Sequence || len(resumed.Events) != 2 ||
		resumed.Events[0].Sequence <= consumed.Next.Sequence || resumed.Events[1].Sequence <= resumed.Events[0].Sequence {
		t.Fatalf("resume did not report dropped history and retain source continuity: %+v %v", resumed, err)
	}
	current, err := backend.Entity(ctx, worldID, spaceID, id)
	if err != nil || string(current.Components["counter"]) != "1023" {
		t.Fatalf("stalled telemetry changed authoritative state: %+v %v", current, err)
	}
}

func openConstrainedManagement(t *testing.T, handler http.Handler, ticks *atomic.Uint64) (net.Conn, <-chan managementWriteTimeout) {
	t.Helper()
	serverSide, connection := net.Pipe()
	t.Cleanup(func() { connection.Close() })
	deadline := make(chan managementWriteTimeout, 1)
	listener := &singleManagementConnection{
		Conn: constrainedManagementConn{serverSide, ticks, deadline}, done: make(chan struct{}),
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Close()
		if err := <-serverDone; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("management listener stopped unexpectedly: %v", err)
		}
	})
	if err := connection.SetDeadline(time.Now().Add(9 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return connection, deadline
}

func TestStalledManagementTileTransportKeepsRuntimeLive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	const worldID, spaceID = "slow-tiles", "overworld"
	kernel, err := world.New(world.Config{ID: worldID, Spaces: []world.SpaceConfig{{
		ID: spaceID, Cell: "origin", Bounds: foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}},
		ChunkSize: 2, IndexSize: 1, SpatialTileDepth: 2, EventLimit: 8, TickInterval: 20 * time.Millisecond,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space(spaceID)
	actor, err := space.Spawn(ctx, entity.Spec{Kind: "actor", Position: foundation.Vec2{X: 1, Y: 1}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "bounded-tiles-test")
	if err != nil {
		t.Fatal(err)
	}
	var ticks atomic.Uint64
	runtimeDone := make(chan error, 1)
	go func() {
		runtimeDone <- space.Run(ctx, func(result world.TickResult) error {
			ticks.Store(uint64(result.Tick))
			return nil
		})
	}()
	defer func() {
		cancel()
		if err := <-runtimeDone; !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("live Space stopped unexpectedly: %v", err)
		}
	}()

	handler := v1.Handler(backend)
	connection, deadline := openConstrainedManagement(t, handler, &ticks)
	path := v1.SpatialTileStreamPath + "?world=" + worldID + "&space=" + spaceID + "&level=2&width=4&height=4"
	if _, err := fmt.Fprintf(connection, "GET %s HTTP/1.1\r\nHost: studio.local\r\nConnection: close\r\n\r\n", path); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("unexpected tile watch handshake: %d %s", response.StatusCode, response.Header.Get("Content-Type"))
	}
	var first v1.SpatialTileFrame
	if err := json.NewDecoder(response.Body).Decode(&first); err != nil {
		t.Fatal(err)
	}
	if first.Type != "snapshot" || first.Sequence != 1 || len(first.Page.Tiles) != 16 || first.Page.Tiles[0].LogicalCount != 1 {
		t.Fatalf("unexpected original tile baseline: %+v", first)
	}

	if err := space.Apply(ctx, entity.Command{Target: actor, Kind: entity.Move, Vector: foundation.Vec2{X: 6, Y: 5}}); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-deadline:
		if result.elapsed < time.Second || result.ticks < 10 {
			t.Fatalf("stalled tile client paused the Runtime or skipped its deadline: %+v", result)
		}
		t.Logf("tile write timed out after %s while the live simulation advanced %d ticks", result.elapsed, result.ticks)
	case <-ctx.Done():
		t.Fatal("the stalled client did not reach the tile transport deadline")
	}

	server := httptest.NewServer(handler)
	defer server.Close()
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	received := errors.New("fresh tile baseline received")
	query := v1.TileQuery{World: worldID, Space: spaceID, Level: 2, Width: 4, Height: 4}
	err = client.WithInstance(first.Page.InstanceID).WatchSpatialTiles(ctx, query, func(frame v1.SpatialTileFrame, page v1.SpatialTilePage) error {
		if frame.Type != "snapshot" || frame.Sequence != 1 || frame.StreamID == first.StreamID || len(page.Tiles) != 16 ||
			page.LogicalCount != 1 || page.Tiles[0].LogicalCount != 0 || page.Tiles[2*4+3].LogicalCount != 1 {
			t.Fatalf("reconnected client did not receive the actual movement in its fresh baseline: %+v", frame)
		}
		return received
	})
	if !errors.Is(err, received) {
		t.Fatalf("resynchronize after write deadline: %v", err)
	}
}
