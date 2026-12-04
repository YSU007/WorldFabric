// Command beacon_profile serves a custom in-process profile over Management v1.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"syscall"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8123", "literal loopback Management address")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, *listen); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() || ip.Zone() != "" {
		return errors.New("the example requires a literal loopback address")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	kernel, space, beacon, err := newBeaconWorld(ctx)
	if err != nil {
		return err
	}
	management, err := local.NewWithProfile(kernel, local.ProfileOptions{
		Name: "beacon", Version: "v1", Metrics: []local.ProfileMetric{{
			Name: "transmitting", Unit: "beacon", Type: "gauge",
			Read: func(ctx context.Context, id foundation.SpaceID) (local.MetricSample, error) {
				return transmission(ctx, kernel, id, beacon)
			},
		}},
	})
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: v1.Handler(management), ReadHeaderTimeout: time.Second,
		WriteTimeout: 3 * time.Second, MaxHeaderBytes: 8 << 10}
	runtimeDone := make(chan error, 1)
	serverDone := make(chan error, 1)
	go func() { runtimeDone <- space.Run(ctx, nil) }()
	go func() { serverDone <- server.Serve(listener) }()
	log.Printf("beacon Management listening at %s", listener.Addr())
	select {
	case <-ctx.Done():
	case err = <-runtimeDone:
		runtimeDone = nil
	case err = <-serverDone:
		serverDone = nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	cancel()
	closeErr := server.Close()
	if runtimeDone != nil {
		if runErr := <-runtimeDone; runErr != nil && !errors.Is(runErr, context.Canceled) {
			err = errors.Join(err, runErr)
		}
	}
	if serverDone != nil {
		if serveErr := <-serverDone; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
	}
	return errors.Join(err, closeErr)
}

func transmission(ctx context.Context, kernel *world.World, spaceID foundation.SpaceID, beacon foundation.EntityID) (local.MetricSample, error) {
	space, ok := kernel.Space(spaceID)
	if !ok {
		return local.MetricSample{}, v1.ErrNotFound
	}
	sample, err := space.InspectEntity(ctx, beacon)
	if err != nil {
		return local.MetricSample{}, err
	}
	var value string
	switch string(sample.Components["signal"]) {
	case "standby":
		value = "0"
	case "transmitting":
		value = "1"
	default:
		return local.MetricSample{}, v1.ErrUnavailable
	}
	return local.MetricSample{Value: value, SampledAt: time.Now().UTC()}, nil
}

func newBeaconWorld(ctx context.Context) (*world.World, *world.Space, foundation.EntityID, error) {
	kernel, err := world.New(world.Config{ID: "beacon-world", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
		ID: "observation-field", Cell: "beacon-cell",
		Bounds:    foundation.Bounds{Min: foundation.Vec2{X: -32, Y: -32}, Max: foundation.Vec2{X: 32, Y: 32}},
		ChunkSize: 8, IndexSize: 4, TickInterval: 50 * time.Millisecond, EventLimit: 16,
	}}})
	if err != nil {
		return nil, nil, 0, err
	}
	start := time.Now().UTC()
	space, _ := kernel.Space("observation-field")
	runtime, err := profile.NewLocal(space, start)
	if err != nil {
		return nil, nil, 0, err
	}
	id, err := runtime.Spawn(ctx, entity.Spec{Kind: "survey-beacon", Components: map[string]entity.Component{
		"signal": {Public: true, Data: []byte("standby")},
	}})
	if err != nil {
		return nil, nil, 0, err
	}
	err = runtime.Schedule(ctx, "beacon-start-transmission", start.Add(time.Second),
		entity.Command{Kind: entity.SetComponent, Target: id, Key: "signal", Component: entity.Component{
			Public: true, Data: []byte("transmitting"),
		}})
	if err != nil {
		return nil, nil, 0, err
	}
	return kernel, space, id, nil
}
