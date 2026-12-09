package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"time"

	"distributed_world_engine/internal/managementhttp"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/load"
)

func serveBenchmark(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	config := load.DefaultConfig()
	flags := flag.NewFlagSet("wfctl benchmark serve", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.IntVar(&config.Entities, "entities", config.Entities, "total generated entities")
	flags.IntVar(&config.Movers, "movers", config.Movers, "number of active movers")
	flags.Int64Var(&config.Seed, "seed", config.Seed, "deterministic 32-bit entity layout seed")
	flags.StringVar(&config.Layout, "layout", "", "entity layout (default striped, or clustered for 100000 entities)")
	spatialTiles := flags.Bool("spatial-tiles", false, "enable hierarchical spatial observation")
	allowMillion := flags.Bool("allow-million-entities", false, "opt into a local fixture with exactly 1000000 entities")
	allowTenMillion := flags.Bool("allow-ten-million-entities", false,
		"opt into 10000000 stationary entities in the local hierarchy fixture; requires -spatial-tiles and -movers 0")
	address := flags.String("listen", "127.0.0.1:8110", "loopback Management listen address")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *allowMillion && *allowTenMillion {
		fmt.Fprintln(stderr, "unexpected benchmark fixture arguments")
		return 2
	}
	settings := managementhttp.Settings{}
	if err := settings.ValidateListener(*address); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if config.Layout == load.ClusteredLayout {
		config.Visible = v1.MaxWideViewport
	}
	if *spatialTiles {
		config = config.WithSpatialObservation()
	}
	var validationErr error
	switch {
	case *allowTenMillion:
		config, validationErr = config.ForTenMillionGlobalFixture()
	case *allowMillion:
		config, validationErr = config.ForMillionEntityRun()
	default:
		validationErr = config.Validate()
	}
	if validationErr != nil {
		fmt.Fprintln(stderr, validationErr)
		return 2
	}
	fixture, err := load.NewFixture(ctx, config)
	if err != nil {
		return failResult(stderr, err)
	}
	backend, err := fixture.Backend()
	if err != nil {
		return failResult(stderr, err)
	}
	server, listener, err := settings.Prepare(*address, backend)
	if err != nil {
		return failResult(stderr, err)
	}
	defer listener.Close()
	status := printJSON(stdout, stderr, struct {
		Origin   string `json:"origin"`
		Entities int    `json:"entities"`
	}{Origin: "http://" + listener.Addr().String(), Entities: config.Entities})
	if status != 0 {
		return status
	}

	run, cancel := context.WithCancel(ctx)
	defer cancel()
	ticks, requests := make(chan error, 1), make(chan error, 1)
	go func() { ticks <- fixture.Run(run) }()
	go func() { requests <- server.Serve(listener) }()
	select {
	case <-ctx.Done():
	case err = <-ticks:
		ticks = nil
	case err = <-requests:
		requests = nil
	}
	cancel()
	shutdown, finish := context.WithTimeout(context.Background(), 2*time.Second)
	defer finish()
	if stopErr := server.Shutdown(shutdown); stopErr != nil {
		err = errors.Join(err, stopErr, server.Close())
	}
	if ticks != nil {
		if tickErr := <-ticks; tickErr != nil && !errors.Is(tickErr, context.Canceled) {
			err = errors.Join(err, tickErr)
		}
	}
	if requests != nil {
		if serveErr := <-requests; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
	}
	if err != nil {
		return failResult(stderr, err)
	}
	return 0
}
