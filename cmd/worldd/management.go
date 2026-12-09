package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/transporttls"
	"distributed_world_engine/management/local"
)

func serveManagedWorld(ctx context.Context, address string, worldID foundation.WorldID, settings managementhttp.Settings, captureEvents, largeMap bool, mapSize int, tileTiming bool) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var observerLimit uint16
	if settings.AllowDebugObservers {
		observerLimit = 8
	}
	kernel, space, err := exampleWorld(runCtx, worldID, captureEvents, largeMap, mapSize, observerLimit, tileTiming)
	if err != nil {
		return err
	}
	var backend *local.Backend
	if settings.AllowDebugObservers {
		backend, err = local.NewWithDebugObserverControl(runCtx, kernel, local.ProfileOptions{Name: "kernel"})
	} else {
		backend, err = local.New(kernel, "kernel")
	}
	if err != nil {
		return err
	}
	server, listener, err := settings.Prepare(address, backend)
	if err != nil {
		return err
	}
	defer listener.Close()
	slog.Info("management listener ready", "address", listener.Addr())
	ticks := make(chan error, 1)
	requests := make(chan error, 1)
	go func() { ticks <- space.Run(runCtx, nil) }()
	go func() { requests <- transporttls.Serve(server, listener) }()
	select {
	case <-ctx.Done():
	case err = <-ticks:
		ticks = nil
	case err = <-requests:
		requests = nil
	}
	cancel()
	shutdown, finish := context.WithTimeout(context.Background(), 3*time.Second)
	defer finish()
	if shutdownErr := server.Shutdown(shutdown); shutdownErr != nil {
		err = errors.Join(err, shutdownErr, server.Close())
	}
	if ticks != nil {
		if tickErr := <-ticks; !errors.Is(tickErr, context.Canceled) {
			err = errors.Join(err, tickErr)
		}
	}
	if requests != nil {
		if serveErr := <-requests; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
	}
	return err
}
