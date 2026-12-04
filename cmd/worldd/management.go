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

func serveManagedWorld(ctx context.Context, address string, worldID foundation.WorldID, settings managementhttp.Settings, captureEvents bool) error {
	kernel, space, err := exampleWorld(ctx, worldID, captureEvents)
	if err != nil {
		return err
	}
	backend, err := local.New(kernel, "kernel")
	if err != nil {
		return err
	}
	server, listener, err := settings.Prepare(address, backend)
	if err != nil {
		return err
	}
	defer listener.Close()
	slog.Info("management listener ready", "address", listener.Addr())
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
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
