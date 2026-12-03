package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func managementHTTP(backend v1.Backend) *http.Server {
	return &http.Server{
		Handler: localhttp.Guard(v1.Handler(backend)), ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 15 * time.Second,
		MaxHeaderBytes: 8 << 10,
	}
}

func openManagement(address string, backend v1.Backend) (func(context.Context) error, error) {
	listener, err := localhttp.Listen(address)
	if err != nil {
		return nil, err
	}
	server := managementHTTP(backend)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("management listener ready", "address", listener.Addr())
	return func(ctx context.Context) error {
		err := server.Shutdown(ctx)
		if err != nil {
			err = errors.Join(err, server.Close())
		}
		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
		return err
	}, nil
}

func serveManagedWorld(ctx context.Context, address string) error {
	kernel, space, err := exampleWorld(ctx)
	if err != nil {
		return err
	}
	backend, err := local.New(kernel, "kernel")
	if err != nil {
		return err
	}
	listener, err := localhttp.Listen(address)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := managementHTTP(backend)
	slog.Info("management listener ready", "address", listener.Addr())
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ticks := make(chan error, 1)
	requests := make(chan error, 1)
	go func() { ticks <- space.Run(runCtx, nil) }()
	go func() { requests <- server.Serve(listener) }()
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
