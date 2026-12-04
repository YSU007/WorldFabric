// Package managementhttp serves the read-oriented Management API.
package managementhttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/transporttls"
	v1 "distributed_world_engine/management/v1"
)

func Server(backend v1.Backend) *http.Server {
	return &http.Server{
		Handler: localhttp.Guard(v1.Handler(backend)), ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 15 * time.Second,
		MaxHeaderBytes: 8 << 10,
	}
}

func Open(address string, backend v1.Backend) (func(context.Context) error, error) {
	return (Settings{}).Open(address, backend)
}

func (s Settings) Open(address string, backend v1.Backend) (func(context.Context) error, error) {
	server, listener, err := s.Prepare(address, backend)
	if err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- transporttls.Serve(server, listener) }()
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
