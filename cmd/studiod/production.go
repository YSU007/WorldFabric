package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"time"

	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/transporttls"
)

func serveProduction(ctx context.Context, address, assets, configPath string, interval time.Duration) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return errors.New("invalid Production Studio listen address")
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return errors.New("Production Studio requires a literal listen IP")
	}
	config, err := studio.LoadProduction(configPath)
	if err != nil {
		return err
	}
	production, err := studio.NewProduction(ctx, config, interval)
	if err != nil {
		return err
	}
	defer production.Close()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	listener = managementhttp.LimitConnections(listener, 64)
	defer listener.Close()

	server := &http.Server{
		Handler: production.Handler(http.FileServerFS(os.DirFS(assets))), TLSConfig: production.TLSConfig,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 8 * time.Second,
		IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8 << 10, BaseContext: func(net.Listener) context.Context { return ctx },
	}
	done := make(chan error, 1)
	go func() { done <- transporttls.Serve(server, listener) }()
	slog.Info("Production Studio listening", "address", listener.Addr())
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, finish := context.WithTimeout(context.Background(), 3*time.Second)
		defer finish()
		err := server.Shutdown(shutdown)
		if err != nil {
			err = errors.Join(err, server.Close())
		}
		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
		return err
	}
}
