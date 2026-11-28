// Package ops serves optional process diagnostics on a separate listener.
package ops

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"time"

	"distributed_world_engine/internal/transporttls"
)

type Config struct {
	Address       string
	TraceEndpoint string
	Profiling     bool
	TLS           *tls.Config
}

func (c *Config) Bind(flags *flag.FlagSet) {
	flags.StringVar(&c.Address, "ops-listen", os.Getenv("DWE_OPS_LISTEN"), "optional process metrics listen address")
	flags.StringVar(&c.TraceEndpoint, "otlp-traces", os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"), "optional OTLP/HTTP traces URL")
	flags.BoolVar(&c.Profiling, "pprof", false, "serve pprof on the process metrics listener")
}

type Server struct {
	http *http.Server
	addr net.Addr
	done chan error
}

func Open(c Config, metrics http.HandlerFunc, extras func(io.Writer)) (*Server, error) {
	if c.Address == "" {
		if c.Profiling {
			return nil, errors.New("-pprof requires -ops-listen")
		}
		return &Server{}, nil
	}
	listener, err := net.Listen("tcp", c.Address)
	if err != nil {
		return nil, fmt.Errorf("operations listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		metrics(w, r)
		if extras != nil {
			extras(w)
		}
	})
	if c.Profiling {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	server := &Server{http: &http.Server{
		Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8 << 10,
	}, addr: listener.Addr(), done: make(chan error, 1)}
	if c.TLS != nil {
		server.http.TLSConfig = c.TLS.Clone()
	}
	slog.Info("operations listener ready", "address", listener.Addr().String())
	go func() { server.done <- transporttls.Serve(server.http, listener) }()
	return server, nil
}

func (s *Server) Close(ctx context.Context) error {
	if s.http == nil {
		return nil
	}
	err := s.http.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, s.http.Close())
	}
	if serveErr := <-s.done; !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(err, serveErr)
	}
	return err
}

func CloseOnExit(close func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := close(ctx); err != nil {
		slog.Warn("diagnostics shutdown incomplete", "error", err)
	}
}
