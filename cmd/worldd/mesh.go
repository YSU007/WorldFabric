package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/meshnode"
	"distributed_world_engine/internal/ops"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/protocol/mesh"
)

func run(args []string) error {
	flags := flag.NewFlagSet("worldd", flag.ContinueOnError)
	configPath := flags.String("mesh", "", "enable mesh using this configuration file")
	nodeID := flags.String("node", "", "assigned mesh node ID")
	listen := flags.String("listen", "127.0.0.1:8080", "mesh listen address")
	advertise := flags.String("advertise", "", "mesh URL reachable by peers")
	storeURL := flags.String("store", "", "comma-separated etcd HTTP gateway URLs for durable authority")
	directory := flags.String("directory", "http://127.0.0.1:8040", "directory URL")
	var tickPhase *time.Duration
	flags.Func("tick-phase-offset", "UTC epoch-relative Tick offset for a durable Worker with one cadence", func(value string) error {
		offset, err := time.ParseDuration(value)
		if err != nil {
			return err
		}
		if offset < 0 {
			return errors.New("Tick phase offset must be nonnegative")
		}
		tickPhase = &offset
		return nil
	})
	var diagnostics ops.Config
	diagnostics.Bind(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional argument")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if *configPath == "" {
		if tickPhase != nil {
			return errors.New("tick-phase-offset requires mesh mode")
		}
		return demo(ctx, os.Stdout)
	}

	config, err := mesh.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	if *storeURL != "" {
		config.StoreEndpoints = strings.Split(*storeURL, ",")
	}
	if tickPhase != nil && (*tickPhase >= config.TickInterval || len(config.StoreEndpoints) == 0 || config.HybridEventInterval != 0) {
		return errors.New("tick-phase-offset requires durable authority, one Tick cadence, and an offset shorter than tick_interval")
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	endpoint := *advertise
	if endpoint == "" {
		endpoint = "http://" + listener.Addr().String()
	}
	capture, err := telemetry.New("worldd", diagnostics.TraceEndpoint)
	if err != nil {
		return err
	}
	defer ops.CloseOnExit(capture.Close)
	node, err := meshnode.New(ctx, config, foundation.NodeID(*nodeID), endpoint, *directory, capture.Client(mesh.NewHTTPClient()))
	if err != nil {
		return err
	}
	processOps, err := ops.Open(diagnostics, capture.Metrics, node.WriteMetrics)
	if err != nil {
		ops.CloseOnExit(node.Close)
		return err
	}
	defer ops.CloseOnExit(processOps.Close)
	handler := capture.WrapTrusted(node.Handler(), func(r *http.Request) bool {
		return mesh.Authorized(r, config.Secret) || mesh.Authorized(r, config.ClientToken) || mesh.Authorized(r, config.AdminToken)
	})
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 8 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	ticks := make(chan error, 1)
	requests := make(chan error, 1)
	tickCtx, stopTicks := context.WithCancel(ctx)
	defer stopTicks()
	go func() {
		ctx := capture.WithWorkerTracing(tickCtx)
		if tickPhase != nil {
			ticks <- node.RunAtTickPhase(ctx, *tickPhase)
			return
		}
		ticks <- node.Run(ctx)
	}()
	go func() { requests <- server.Serve(listener) }()
	slog.Info("mesh worker ready", "node", *nodeID, "address", listener.Addr().String())
	var terminal error
	ticksStopped := false
	select {
	case <-ctx.Done():
	case terminal = <-ticks:
		ticksStopped = true
		if errors.Is(terminal, context.Canceled) {
			terminal = nil
		}
	case terminal = <-requests:
		if errors.Is(terminal, http.ErrServerClosed) {
			terminal = nil
		}
	}
	stopTicks()
	shutdown, finish := context.WithTimeout(context.Background(), 5*time.Second)
	defer finish()
	if err := server.Shutdown(shutdown); err != nil {
		terminal = errors.Join(terminal, err, server.Close())
	}
	if !ticksStopped {
		select {
		case err := <-ticks:
			if !errors.Is(err, context.Canceled) {
				terminal = errors.Join(terminal, err)
			}
		case <-shutdown.Done():
			terminal = errors.Join(terminal, shutdown.Err())
		}
	}
	if err := node.Close(shutdown); err != nil {
		slog.Warn("failed to unregister worker", "node", *nodeID, "error", err)
	}
	return terminal
}
