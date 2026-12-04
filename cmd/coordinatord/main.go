// Command coordinatord runs the in-memory mesh membership and authority directory.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/internal/ops"
	"distributed_world_engine/internal/telemetry"
	coordinatormanagement "distributed_world_engine/management/coordinator"
	"distributed_world_engine/protocol/mesh"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("coordinator stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("coordinatord", flag.ContinueOnError)
	configPath := flags.String("config", "", "mesh configuration JSON file")
	idFile := flags.String("id-file", "", "durable entity ID high-water mark (default: <config>.entity-sequence)")
	listen := flags.String("listen", "127.0.0.1:8040", "directory HTTP listen address")
	managementListen := flags.String("management-listen", "", "serve Coordinator diagnostics on a Management address (loopback by default)")
	var managementSettings managementhttp.Settings
	managementSettings.Bind(flags)
	managementID := flags.String("management-id", "coordinator", "stable Coordinator diagnostics source ID")
	managementTraces := flags.Bool("management-traces", false, "retain bounded local traces for the Management API")
	var diagnostics ops.Config
	diagnostics.Bind(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}

	if err := managementSettings.ValidateListener(*managementListen); err != nil {
		return err
	}
	if *configPath == "" || flags.NArg() != 0 {
		return errors.New("usage: coordinatord -config path [-listen address] [-id-file path]")
	}
	if *managementTraces && *managementListen == "" {
		return errors.New("-management-traces requires -management-listen")
	}
	config, err := mesh.LoadConfig(*configPath)
	if err != nil {
		return fmt.Errorf("load mesh config: %w", err)
	}
	if *idFile == "" {
		*idFile = *configPath + ".entity-sequence"
	}
	directory, err := meshdir.NewWithIDFile(config.Assignments, config.Secret, *idFile)
	if err != nil {
		return err
	}
	defer directory.Close()
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()
	capture, err := telemetry.New("coordinatord", diagnostics.TraceEndpoint)
	if err != nil {
		return err
	}
	defer ops.CloseOnExit(capture.Close)
	if *managementListen != "" || diagnostics.Address != "" {
		listener = capture.MonitorServiceListener(listener)
	}
	if *managementTraces {
		capture.EnableManagementTraces()
	}
	if *managementListen != "" {
		backend, err := coordinatormanagement.New(directory, config, foundation.NodeID(*managementID), capture)
		if err != nil {
			return err
		}
		shutdown, err := managementSettings.Open(*managementListen, backend)
		if err != nil {
			return err
		}
		defer ops.CloseOnExit(shutdown)
	}
	processOps, err := ops.Open(diagnostics, capture.Metrics, nil)
	if err != nil {
		return err
	}
	defer ops.CloseOnExit(processOps.Close)
	handler := capture.WrapTrusted(directory, func(r *http.Request) bool { return mesh.Authorized(r, config.Secret) })
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	slog.Info("coordinator listening", "address", listener.Addr())
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err = <-done:
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(err, server.Close())
		}
		err = <-done
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
