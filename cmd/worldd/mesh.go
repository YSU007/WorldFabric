package main

import (
	"context"
	"crypto/tls"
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
	"distributed_world_engine/internal/transporttls"
	"distributed_world_engine/management/worker"
	"distributed_world_engine/protocol/mesh"
)

func run(args []string) error {
	flags := flag.NewFlagSet("worldd", flag.ContinueOnError)
	configPath := flags.String("mesh", "", "enable mesh using this configuration file")
	nodeID := flags.String("node", "", "assigned mesh node ID")
	listen := flags.String("listen", "127.0.0.1:8080", "mesh listen address")
	advertise := flags.String("advertise", "", "mesh URL reachable by peers")
	storeURL := flags.String("store", "", "comma-separated etcd HTTP gateway URLs for durable authority")
	leaderReads := flags.Bool("etcd-leader-read-preference", false, "prefer the observed etcd leader for linearizable reads with three voters")
	nativeKV := flags.Bool("etcd-native-kv", false, "use native protobuf for etcd exact reads and write transactions (etcdgrpc build)")
	leaderWrites := flags.Bool("etcd-leader-write-preference", false, "prefer the observed etcd leader for write transactions (requires leader read preference)")
	directory := flags.String("directory", "http://127.0.0.1:8040", "directory URL")
	var inbound transporttls.Server
	inbound.Bind(flags)
	var storeTLS transporttls.Client
	storeTLS.BindStore(flags)
	peerCA := flags.String("peer-ca-file", "", "PEM trust roots for HTTPS mesh peers")
	managementListen := flags.String("management-listen", "", "serve the WorldFabric management API on a loopback address")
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
		if *nativeKV {
			return errors.New("-etcd-native-kv requires -mesh")
		}
		if *leaderReads {
			return errors.New("-etcd-leader-read-preference requires -mesh")
		}
		if *leaderWrites {
			return errors.New("-etcd-leader-write-preference requires -mesh")
		}
		if inbound.CertFile != "" || inbound.KeyFile != "" || storeTLS.Configured() || *peerCA != "" {
			return errors.New("TLS options require -mesh")
		}
		if *managementListen != "" {
			return serveManagedWorld(ctx, *managementListen)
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
	flags.Visit(func(setting *flag.Flag) {
		switch setting.Name {
		case "etcd-native-kv":
			config.EtcdNativeKV = *nativeKV
		case "etcd-leader-read-preference":
			config.EtcdLeaderReadPreference = *leaderReads
		case "etcd-leader-write-preference":
			config.EtcdLeaderWritePreference = *leaderWrites
		}
	})
	serverTLS, err := inbound.Load()
	if err != nil {
		return err
	}
	baseClient := mesh.NewHTTPClient()
	peerClient, err := (transporttls.Client{CAFile: *peerCA}).HTTP(baseClient)
	if err != nil {
		return err
	}
	var authorityClient *http.Client
	if storeTLS.Configured() {
		authorityClient, err = storeTLS.AuthorityHTTP(baseClient, config.StoreEndpoints)
		if err != nil {
			return err
		}
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	endpoint := *advertise
	if endpoint == "" {
		scheme := "http://"
		if serverTLS != nil {
			scheme = "https://"
		}
		endpoint = scheme + listener.Addr().String()
	}
	if serverTLS != nil && !strings.HasPrefix(endpoint, "https://") {
		return errors.New("the advertised endpoint must use HTTPS when listener TLS is configured")
	}
	capture, err := telemetry.New("worldd", diagnostics.TraceEndpoint)
	if err != nil {
		return err
	}
	defer ops.CloseOnExit(capture.Close)
	var authorityTLS *tls.Config
	if authorityClient != nil {
		if transport, ok := authorityClient.Transport.(*http.Transport); ok {
			authorityTLS = transport.TLSClientConfig
		}
		authorityClient = capture.Client(authorityClient)
	}
	node, err := meshnode.NewWithAuthorityClientTLS(ctx, config, foundation.NodeID(*nodeID), endpoint, *directory,
		capture.Client(peerClient), authorityClient, authorityTLS)
	if err != nil {
		return err
	}
	if *managementListen != "" {
		management, err := openManagement(*managementListen, worker.New(node))
		if err != nil {
			ops.CloseOnExit(node.Close)
			return err
		}
		defer ops.CloseOnExit(management)
	}
	diagnostics.TLS = serverTLS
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
		Handler: handler, TLSConfig: serverTLS, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 8 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	ticks := make(chan error, 1)
	requests := make(chan error, 1)
	tickCtx, stopTicks := context.WithCancel(ctx)
	defer stopTicks()
	go func() { ticks <- node.Run(capture.WithWorkerTracing(tickCtx)) }()
	go func() { requests <- transporttls.Serve(server, listener) }()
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
