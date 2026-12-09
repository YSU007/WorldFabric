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
	"strconv"
	"strings"
	"syscall"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/managementhttp"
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
	exampleWorldID := flags.String("example-world", "", "World ID for the standalone managed example (default example)")
	exampleLargeMap := flags.Bool("example-large-map", false, "use a large sparse map with signed coordinate offsets in the standalone managed example")
	exampleMapSize := flags.Int("example-map-size", 0, "side length in world units for the standalone managed square example (64–1000000)")
	managementListen := flags.String("management-listen", "", "serve the WorldFabric management API on a Management address (loopback by default)")
	var managementSettings managementhttp.Settings
	managementSettings.Bind(flags)
	managementEvents := flags.Bool("management-events", true, "capture bounded native events when the Management API is enabled")
	managementTileTiming := flags.Bool("management-tile-update-timing", false, "measure actual spatial tile mutation work in the standalone managed Runtime")
	managementCommittedTiles := flags.Bool("management-committed-tiles", false, "serve opt-in global committed tile snapshots from a durable Worker")
	managementTraces := flags.Bool("management-traces", false, "retain bounded local traces for the Management API")
	managedTraceWindow := flags.Bool("management-trace-window", false, "permit authorized bounded local trace capture windows")
	managementMotion := flags.Bool("management-motion-events", false, "publish acknowledged fixed-tick motion summaries in the Management event journal")
	motionEntities := flags.String("management-motion-entities", "", "comma-separated entity IDs for exact durable Tick state changes (maximum 16)")
	replicaEntities := flags.String("management-replica-entities", "", "comma-separated entity IDs for regional replica events (maximum 16)")
	var diagnostics ops.Config
	diagnostics.Bind(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}

	if err := managementSettings.ValidateListener(*managementListen); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional argument")
	}
	if *exampleWorldID != "" && (*configPath != "" || *managementListen == "") {
		return errors.New("-example-world requires -management-listen without -mesh")
	}
	if *exampleLargeMap && (*configPath != "" || *managementListen == "") {
		return errors.New("-example-large-map requires standalone -management-listen without -mesh")
	}
	if *exampleMapSize != 0 && (*configPath != "" || *managementListen == "" || *exampleLargeMap || *exampleMapSize < 64 || *exampleMapSize > 1_000_000) {
		return errors.New("-example-map-size requires standalone -management-listen, a size from 64 to 1000000, and no -example-large-map")
	}
	if *managementTileTiming && (*configPath != "" || *managementListen == "") {
		return errors.New("-management-tile-update-timing requires standalone -management-listen without -mesh")
	}
	if *managementCommittedTiles && (*configPath == "" || *managementListen == "") {
		return errors.New("-management-committed-tiles requires -mesh and -management-listen")
	}
	if *managementTraces && (*configPath == "" || *managementListen == "") {
		return errors.New("-management-traces requires -mesh and -management-listen")
	}
	if *managedTraceWindow && (*configPath == "" || *managementListen == "" || !managementSettings.AllowControl || *managementTraces) {
		return errors.New("-management-trace-window requires an authenticated Management control listener and separate local trace retention")
	}
	if *managementMotion && (*configPath == "" || *managementListen == "" || !*managementEvents) {
		return errors.New("-management-motion-events requires -mesh, -management-listen and -management-events")
	}
	var selectedMotion, selectedReplicas []foundation.EntityID
	for _, option := range []struct {
		name, value string
		result      *[]foundation.EntityID
	}{
		{"-management-motion-entities", *motionEntities, &selectedMotion},
		{"-management-replica-entities", *replicaEntities, &selectedReplicas},
	} {
		if option.value == "" {
			continue
		}
		if *configPath == "" || *managementListen == "" || !*managementEvents {
			return errors.New(option.name + " requires -mesh, -management-listen and -management-events")
		}
		selection, err := parseEventEntityIDs(option.name, option.value)
		if err != nil {
			return err
		}
		*option.result = selection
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
			id := defaultExampleWorld
			if *exampleWorldID != "" {
				id = foundation.WorldID(*exampleWorldID)
			}
			return serveManagedWorld(ctx, *managementListen, id, managementSettings, *managementEvents, *exampleLargeMap, *exampleMapSize, *managementTileTiming)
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
	if *managementCommittedTiles && (len(config.StoreEndpoints) == 0 || config.SpatialTileDepth == 0) {
		return errors.New("-management-committed-tiles requires durable storage and spatial_tile_depth")
	}
	if len(selectedMotion) != 0 && len(config.StoreEndpoints) == 0 {
		return errors.New("-management-motion-entities requires durable storage")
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
	if *managementListen != "" || diagnostics.Address != "" {
		listener = capture.MonitorServiceListener(listener)
	}
	if *managementTraces {
		capture.EnableManagementTraces()
	}
	if *managedTraceWindow {
		capture.EnableWindowedManagementTraces()
	}
	var authorityTLS *tls.Config
	if authorityClient != nil {
		if transport, ok := authorityClient.Transport.(*http.Transport); ok {
			authorityTLS = transport.TLSClientConfig
		}
		authorityClient = capture.Client(authorityClient)
	}
	node, err := meshnode.NewWithAuthorityClientTLS(ctx, config, foundation.NodeID(*nodeID), endpoint, *directory,
		capture.Client(peerClient), authorityClient, authorityTLS, *managementListen != "" && *managementEvents)
	if err != nil {
		return err
	}
	if *managementListen != "" {
		if *managementMotion && !node.EnableMotionLifecycle() {
			ops.CloseOnExit(node.Close)
			return errors.New("-management-motion-events requires durable timed motion")
		}
		if len(selectedReplicas) != 0 && !node.EnableRegionalReplicaEvents(selectedReplicas) {
			ops.CloseOnExit(node.Close)
			return errors.New("Worker does not support regional replica event capture")
		}
		if len(selectedMotion) != 0 && !node.EnableMotionEntityEvents(selectedMotion) {
			ops.CloseOnExit(node.Close)
			return errors.New("-management-motion-entities requires durable fixed or hybrid motion")
		}
		node.EnableStorageTiming()
		backend := worker.NewWithTraceSupport(node, capture)
		if *managementCommittedTiles {
			stopTiles, err := backend.EnableCommittedTiles(ctx)
			if err != nil {
				ops.CloseOnExit(node.Close)
				return err
			}
			defer ops.CloseOnExit(stopTiles)
		}
		management, err := managementSettings.Open(*managementListen, backend)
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

func parseEventEntityIDs(flag, raw string) ([]foundation.EntityID, error) {
	invalid := errors.New(flag + " requires up to 16 distinct positive decimal entity IDs")
	if strings.Count(raw, ",") >= authority.MaxMotionEventEntities {
		return nil, invalid
	}
	items := strings.Split(raw, ",")
	ids := make([]foundation.EntityID, 0, len(items))
	seen := make(map[foundation.EntityID]bool, len(items))
	for _, item := range items {
		value, err := strconv.ParseUint(item, 10, 64)
		id := foundation.EntityID(value)
		if err != nil || id == 0 || seen[id] || strconv.FormatUint(value, 10) != item {
			return nil, invalid
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids, nil
}
