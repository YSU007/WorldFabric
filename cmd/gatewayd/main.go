// Command gatewayd serves independent MMO client sessions.
package main

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/internal/managementhttp"
	"distributed_world_engine/internal/ops"
	"distributed_world_engine/internal/profilemesh"
	"distributed_world_engine/internal/telemetry"
	"distributed_world_engine/internal/transporttls"
	gatemanagement "distributed_world_engine/management/gateway"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("gateway stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("gatewayd", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:8090", "session listen address")
	joinTokenFlag := flags.String("join-token", "", "session join credential (defaults to DWE_JOIN_TOKEN)")
	joinTokenFile := flags.String("join-token-file", "", "read the session join credential from a file")
	peerCA := flags.String("peer-ca-file", "", "PEM trust roots for HTTPS worldd peers")
	configPath := flags.String("mesh", "", "durable mesh configuration, optional")
	managementListen := flags.String("management-listen", "", "serve Gateway diagnostics on a Management address (loopback by default)")
	var managementSettings managementhttp.Settings
	managementSettings.Bind(flags)
	managementID := flags.String("management-id", "gateway", "stable Gateway diagnostics source ID")
	managementTraces := flags.Bool("management-traces", false, "retain bounded local traces for the Management API")
	worlds := flags.String("worlds", "", "comma-separated worldd entry URLs")
	interval := flags.Duration("tick", 0, "MMO gameplay tick interval override")
	maxSessions := flags.Int("max-sessions", 0, "bounded concurrent sessions")
	idleTTL := flags.Duration("session-idle-ttl", 0, "expire idle player sessions (0 disables)")
	reserveTTL := flags.Duration("join-reserve-ttl", 0, "expire unclaimed durable joins (0 disables)")
	maxVisible := flags.Int("max-visible", gateway.DefaultMaxEntities, "nearest authorized entities per session")
	gameConfig := mmo.DefaultConfig()
	flags.Float64Var(&gameConfig.AOIRadius, "mmo-aoi-radius", gameConfig.AOIRadius, "default Player AOI entry radius in world units")
	flags.Float64Var(&gameConfig.AOIHysteresis, "mmo-aoi-hysteresis", gameConfig.AOIHysteresis, "default Player AOI exit margin in world units")
	flags.IntVar(&gameConfig.AOIMaxEntities, "mmo-aoi-max-entities", gameConfig.AOIMaxEntities, "default Runtime membership budget per MMO Player")

	maxObserverRadius := flags.Float64("management-player-observer-max-outer-radius", 0, "required maximum radius plus hysteresis for authorized Player Observer changes")
	debugMaximum := flags.Float64("management-debug-observer-max-extent", 0, "required maximum half-extent including hysteresis for Mesh Debug Observers")
	retainRegions := flags.Bool("retain-remote-regions", false, "retain shared remote regions for active mesh sessions")
	npc := flags.Bool("npc", false, "spawn an NPC at the world center")
	requireConditioned := flags.Bool("require-conditioned-strikes", false, "require mesh Workers to fence the attacker observation during Strike")
	var listenerTLS transporttls.Server
	listenerTLS.Bind(flags)
	var diagnostics ops.Config
	diagnostics.Bind(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}

	if err := managementSettings.ValidateListener(*managementListen); err != nil {
		return err
	}
	joinToken, err := resolveJoinToken(flags, *joinTokenFlag, *joinTokenFile)
	if err != nil {
		return err
	}
	if flags.NArg() != 0 || joinToken == "" || (*configPath == "") != (*worlds == "") || *interval < 0 {
		return errors.New("provide a join token and use -mesh with -worlds for durable mesh mode")
	}
	if *managementTraces && *managementListen == "" {
		return errors.New("-management-traces requires -management-listen")
	}
	if *retainRegions && *configPath == "" {
		return errors.New("retained remote regions require mesh mode")
	}
	if managementSettings.AllowDebugObservers {
		if *configPath == "" || !(*debugMaximum > 0 && *debugMaximum <= math.MaxFloat64/2) {
			return errors.New("Mesh Debug Observer control requires a finite positive maximum half-extent and a Mesh Runtime")
		}
	} else if *debugMaximum != 0 {
		return errors.New("the debug maximum half-extent requires -management-debug-observer-control")
	}
	if managementSettings.AllowPlayerObservers {
		required := gameConfig.AOIRadius + gameConfig.AOIHysteresis
		if !(*maxObserverRadius >= required) || math.IsInf(*maxObserverRadius, 0) {
			return fmt.Errorf("Player Observer control requires a finite maximum outer radius of at least %g", required)
		}
	} else if *maxObserverRadius != 0 {
		return errors.New("the maximum outer radius requires -management-player-observer-control")
	}
	if *maxVisible == 0 {
		*maxVisible = gateway.DefaultMaxEntities
	}
	recoverySecret, err := hex.DecodeString(os.Getenv("DWE_JOIN_RECOVERY_SECRET"))
	if err != nil {
		return errors.New("DWE_JOIN_RECOVERY_SECRET must contain a hexadecimal secret")
	}
	if (*reserveTTL != 0 || len(recoverySecret) != 0) && *configPath == "" {
		return errors.New("durable join recovery requires mesh mode")
	}
	listenerConfig, err := listenerTLS.Load()
	if err != nil {
		return err
	}
	diagnostics.TLS = listenerConfig

	capture, err := telemetry.New("gatewayd", diagnostics.TraceEndpoint)
	if err != nil {
		return err
	}
	defer ops.CloseOnExit(capture.Close)
	if *managementTraces {
		capture.EnableManagementTraces()
	}
	gameConfig.AOIMaxEntities = *maxVisible
	if managementSettings.AllowPlayerObservers {
		gameConfig.PlayerAOILimits = &profile.PlayerAOILimits{MaxOuterRadius: *maxObserverRadius, MaxEntities: *maxVisible}
	}
	gameConfig.RequireConditionedStrikes = *requireConditioned
	if *interval > 0 {
		gameConfig.TickInterval = *interval
	}
	var runtime profile.Runtime
	var scope gateway.MeshScope
	if *configPath != "" {
		config, err := mesh.LoadConfig(*configPath)
		if err != nil {
			return err
		}
		scope = gateway.MeshScope{World: config.World, Space: config.Space}
		gameConfig.Bounds = config.Bounds
		if *interval == 0 {
			gameConfig.TickInterval = config.TickInterval
		}
		peerClient, err := (transporttls.Client{CAFile: *peerCA}).HTTP(mesh.NewHTTPClient())
		if err != nil {
			return err
		}
		defer peerClient.CloseIdleConnections()
		runtime, err = profilemesh.New(config, strings.Split(*worlds, ","), capture.Client(peerClient))
		if err != nil {
			return err
		}
	} else {
		bounds := foundation.Bounds{Min: foundation.Vec2{X: -64, Y: -64}, Max: foundation.Vec2{X: 64, Y: 64}}
		gameConfig.Bounds = bounds
		local, err := makeLocal(bounds, gameConfig.TickInterval)
		if err != nil {
			return err
		}
		runtime = local
	}
	game, err := mmo.New(runtime, gameConfig)
	if err != nil {
		return err
	}
	session, err := gateway.New(game, gateway.Config{
		JoinToken: joinToken, MaxSessions: *maxSessions, MaxEntities: *maxVisible, IdleTTL: *idleTTL,
		JoinReserveTTL: *reserveTTL, JoinRecoverySecret: recoverySecret,
		RetainRemoteRegions: *retainRegions, MeshScope: scope, CaptureObservations: *managementListen != "",
	})
	if err != nil {
		return err
	}
	if *npc {
		b := gameConfig.Bounds
		pos := foundation.Vec2{X: b.Min.X/2 + b.Max.X/2, Y: b.Min.Y/2 + b.Max.Y/2}
		if _, err := game.AddNPC(ctx, "guard", pos); err != nil {
			return err
		}
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	if *managementListen != "" || diagnostics.Address != "" {
		listener = capture.MonitorServiceListener(listener)
	}
	processOps, err := ops.Open(diagnostics, capture.Metrics, func(w io.Writer) {
		fmt.Fprintf(w, "# HELP dwe_gateway_sessions Number of admitted gateway sessions.\n# TYPE dwe_gateway_sessions gauge\ndwe_gateway_sessions %d\n", session.SessionCount())
	})
	if err != nil {
		return err
	}
	defer ops.CloseOnExit(processOps.Close)
	if *managementListen != "" {
		managementScope := scope
		if managementScope.World == "" {
			managementScope = gateway.MeshScope{World: "mmo", Space: "overworld"}
		}
		backend, err := gatemanagement.New(session, foundation.NodeID(*managementID), managementScope, gameConfig.Bounds, "mmo", capture)
		if err != nil {
			return err
		}
		if ingress, ok := runtime.(*profilemesh.Runtime); ok {
			backend.SetMeshIngress(ingress)
		}
		if managementSettings.AllowDebugObservers {
			if err := backend.EnableDebugObservers(ctx, *debugMaximum); err != nil {
				return err
			}
		}
		shutdown, err := managementSettings.Open(*managementListen, backend)
		if err != nil {
			return err
		}
		defer ops.CloseOnExit(shutdown)
	}
	slog.Info("gateway ready", "address", listener.Addr().String())
	return serve(ctx, game, session, capture.Wrap(session), listener, listenerConfig)
}

func makeLocal(bounds foundation.Bounds, interval time.Duration) (*profile.Local, error) {
	kernel, err := world.New(world.Config{ID: "mmo", Spaces: []world.SpaceConfig{{
		ID: "overworld", Bounds: bounds, ChunkSize: 8, IndexSize: 4,
		TickInterval: interval, EventLimit: 1024, GhostMargin: 12,
		Cells: []partition.Cell{
			{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
			{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
		},
	}}})
	if err != nil {
		return nil, err
	}
	space, _ := kernel.Space("overworld")
	return profile.NewLocal(space, time.Now())
}

func serve(ctx context.Context, game *mmo.Game, session *gateway.Gateway, handler http.Handler, listener net.Listener, tlsConfig *tls.Config) error {
	runtime, cancel := context.WithCancel(ctx)
	expiryDone := make(chan struct{})
	go func() {
		defer close(expiryDone)
		session.RunSessionExpiry(runtime)
	}()
	defer func() {
		cancel()
		<-expiryDone
	}()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10, TLSConfig: tlsConfig}
	simulation, network := make(chan error, 1), make(chan error, 1)
	go func() { simulation <- runSimulation(runtime, game) }()
	go func() { network <- transporttls.Serve(server, listener) }()
	var err error
	waitSimulation := true
	select {
	case <-ctx.Done():
	case err = <-network:
	case err = <-simulation:
		waitSimulation = false
	}
	cancel()
	stop, finish := context.WithTimeout(context.Background(), 5*time.Second)
	defer finish()
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	if shutdownErr := server.Shutdown(stop); shutdownErr != nil {
		err = errors.Join(err, shutdownErr, server.Close())
	}
	if waitSimulation {
		select {
		case simulationErr := <-simulation:
			if simulationErr != nil && !errors.Is(simulationErr, context.Canceled) {
				err = errors.Join(err, simulationErr)
			}
		case <-stop.Done():
			err = errors.Join(err, stop.Err())
		}
	}
	return err
}

func runSimulation(ctx context.Context, game *mmo.Game) error {
	for {
		err := game.Run(ctx)
		if !errors.Is(err, profilemesh.ErrUnavailable) && !errors.Is(err, profile.ErrConflict) {
			return err
		}
		slog.Warn("simulation temporarily unavailable", "error", err)
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
