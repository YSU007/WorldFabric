package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	chaos "distributed_world_engine/scenario/sandbox"
	"distributed_world_engine/scenario/standard"
)

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Fatal(err)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("studiod", flag.ContinueOnError)
	productionConfig := flags.String("production-config", "", "mTLS identities and authenticated Production Studio targets")
	address := flags.String("listen", "127.0.0.1:8090", "loopback HTTP address")
	var upstream []string
	flags.Func("runtime", "configured loopback HTTP management origin (repeat for multiple Workers)", func(value string) error {
		if len(upstream) >= studio.MaxWorkerSources {
			return errors.New("too many configured Worker endpoints")
		}
		upstream = append(upstream, value)
		return nil
	})
	var gatewayManagement []string
	flags.Func("gateway-management", "loopback Gateway management origin for the same World (repeatable)", func(value string) error {
		gatewayManagement = append(gatewayManagement, value)
		return nil
	})
	var coordinatorManagement []string
	flags.Func("coordinator-management", "loopback Coordinator management origin for the same World (repeatable)", func(value string) error {
		coordinatorManagement = append(coordinatorManagement, value)
		return nil
	})
	assets := flags.String("assets", "web/studio/dist", "Vite client build directory")
	sandbox := flags.Bool("sandbox", false, "allow isolated scenario execution")
	initial := flags.String("scenario", "", "load an initial scenario (requires -sandbox)")
	verify := flags.String("verify-scenario", "", "run a local scenario test and write a JSON report")
	scenarioCatalog := flags.String("scenario-catalog", "", "approved local JSON catalog for Sandbox Test Lab or -verify-scenario")
	suite := flags.String("verify-suite", "", "run a local test suite and write a JSON report")
	chaosDir := flags.String("chaos-binaries", "", "trusted directory containing the fixed experiment binaries (Sandbox only)")
	chaosAudit := flags.String("chaos-audit-file", "", "private Sandbox audit path (default: studio-audit.json in -chaos-binaries)")
	chaosExperiment := flags.String("verify-chaos", "", "run a managed local fault experiment and write a JSON report")
	interval := flags.Duration("sample-interval", 250*time.Millisecond, "minimum viewport sample interval")
	if err := flags.Parse(args); err != nil {
		return err
	}
	headless := 0
	for _, selection := range []string{*verify, *suite, *chaosExperiment} {
		if selection != "" {
			headless++
		}
	}
	if flags.NArg() != 0 || !*sandbox && *initial != "" || *interval < 100*time.Millisecond || *interval > 5*time.Second ||
		headless > 1 || *chaosDir != "" && !*sandbox && *chaosExperiment == "" ||
		*scenarioCatalog != "" && !*sandbox && *verify == "" && *suite == "" ||
		*chaosAudit != "" && (!*sandbox || *chaosDir == "" || headless != 0) {
		return errors.New("invalid Studio options")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if *productionConfig != "" {
		if *sandbox || *initial != "" || headless != 0 || *chaosDir != "" || *scenarioCatalog != "" || len(upstream) != 0 ||
			len(gatewayManagement) != 0 || len(coordinatorManagement) != 0 {
			return errors.New("Production Studio uses only the connections in its protected configuration")
		}
		return serveProduction(ctx, *address, *assets, *productionConfig, *interval)
	}
	var catalog *standard.Catalog
	if *scenarioCatalog != "" {
		var err error
		catalog, err = standard.OpenCatalog(*scenarioCatalog)
		if err != nil {
			return fmt.Errorf("read scenario catalog: %w", err)
		}
	}
	if *verify != "" {
		testCtx, stop := context.WithTimeout(ctx, catalog.ScenarioTimeout(*verify))
		defer stop()
		report := catalog.Verify(testCtx, *verify, nil)
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			return err
		}
		if !report.Passed {
			return errors.New("scenario assertions failed")
		}
		return nil
	}
	if *suite != "" {
		testCtx, stop := context.WithTimeout(ctx, catalog.SuiteTimeout(*suite))
		defer stop()
		report := catalog.VerifySuite(testCtx, *suite, nil)
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			return err
		}
		if !report.Passed {
			return errors.New("scenario suite failed")
		}
		return nil
	}
	var options []studio.ServerOption
	if catalog != nil {
		options = append(options, studio.WithScenarioCatalog(catalog))
	}
	if *chaosDir != "" || *chaosExperiment != "" {
		if *chaosDir == "" {
			return errors.New("fault experiments require -chaos-binaries")
		}
		binaries, err := chaos.OpenBinaries(*chaosDir)
		if err != nil {
			return err
		}
		if *chaosExperiment != "" {
			if !slices.Contains(chaos.Experiments(), *chaosExperiment) {
				return errors.New("unknown local fault experiment")
			}
			report := binaries.Run(ctx, *chaosExperiment, nil)
			if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
				return err
			}
			if !report.Passed {
				return errors.New("fault experiment failed")
			}
			return nil
		}
		path := *chaosAudit
		if path == "" {
			path = filepath.Join(*chaosDir, "studio-audit.json")
		}
		audit, err := studio.OpenSandboxAudit(path)
		if err != nil {
			return fmt.Errorf("open Sandbox audit: %w", err)
		}
		defer audit.Close()
		options = append(options, studio.WithChaosSandbox(binaries, audit))
	}
	var source v1.Backend
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = (&net.Dialer{Timeout: time.Second}).DialContext
	transport.MaxConnsPerHost = 12
	transport.MaxResponseHeaderBytes = 16 << 10
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	connect := func(addresses []string) ([]v1.Backend, error) {
		sources := make([]v1.Backend, 0, len(addresses))
		for _, raw := range addresses {
			endpoint, err := url.Parse(raw)
			if err != nil {
				return nil, err
			}
			ip, err := netip.ParseAddr(endpoint.Hostname())
			if err != nil || !ip.IsLoopback() || ip.Zone() != "" {
				return nil, fmt.Errorf("runtime endpoint requires a literal loopback address")
			}
			client, err := v1.NewClient(raw, httpClient)
			if err != nil {
				return nil, err
			}
			sources = append(sources, client)
		}
		return sources, nil
	}
	sources, err := connect(upstream)
	if err != nil {
		return err
	}
	if len(sources) == 1 {
		source = sources[0]
	} else if len(sources) > 1 {
		cluster, err := studio.NewCluster(sources)
		if err != nil {
			return err
		}
		source = cluster
	}
	var components []studio.DiagnosticSource
	for _, group := range []struct {
		role      string
		addresses []string
	}{{"gateway", gatewayManagement}, {"coordinator", coordinatorManagement}} {
		backends, err := connect(group.addresses)
		if err != nil {
			return err
		}
		for _, backend := range backends {
			components = append(components, studio.DiagnosticSource{Backend: backend, Role: group.role})
		}
	}
	if len(components) != 0 {
		source, err = studio.NewDiagnosticGroup(source, components)
		if err != nil {
			return err
		}
	}
	listener, err := localhttp.Listen(*address)
	if err != nil {
		return err
	}
	defer listener.Close()
	var runner *standard.Runner
	if *sandbox {
		runner = standard.New(ctx)
		defer runner.Stop()
		if *initial != "" {
			if _, err := runner.Load(ctx, *initial); err != nil {
				return err
			}
		}
	}
	static := http.FileServerFS(os.DirFS(*assets))
	workspace := studio.New(ctx, source, runner, *interval, options...)
	defer workspace.CloseLiveWorld()
	mux := workspace.Handler(static)
	server := &http.Server{
		Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second,
		WriteTimeout: 8 * time.Second, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8 << 10,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("WorldFabric Studio listening", "url", "http://"+listener.Addr().String(), "sandbox", *sandbox)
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
