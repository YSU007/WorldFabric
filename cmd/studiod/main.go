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
	"syscall"
	"time"

	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/studio"
	"distributed_world_engine/internal/studio/scenarios"
	v1 "distributed_world_engine/management/v1"
)

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Fatal(err)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("studiod", flag.ContinueOnError)
	address := flags.String("listen", "127.0.0.1:8090", "loopback HTTP address")
	var upstream []string
	flags.Func("runtime", "configured loopback HTTP management origin (repeat for multiple Workers)", func(value string) error {
		if len(upstream) >= studio.MaxWorkerSources {
			return errors.New("too many configured Worker endpoints")
		}
		upstream = append(upstream, value)
		return nil
	})
	assets := flags.String("assets", "web/studio/dist", "Vite client build directory")
	sandbox := flags.Bool("sandbox", false, "allow isolated scenario execution")
	initial := flags.String("scenario", "", "load an initial scenario (requires -sandbox)")
	verify := flags.String("verify-scenario", "", "run a local scenario test and write a JSON report")
	interval := flags.Duration("sample-interval", 250*time.Millisecond, "minimum viewport sample interval")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || !*sandbox && *initial != "" || *interval < 100*time.Millisecond || *interval > 5*time.Second {
		return errors.New("invalid Studio options")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if *verify != "" {
		testCtx, stop := context.WithTimeout(ctx, 6*time.Second)
		defer stop()
		report := scenarios.Verify(testCtx, *verify)
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			return err
		}
		if !report.Passed {
			return errors.New("scenario assertions failed")
		}
		return nil
	}
	var source v1.Backend
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = (&net.Dialer{Timeout: time.Second}).DialContext
	transport.MaxConnsPerHost = 12
	transport.MaxResponseHeaderBytes = 16 << 10
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	sources := make([]v1.Backend, 0, len(upstream))
	for _, raw := range upstream {
		endpoint, err := url.Parse(raw)
		if err != nil {
			return err
		}
		ip, err := netip.ParseAddr(endpoint.Hostname())
		if err != nil || !ip.IsLoopback() || ip.Zone() != "" {
			return fmt.Errorf("runtime endpoint requires a literal loopback address")
		}
		client, err := v1.NewClient(raw, httpClient)
		if err != nil {
			return err
		}
		sources = append(sources, client)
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
	listener, err := localhttp.Listen(*address)
	if err != nil {
		return err
	}
	defer listener.Close()
	var runner *scenarios.Runner
	if *sandbox {
		runner = scenarios.New(ctx)
		defer runner.Stop()
		if *initial != "" {
			if _, err := runner.Load(ctx, *initial); err != nil {
				return err
			}
		}
	}
	static := http.FileServerFS(os.DirFS(*assets))
	mux := studio.New(ctx, source, runner, *interval).Handler(static)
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
