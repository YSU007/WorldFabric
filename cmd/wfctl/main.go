// Command wfctl provides WorldFabric developer tooling.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/load"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && args[0] == "version" {
		info := struct {
			Version       string `json:"version"`
			Revision      string `json:"revision,omitempty"`
			ManagementAPI string `json:"managementApi"`
		}{Version: "(devel)", ManagementAPI: v1.Version}
		if build, ok := debug.ReadBuildInfo(); ok {
			if build.Main.Version != "" {
				info.Version = build.Main.Version
			}
			for _, field := range build.Settings {
				if field.Key == "vcs.revision" {
					info.Revision = field.Value
				}
			}
		}
		return printJSON(stdout, stderr, info)
	}
	if len(args) > 0 {
		switch args[0] {
		case "benchmark":
			if len(args) >= 2 {
				switch args[1] {
				case "run":
					return benchmarkRun(ctx, args[2:], stdout, stderr)
				case "mesh":
					return benchmarkMesh(ctx, args[2:], stdout, stderr)
				case "serve":
					return serveBenchmark(ctx, args[2:], stdout, stderr)
				}
			}
		case "scenarios", "tests":
			if len(args) >= 2 && args[0] == "scenarios" && args[1] == "live-presets" {
				return liveSessions(ctx, append([]string{"presets"}, args[2:]...), stdout, stderr)
			}
			return scenarios(ctx, args, stdout, stderr)
		case "maps":
			if len(args) >= 2 && args[1] == "list" {
				return liveSessions(ctx, append([]string{"maps"}, args[2:]...), stdout, stderr)
			}
		case "players":
			if len(args) >= 2 && (args[1] == "list" || args[1] == "inspect") {
				return liveSessions(ctx, append([]string{"players-" + args[1]}, args[2:]...), stdout, stderr)
			}
		case "sessions":
			return liveSessions(ctx, args[1:], stdout, stderr)
		case "recordings":
			return recordings(ctx, args[1:], stdout, stderr)
		case "replay":
			return replay(ctx, args[1:], stdout, stderr)
		case "capabilities", "worlds", "entities", "observers", "chunks", "workers", "diagnostics", "events", "traces", "admin":
			return managementRun(ctx, args, stdout, stderr)
		case "-h", "--help":
			usage(stdout)
			return 0
		}
	}
	usage(stderr)
	return 2
}

func usage(out io.Writer) {
	fmt.Fprintln(out, "Usage: wfctl <version|capabilities|worlds|entities|observers|chunks|workers|diagnostics|events|traces|scenarios|tests|maps|sessions|players|recordings|replay|benchmark|admin> [command] [options]")
}

func printJSON(stdout, stderr io.Writer, value any) int {
	if err := json.NewEncoder(stdout).Encode(value); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func failResult(stderr io.Writer, err error) int {
	fmt.Fprintln(stderr, err)
	if errors.Is(err, context.Canceled) {
		return 130
	}
	return 1
}

func benchmarkRun(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	config := load.DefaultConfig()
	flags := flag.NewFlagSet("wfctl benchmark run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.IntVar(&config.Entities, "entities", config.Entities, "total generated entities (1000, 10000, 100000 or opt-in 1000000)")
	flags.IntVar(&config.Visible, "visible", config.Visible, "viewport entities (100, 1000 or 10000)")
	flags.IntVar(&config.Movers, "movers", config.Movers, "number of active movers")
	flags.IntVar(&config.Consumers, "consumers", config.Consumers, "concurrent Management API consumers")
	flags.IntVar(&config.Observers, "observers", config.Observers, "Runtime AOI observers")
	flags.IntVar(&config.AOIRadius, "aoi-radius", config.AOIRadius, "observer radius in world units (8–64, default 24)")
	flags.IntVar(&config.DurationMS, "duration-ms", config.DurationMS, "duration of each measurement phase in milliseconds")
	flags.IntVar(&config.IntervalMS, "interval-ms", config.IntervalMS, "viewport observation interval in milliseconds")
	flags.Int64Var(&config.Seed, "seed", config.Seed, "deterministic 32-bit entity layout seed")
	flags.StringVar(&config.Layout, "layout", "", "default layout or clustered with 100000 world and 10000 viewport entities")
	format := flags.String("format", "json", "output format (json or csv)")
	studioStream := flags.Bool("studio-stream", false, "include the real local Studio connection and WebSocket comparison")
	observerPhases := flags.Bool("observer-phases", false, "compare continuous Runtime Debug Observer sampling with active configuration")
	managedObserver := flags.Bool("managed-observer-phase", false, "measure the local Runtime with one continuously scheduled Management Debug Observer")
	aggregatePhases := flags.Bool("aggregate-phases", false, "include the same world with its spatial index and full-world tile queries")
	combined := flags.Bool("combined-observation", false, "measure concurrent tiles, viewport replacements and Runtime Observer configuration")
	allowMillion := flags.Bool("allow-million-entities", false, "opt into the high-resource local benchmark at exactly 1000000 entities")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || (*format != "json" && *format != "csv") {
		fmt.Fprintln(stderr, "unexpected benchmark arguments or output format")
		return 2
	}
	if *aggregatePhases {
		config = config.WithAggregatePhases()
	}
	if *observerPhases {
		config = config.WithObserverPhases()
	}
	if *managedObserver {
		config = config.WithManagedObserverPhase()
	}
	if *combined {
		if !*studioStream {
			fmt.Fprintln(stderr, "combined observation requires -studio-stream")
			return 2
		}
		config = config.WithCombinedObservation()
	}
	var validationErr error
	if *allowMillion {
		config, validationErr = config.ForMillionEntityRun()
	} else {
		validationErr = config.Validate()
	}
	if validationErr != nil {
		fmt.Fprintln(stderr, validationErr)
		return 2
	}
	runBenchmark := load.Run
	if *studioStream {
		runBenchmark = studio.RunLoadBenchmark
	}
	report, err := runBenchmark(ctx, config)
	if err != nil {
		fmt.Fprintln(stderr, err)
		if ctx.Err() != nil {
			return 130
		}
		return 1
	}
	if *format == "csv" {
		err = report.WriteCSV(stdout)
	} else {
		err = json.NewEncoder(stdout).Encode(report)
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
