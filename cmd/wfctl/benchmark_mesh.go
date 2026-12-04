package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"distributed_world_engine/scenario/sandbox"
)

func benchmarkMesh(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	config := sandbox.DefaultMeshLoadConfig()
	flags := flag.NewFlagSet("wfctl benchmark mesh", flag.ContinueOnError)
	flags.SetOutput(stderr)
	binariesPath := flags.String("sandbox-binaries", "", "trusted directory for managed etcd, coordinatord and worldd")
	format := flags.String("format", "json", "output format (json or csv)")
	flags.IntVar(&config.Workers, "workers", config.Workers, "local managed Workers (1, 2, 4 or 8)")
	flags.IntVar(&config.Entities, "entities", config.Entities, "world entities (1000 or 10000)")
	flags.IntVar(&config.Movers, "movers", config.Movers, "active entity inputs per round")
	flags.IntVar(&config.Observers, "observers", config.Observers, "authorized MMO observers per round")
	flags.IntVar(&config.AOIRadius, "aoi-radius", config.AOIRadius, "observer radius in world units")
	flags.StringVar(&config.CellLayout, "cell-layout", config.CellLayout, "striped or grid")
	flags.StringVar(&config.Distribution, "distribution", config.Distribution, "walk, hotspot or cross-all")
	flags.IntVar(&config.DurationMS, "duration-ms", config.DurationMS, "fixed workload window")
	flags.IntVar(&config.InputIntervalMS, "input-interval-ms", config.InputIntervalMS, "interval between input and observation rounds")
	flags.Int64Var(&config.Seed, "seed", config.Seed, "entity layout and command seed")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *binariesPath == "" || (*format != "json" && *format != "csv") || config.Validate() != nil {
		fmt.Fprintln(stderr, "invalid managed Mesh benchmark arguments")
		return 2
	}
	binaries, err := sandbox.OpenBinaries(*binariesPath)
	if err != nil {
		return failResult(stderr, err)
	}
	report, runErr := binaries.RunMeshLoad(ctx, config, nil)
	if *format == "csv" {
		err = report.WriteCSV(stdout)
	} else {
		err = json.NewEncoder(stdout).Encode(report)
	}
	if err != nil {
		return failResult(stderr, err)
	}
	if runErr != nil {
		return failResult(stderr, runErr)
	}
	return 0
}
