// Command bot benchmarks the MMO and SLG profiles on local or durable runtimes.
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
	"strings"
	"syscall"
	"time"

	"distributed_world_engine/internal/workload"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	cancel()
	os.Exit(code)
}

func run(ctx context.Context, args []string, out, errOut io.Writer) int {
	flags := flag.NewFlagSet("bot", flag.ContinueOnError)
	flags.SetOutput(errOut)
	var config workload.Config
	var worlds, startFile string
	flags.StringVar(&config.Scenario, "scenario", "mmo", "profile: mmo or slg")
	flags.StringVar(&config.Distribution, "distribution", "", "MMO: uniform, walk, cross, cross-all, hotspot; SLG: pan, zoom, arrivals, war")
	flags.BoolVar(&config.BalancedCrossing, "balanced-crossing", false, "alternate starting sides on each MMO cross-all boundary")
	flags.IntVar(&config.Entities, "entities", 1000, "total entities, including movers and MMO players")
	flags.IntVar(&config.Observers, "observers", 100, "MMO player observers or SLG cameras")
	flags.BoolVar(&config.NPCPatrol, "npc-patrol", false, "enable patrol for background MMO NPCs")
	flags.BoolVar(&config.MMOSetupSpawnBatch, "mmo-setup-spawn-batch", false, "batch stationary NPC setup in an empty fixed durable MMO world")
	flags.BoolVar(&config.MMOEstablishedAOI, "mmo-established-aoi", false, "establish one complete supplier AOI frame after setup and before the fixed MMO workload window")
	flags.BoolVar(&config.BatchAOI, "batch-aoi", false, "reuse one world observation snapshot per round")
	flags.BoolVar(&config.MMORoundRecovery, "mmo-round-recovery", false, "replay unavailable MMO inputs and frames inside a fixed mesh round")
	flags.BoolVar(&config.GuardedInputHTTPTrace, "guarded-input-http-trace", false, "report HTTP connection and first-byte timing for direct guarded inputs during mesh MMO rounds")
	flags.BoolVar(&config.SLGChunkCoverage, "slg-chunk-coverage", false, "enable Chunk coverage for large SLG camera selections")
	flags.BoolVar(&config.SLGFocusedCameras, "slg-focused-cameras", false, "focus SLG camera centers around the central Cell crossing")
	flags.BoolVar(&config.SLGRetainedObservation, "slg-retained-observation", false, "retain remote candidates across SLG mesh camera batches")
	flags.IntVar(&config.SLGTroopParallelism, "slg-troop-parallelism", 0, "phased mesh SLG pan/zoom troop dispatch width (1–32, 0 preserves serial SLG)")
	flags.IntVar(&config.AOILimit, "aoi-limit", 0, "nearest authorized entities per MMO observation; 0 means unlimited")
	flags.IntVar(&config.Parallelism, "parallelism", 1, "maximum concurrent MMO inputs or observations per phase (1–256)")
	flags.IntVar(&config.Movers, "movers", 50, "MMO input senders or SLG marching troops")
	flags.IntVar(&config.Cells, "cells", 0, "local cells: 1, 2, 4 or 8 (default 1); mesh: assignment count")
	flags.Float64Var(&config.Size, "size", 0, "square local side length (default MMO 256, SLG 4096)")
	flags.Float64Var(&config.ChunkSize, "chunk-size", 0, "local chunk side length (default 16); mesh: from config")
	flags.IntVar(&config.TickHz, "tick-hz", 0, "tick or polling frequency (default local 20; mesh: from config)")
	flags.IntVar(&config.Samples, "samples", 0, "round count (default 20 when duration is omitted)")
	flags.DurationVar(&config.Duration, "duration", 0, "wall time during which paced rounds can start, excluding setup")
	flags.Func("round-interval", "positive interval between offered rounds, independent of the simulation Tick", func(raw string) error {
		interval, err := time.ParseDuration(raw)
		if err != nil {
			return err
		}
		if interval <= 0 {
			return errors.New("round-interval must be positive")
		}
		config.RoundInterval = interval
		return nil
	})
	flags.Int64Var(&config.Seed, "seed", 42, "workload random seed")
	flags.StringVar(&config.MeshPath, "mesh", "", "durable mesh configuration file")
	flags.StringVar(&worlds, "worlds", "", "comma-separated worldd base URLs")
	flags.StringVar(&startFile, "workload-start-file", "", "new file for the workload start Unix timestamp in nanoseconds")
	if err := flags.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(errOut, "bot expects flags only")
		return 2
	}
	if config.Parallelism < 1 {
		fmt.Fprintln(errOut, "parallelism must be positive")
		return 2
	}
	if worlds != "" {
		config.Worlds = strings.Split(worlds, ",")
	}
	if startFile != "" {
		config.WorkloadStarted = func(start time.Time) error {
			file, err := os.OpenFile(startFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
			if err != nil {
				return err
			}
			_, writeErr := fmt.Fprintf(file, "%d\n", start.UnixNano())
			return errors.Join(writeErr, file.Close())
		}
	}
	report, err := workload.Run(ctx, config)
	if report.Scenario == "" {
		fmt.Fprintln(errOut, err)
		return 2
	}
	encoding := json.NewEncoder(out)
	encoding.SetIndent("", "  ")
	if writeErr := encoding.Encode(report); writeErr != nil {
		fmt.Fprintln(errOut, writeErr)
		return 1
	}
	if err != nil {
		fmt.Fprintln(errOut, err)
		return 1
	}
	return 0
}
