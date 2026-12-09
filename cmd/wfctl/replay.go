package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"distributed_world_engine/recording"
)

func replay(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || (args[0] != "record" && args[0] != "verify" && args[0] != "execute") {
		fmt.Fprintln(stderr, "Usage: wfctl replay <record|verify|execute> [options]")
		return 2
	}
	flags := flag.NewFlagSet("wfctl replay "+args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	var seed int64
	var path string
	switch args[0] {
	case "record":
		flags.Int64Var(&seed, "seed", 1, "layout seed for the cross-Cell timer scenario")
		fallthrough
	case "execute":
		flags.StringVar(&path, "plan", "", "fixed-tick simulation input plan JSON path (or - for stdin)")
	case "verify":
		flags.StringVar(&path, "file", "", "simulation archive JSON path (or - for stdin)")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	writesArchive := args[0] == "record"
	hasSeed, hasPlan := false, false
	flags.Visit(func(option *flag.Flag) {
		switch option.Name {
		case "seed":
			hasSeed = true
		case "plan":
			hasPlan = true
		}
	})
	if flags.NArg() != 0 || (!writesArchive && path == "") || (hasPlan && (path == "" || hasSeed)) {
		fmt.Fprintln(stderr, "invalid simulation replay options")
		return 2
	}
	var input io.Reader = os.Stdin
	if path != "" && path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return failResult(stderr, err)
		}
		defer file.Close()
		input = file
	}
	if writesArchive {
		var plan recording.SimulationPlan
		if hasPlan {
			var err error
			plan, err = recording.ReadSimulationPlan(input)
			if err != nil {
				return failResult(stderr, err)
			}
		} else {
			plan = recording.PlanCrossing(seed)
		}
		archive, err := recording.RecordSimulation(ctx, plan)
		if err != nil {
			return failResult(stderr, err)
		}
		return printJSON(stdout, stderr, archive)
	}
	if args[0] == "execute" {
		plan, err := recording.ReadSimulationPlan(input)
		if err != nil {
			return failResult(stderr, err)
		}
		result, err := recording.ExecuteSimulationInputs(ctx, plan)
		if err != nil {
			return failResult(stderr, err)
		}
		return printJSON(stdout, stderr, result)
	}
	archive, err := recording.ReadSimulation(input)
	if err != nil {
		return failResult(stderr, err)
	}
	result, err := recording.VerifySimulation(ctx, archive)
	if err != nil {
		return failResult(stderr, err)
	}
	if status := printJSON(stdout, stderr, result); status != 0 {
		return status
	}
	if !result.Matched {
		return failResult(stderr, errors.New("simulation diverged"))
	}
	return 0
}
