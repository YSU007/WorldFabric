package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"distributed_world_engine/scenario/sandbox"
	"distributed_world_engine/scenario/standard"
)

func scenarios(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) >= 2 && args[1] == "list" {
		flags := flag.NewFlagSet("wfctl "+args[0]+" list", flag.ContinueOnError)
		flags.SetOutput(stderr)
		path := flags.String("catalog", "", "local JSON catalog of project scenarios and suites")
		var sandboxPath string
		if args[0] != "tests" {
			flags.StringVar(&sandboxPath, "sandbox-binaries", "", "trusted installation for isolated distributed scenarios")
		}
		if err := flags.Parse(args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			return 2
		}
		if flags.NArg() != 0 || (*path != "" && sandboxPath != "") {
			fmt.Fprintln(stderr, "select a project catalog or a managed Runtime installation")
			return 2
		}
		if sandboxPath != "" {
			binaries, err := sandbox.OpenBinaries(sandboxPath)
			if err != nil {
				return failResult(stderr, err)
			}
			return printJSON(stdout, stderr, binaries.Definitions())
		}
		catalog, err := openScenarioCatalog(*path)
		if err != nil {
			return failResult(stderr, err)
		}
		if args[0] == "tests" {
			return printJSON(stdout, stderr, catalog.Suites())
		}
		return printJSON(stdout, stderr, catalog.Definitions())
	}
	if len(args) < 2 || args[1] != "run" {
		fmt.Fprintf(stderr, "Usage: wfctl %s <list|run> [options]\n", args[0])
		return 2
	}
	suite := args[0] == "tests"
	flags := flag.NewFlagSet("wfctl "+args[0]+" run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var id *string
	var timeout *time.Duration
	catalogPath := flags.String("catalog", "", "local JSON catalog of project scenarios and suites")
	var sandboxPath string
	junitPath := flags.String("junit", "", "also export this run as JUnit XML")
	if suite {
		id = flags.String("suite", "", "suite ID from wfctl tests list")
		timeout = flags.Duration("timeout", standard.DefaultSuiteTimeout, "maximum run duration")
	} else {
		id = flags.String("id", "", "scenario ID from wfctl scenarios list")
		timeout = flags.Duration("timeout", standard.DefaultScenarioTimeout, "maximum run duration")
		flags.StringVar(&sandboxPath, "sandbox-binaries", "", "trusted installation for an isolated distributed scenario")
	}
	if err := flags.Parse(args[2:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if sandboxPath != "" && *catalogPath != "" {
		fmt.Fprintln(stderr, "select a project catalog or a managed Runtime installation")
		return 2
	}
	if flags.NArg() != 0 || *id == "" || *timeout <= 0 || *timeout > standard.MaxRunTimeout {
		fmt.Fprintln(stderr, "provide a registered ID and a timeout within two minutes")
		return 2
	}
	catalog, err := openScenarioCatalog(*catalogPath)
	if err != nil {
		return failResult(stderr, err)
	}
	var hasTimeout bool
	flags.Visit(func(option *flag.Flag) { hasTimeout = hasTimeout || option.Name == "timeout" })
	if !hasTimeout {
		switch {
		case sandboxPath != "":
			*timeout = 40 * time.Second
		case suite:
			*timeout = catalog.SuiteTimeout(*id)
		default:
			*timeout = catalog.ScenarioTimeout(*id)
		}
	}
	run, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	var report interface{ WriteJUnit(io.Writer) error }
	var ok bool
	switch {
	case suite:
		result := catalog.VerifySuite(run, *id, nil)
		report, ok = result, result.Passed
	case sandboxPath != "":
		installed, err := sandbox.OpenBinaries(sandboxPath)
		if err != nil {
			return failResult(stderr, err)
		}
		result := installed.Run(run, *id, nil).VerificationReport()
		report, ok = result, result.Passed
	default:
		result := catalog.Verify(run, *id, nil)
		report, ok = result, result.Passed
	}
	if *junitPath != "" {
		if err := writeScenarioJUnit(*junitPath, report.WriteJUnit); err != nil {
			return failResult(stderr, err)
		}
	}
	if status := printJSON(stdout, stderr, report); status != 0 {
		return status
	}
	if !ok {
		if ctx.Err() != nil {
			return failResult(stderr, ctx.Err())
		}
		return failResult(stderr, errors.New("scenario execution failed"))
	}
	return 0
}

func openScenarioCatalog(path string) (*standard.Catalog, error) {
	if path == "" {
		return nil, nil
	}
	return standard.OpenCatalog(path)
}

func writeScenarioJUnit(path string, write func(io.Writer) error) error {
	output, err := os.CreateTemp(filepath.Dir(path), ".scenario-junit-*")
	if err != nil {
		return err
	}
	defer os.Remove(output.Name())
	writeErr := write(output)
	if err := errors.Join(writeErr, output.Close()); err != nil {
		return err
	}
	return os.Rename(output.Name(), path)
}
