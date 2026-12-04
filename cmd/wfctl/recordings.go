package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/recording"
)

func recordings(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || !slices.Contains([]string{"inspect", "capture", "capture-managed"}, args[0]) {
		fmt.Fprintln(stderr, "Usage: wfctl recordings <inspect|capture|capture-managed> [options]")
		return 2
	}
	if args[0] != "inspect" {
		return captureRecording(ctx, args[0], args[1:], stdout, stderr)
	}
	flags := flag.NewFlagSet("wfctl recordings inspect", flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("file", "", "observation recording JSON path, or - for stdin")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *path == "" || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "provide a recording file")
		return 2
	}
	var reader io.Reader = os.Stdin
	if *path != "-" {
		file, err := os.Open(*path)
		if err != nil {
			return failResult(stderr, err)
		}
		defer file.Close()
		reader = file
	}
	summary, err := recording.Inspect(reader)
	if err != nil {
		return failResult(stderr, err)
	}
	return printJSON(stdout, stderr, summary)
}

func captureRecording(ctx context.Context, operation string, args []string, stdout, stderr io.Writer) int {
	managed := operation == "capture-managed"
	flags := flag.NewFlagSet("wfctl recordings "+operation, flag.ContinueOnError)
	flags.SetOutput(stderr)
	var management managementOptions
	management.bind(flags, "recordings", "capture")
	var capture recording.CaptureOptions
	var worker, requestID, confirm string
	interval := 500 * time.Millisecond
	if managed {
		interval = 250 * time.Millisecond
		flags.StringVar(&worker, "worker", "", "exact durable Worker ID")
		flags.StringVar(&requestID, "request-id", "", "client audit request ID")
		flags.StringVar(&confirm, "confirm", "", "repeat the Worker, bounds, frame count and interval as worker/bounds/frames/interval")
	}
	flags.IntVar(&capture.Frames, "frames", 6, "number of viewport samples, including the initial Snapshot")
	flags.DurationVar(&capture.Interval, "interval", interval, "time between each sample")
	bounds := flags.String("bounds", "", "viewport coordinates minX,minY,maxX,maxY")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || !capture.Valid() || management.timeout <= 0 || management.timeout > 2*time.Minute {
		fmt.Fprintln(stderr, "invalid recording options")
		return 2
	}
	// Validate the rectangle before connecting. Resolve the actual scope
	// from Capability Discovery after opening the configured connection.
	query, err := v1.ParseQuery(url.Values{"world": {"world"}, "space": {"space"}, "bounds": {*bounds}})
	if err != nil {
		fmt.Fprintln(stderr, "recording requires a valid -bounds rectangle")
		return 2
	}
	var request v1.RecordingCaptureRequest
	if managed {
		target := v1.RecordingTarget{Worker: foundation.NodeID(worker), Bounds: query.Bounds, Frames: capture.Frames,
			IntervalMillis: int(capture.Interval / time.Millisecond)}
		request = v1.RecordingCaptureRequest{RecordingTarget: target, RequestID: requestID}
		if confirm == fmt.Sprintf("%s/%s/%d/%s", worker, *bounds, capture.Frames, capture.Interval) {
			request.Confirm = target
		}
		if request.Validate() != nil || capture.Interval%time.Millisecond != 0 || management.instance == "" {
			fmt.Fprintln(stderr, "managed recording requires an exact -instance, -request-id and target confirmation")
			return 2
		}
	}
	client, closeClient, err := management.connection.Connect()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	defer closeClient()
	session, cancel := context.WithTimeout(ctx, management.timeout)
	defer cancel()
	caps, err := client.Capabilities(session)
	if err != nil {
		return failResult(stderr, err)
	}
	query.World, query.Space, err = managementScope(caps, management)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	capture.InstanceID = caps.InstanceID
	if management.instance != "" {
		capture.InstanceID = management.instance
	}
	if managed {
		if caps.InstanceID != management.instance || !slices.Contains(caps.Control, v1.RecordingCaptureAction) {
			return failResult(stderr, v1.ErrForbidden)
		}
		result, err := client.RecordingCapture(session,
			v1.ControlScope{InstanceID: management.instance, WorldID: query.World, SpaceID: query.Space}, request)
		if err != nil {
			return failResult(stderr, err)
		}
		summary, err := recording.Inspect(bytes.NewReader(result.Archive))
		if err != nil {
			return failResult(stderr, err)
		}
		if summary.InstanceID != management.instance || summary.WorldID != query.World || summary.SpaceID != query.Space ||
			summary.Integrity != "verified" || summary.Snapshots != 1 || summary.Deltas != capture.Frames-1 {
			return failResult(stderr, v1.ErrUnavailable)
		}
		return printJSON(stdout, stderr, result.Archive)
	}
	archive, err := recording.CaptureObservation(session, client, query, capture)
	if err != nil {
		return failResult(stderr, err)
	}
	return printJSON(stdout, stderr, json.RawMessage(archive))
}
