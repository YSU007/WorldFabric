package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/studio"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/sandbox"
)

func liveSessions(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "Usage: wfctl sessions <list|inspect|start|stop|pause|resume|reset|remove|verify> [options]")
		return 2
	}
	action := args[0]
	flags := flag.NewFlagSet("wfctl sessions "+action, flag.ContinueOnError)
	flags.SetOutput(stderr)
	endpoint := flags.String("studio", "http://127.0.0.1:8090", "loopback Studio Sandbox origin")
	timeout := flags.Duration("timeout", 5*time.Second, "Studio request timeout")
	file := flags.String("config", "", "optional Live World configuration JSON for start")
	confirmReset := flags.Bool("confirm", false, "confirm replacing the current world and its temporary data")
	confirm := flags.Bool("confirm-high-load", false, "authorize higher-resource configuration")
	player := flags.Uint64("player", 0, "optional Player ID for the live movement assertion")
	limit := flags.Uint("limit", 64, "maximum player rows from 1 to 128")
	offset := flags.Uint("offset", 0, "player roster offset from the previous page")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	address, err := url.Parse(*endpoint)
	if err != nil || address.Scheme != "http" || address.User != nil || address.Path != "" ||
		address.RawQuery != "" || address.Fragment != "" || !localhttp.Trusted(&http.Request{Host: address.Host}, false) ||
		*timeout <= 0 || *timeout > time.Minute {
		fmt.Fprintln(stderr, "a loopback Studio origin and a timeout up to one minute are required")
		return 2
	}
	path := studio.Prefix + "/live-world"
	var id string
	method := http.MethodGet
	var payload []byte
	switch action {
	case "list", "inspect", "maps", "presets", "players-list", "players-inspect":
	case "start":
		config := sandbox.DefaultLiveWorldConfig()
		if *file != "" {
			if err := decodeObserverCommandFile(*file, &config); err != nil {
				return failResult(stderr, err)
			}
		}
		if err := config.Validate(); err != nil {
			return failResult(stderr, err)
		}
		payload, err = json.Marshal(struct {
			Config          sandbox.LiveWorldConfig `json:"config"`
			ConfirmHighLoad bool                    `json:"confirmHighLoad"`
		}{config, *confirm})
		method = http.MethodPost
	case "reset":
		if !*confirmReset {
			fmt.Fprintln(stderr, "sessions reset requires -confirm")
			return 2
		}
		method, payload = http.MethodPost, []byte(`{"confirm":true}`)
	case "verify":
		method = http.MethodPost
		if *player == 0 {
			payload = []byte("{}")
		} else {
			payload, err = json.Marshal(struct {
				Entity uint64 `json:"entity,string"`
			}{*player})
		}
	case "stop", "remove", "pause", "resume":
		if action == "stop" || action == "remove" {
			method = http.MethodDelete
		} else {
			method = http.MethodPost
			payload = []byte(`{"paused":false}`)
			if action == "pause" {
				payload = []byte(`{"paused":true}`)
			}
		}
	default:
		fmt.Fprintln(stderr, "unknown sessions command")
		return 2
	}
	if err != nil {
		return failResult(stderr, err)
	}
	if *confirmReset && action != "reset" {
		fmt.Fprintln(stderr, "-confirm requires sessions reset")
		return 2
	}
	if action != "start" && (*file != "" || *confirm) {
		fmt.Fprintln(stderr, "launch options require sessions start")
		return 2
	}
	if action != "verify" && *player != 0 {
		fmt.Fprintln(stderr, "-player requires sessions verify")
		return 2
	}
	switch action {
	case "inspect", "stop", "remove", "pause", "resume", "reset", "verify", "players-list", "players-inspect":
		id = flags.Arg(0)
		expected := 1
		if action == "players-inspect" {
			expected = 2
		}
		decoded, err := hex.DecodeString(id)
		if flags.NArg() != expected || err != nil || len(decoded) != 16 || id != strings.ToLower(id) {
			fmt.Fprintln(stderr, "one valid Session ID is required")
			return 2
		}
	default:
		if flags.NArg() != 0 {
			fmt.Fprintln(stderr, "unexpected session arguments")
			return 2
		}
	}
	switch action {
	case "players-list":
		if *limit == 0 || *limit > 128 || *offset > 10_000 {
			fmt.Fprintln(stderr, "players list requires a limit from 1 to 128 and a valid roster offset")
			return 2
		}
		path += "/" + id + "/players?limit=" + strconv.FormatUint(uint64(*limit), 10) +
			"&offset=" + strconv.FormatUint(uint64(*offset), 10)
	case "players-inspect":
		entity, parseErr := strconv.ParseUint(flags.Arg(1), 10, 64)
		if parseErr != nil || entity == 0 {
			fmt.Fprintln(stderr, "players inspect requires a positive Entity ID")
			return 2
		}
		path += "/" + id + "/players/" + strconv.FormatUint(entity, 10)
	}
	if method != http.MethodGet && id != "" {
		path += "/" + id
		switch action {
		case "reset", "verify":
			path += "/" + action
		case "pause", "resume":
			path += "/bots"
		case "remove":
			path += "/record"
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, address.String()+path, bytes.NewReader(payload))
	if err != nil {
		return failResult(stderr, err)
	}
	if method != http.MethodGet {
		req.Header.Set("Origin", address.String())
		req.Header.Set("Content-Type", "application/json")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: *timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(req)
	if err != nil {
		return failResult(stderr, err)
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNoContent || action == "reset" && response.StatusCode == http.StatusAccepted {
		return printJSON(stdout, stderr, struct {
			ID     string `json:"id"`
			Action string `json:"action"`
		}{id, action})
	}
	reader := &io.LimitedReader{R: response.Body, N: v1.MaxPayload + 1}
	var value json.RawMessage
	decoder := json.NewDecoder(reader)
	if err := decoder.Decode(&value); err != nil || decoder.Decode(new(any)) != io.EOF || reader.N == 0 {
		return failResult(stderr, fmt.Errorf("invalid Studio response (%d)", response.StatusCode))
	}
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusAccepted {
		var failure v1.Failure
		if err := json.Unmarshal(value, &failure); err != nil || failure.Code == "" {
			return failResult(stderr, fmt.Errorf("Studio request failed (%d)", response.StatusCode))
		}
		return failResult(stderr, fmt.Errorf("%s: %s", failure.Code, failure.Message))
	}
	if action == "maps" || action == "presets" {
		var directory map[string]json.RawMessage
		if err := json.Unmarshal(value, &directory); err != nil || len(directory[action]) == 0 {
			return failResult(stderr, errors.New("invalid Live World directory"))
		}
		value = directory[action]
	}
	if action == "verify" {
		var result struct {
			Scenario *struct{ Passed bool }
		}
		if err := json.Unmarshal(value, &result); err != nil || result.Scenario == nil {
			return failResult(stderr, errors.New("invalid Live World verification result"))
		}
		if exit := printJSON(stdout, stderr, value); exit != 0 || result.Scenario.Passed {
			return exit
		}
		return 1
	}
	if action == "inspect" {
		var state struct {
			Session json.RawMessage `json:"session"`
		}
		var current struct{ ID string }
		if json.Unmarshal(value, &state) != nil || json.Unmarshal(state.Session, &current) != nil || id != current.ID {
			return failResult(stderr, v1.ErrNotFound)
		}
		value = state.Session
	}
	return printJSON(stdout, stderr, value)
}
