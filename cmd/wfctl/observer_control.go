package main

import (
	"encoding/json"
	"io"
	"os"
	"strconv"
	"strings"

	v1 "distributed_world_engine/management/v1"
)

func readObserverCommand(path, action string) (v1.DebugObserverCommand, error) {
	var command v1.DebugObserverCommand
	if err := decodeObserverCommandFile(path, &command); err != nil {
		return v1.DebugObserverCommand{}, err
	}
	if command.Action != action {
		return v1.DebugObserverCommand{}, v1.ErrBadQuery
	}
	return command, command.Validate()
}

func readPlayerObserverCommand(path, action string) (v1.PlayerObserverCommand, error) {
	var command v1.PlayerObserverCommand
	if err := decodeObserverCommandFile(path, &command); err != nil {
		return v1.PlayerObserverCommand{}, err
	}
	if command.Action != action {
		return v1.PlayerObserverCommand{}, v1.ErrBadQuery
	}
	return command, command.Validate()
}

func decodeObserverCommandFile(path string, command any) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > v1.MaxControlRequestSize {
		return v1.ErrBadQuery
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	reader := &io.LimitedReader{R: file, N: v1.MaxControlRequestSize + 1}
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(command); err != nil || decoder.Decode(new(any)) != io.EOF || reader.N == 0 {
		return v1.ErrBadQuery
	}
	return nil
}

func playerObserverMutation(subcommand string) string {
	switch subcommand {
	case "configure-player":
		return v1.ObserverConfigure
	case "reset-player":
		return v1.ObserverReset
	default:
		return ""
	}
}

func observerMutation(action string) bool {
	switch action {
	case v1.ObserverCreate, v1.ObserverConfigure, v1.ObserverReset, v1.ObserverResync, v1.ObserverRemove:
		return true
	default:
		return false
	}
}

func observerComparisonIDs(raw string) ([]uint64, error) {
	if len(raw) > v1.MaxDebugObserverComparison*21 {
		return nil, v1.ErrBadQuery
	}
	parts := strings.Split(raw, ",")
	ids := make([]uint64, 0, len(parts))
	for _, part := range parts {
		id, err := strconv.ParseUint(part, 10, 64)
		if err != nil || strconv.FormatUint(id, 10) != part {
			return nil, v1.ErrBadQuery
		}
		ids = append(ids, id)
	}
	query := v1.DebugObserverQuery{Compare: ids}
	return ids, query.Validate()
}
