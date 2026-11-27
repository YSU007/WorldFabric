// Package mesh defines the versioned JSON mesh transport contracts.
package mesh

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

type Assignment struct {
	Cell   foundation.CellID `json:"cell"`
	Node   foundation.NodeID `json:"node"`
	Bounds foundation.Bounds `json:"bounds"`
}

type Member struct {
	Node        foundation.NodeID `json:"node"`
	Cell        foundation.CellID `json:"cell"`
	Endpoint    string            `json:"endpoint"`
	Incarnation string            `json:"incarnation"`
}

type Identity struct {
	Node        foundation.NodeID `json:"node"`
	Incarnation string            `json:"incarnation"`
}

type Authority struct {
	Entity      foundation.EntityID `json:"entity"`
	Node        foundation.NodeID   `json:"node"`
	Cell        foundation.CellID   `json:"cell"`
	Epoch       foundation.Epoch    `json:"epoch"`
	Incarnation string              `json:"incarnation"`
	Endpoint    string              `json:"endpoint"`
}

type Config struct {
	World          foundation.WorldID `json:"world"`
	Space          foundation.SpaceID `json:"space"`
	Bounds         foundation.Bounds  `json:"bounds"`
	Assignments    []Assignment       `json:"assignments"`
	Secret         string             `json:"secret"`
	ClientToken    string             `json:"client_token"`
	ChunkSize      float64            `json:"chunk_size"`
	IndexSize      float64            `json:"index_size"`
	TickInterval   time.Duration      `json:"tick_interval"` // nanoseconds
	EventLimit     int                `json:"event_limit"`
	HistoryLimit   int                `json:"history_limit"`
	CacheLimit     int                `json:"cache_limit"`
	StoreEndpoints []string           `json:"store_endpoints,omitempty"`
	CacheMaxAge    time.Duration      `json:"cache_max_age"` // nanoseconds
}

func LoadConfig(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, MaxBody+1))
	if err != nil {
		return Config{}, err
	}
	if len(data) > MaxBody {
		return Config{}, errors.New("mesh configuration exceeds decoding limits")
	}
	var config Config
	if err := decodeJSON(bytes.NewReader(data), &config); err != nil {
		return Config{}, fmt.Errorf("decode mesh configuration: %w", err)
	}
	if _, err := config.Layout(); err != nil {
		return Config{}, err
	}
	return config, nil
}

func (c Config) Layout() (*partition.Fixed, error) {
	if c.World == "" || c.Space == "" || c.Secret == "" || c.ClientToken == "" || c.Secret == c.ClientToken ||
		!foundation.ValidGridSize(c.ChunkSize) || !foundation.ValidGridSize(c.IndexSize) ||
		c.TickInterval <= 0 || c.EventLimit <= 0 || c.HistoryLimit <= 0 ||
		c.CacheLimit <= 0 || c.CacheMaxAge <= 0 {
		return nil, errors.New("invalid mesh configuration")
	}
	for _, endpoint := range c.StoreEndpoints {
		if !ValidEndpoint(endpoint) {
			return nil, errors.New("invalid authority store endpoint")
		}
	}
	nodes := make(map[foundation.NodeID]struct{}, len(c.Assignments))
	cells := make([]partition.Cell, 0, len(c.Assignments))
	for _, a := range c.Assignments {
		if a.Node == "" {
			return nil, errors.New("empty mesh node ID")
		}
		if _, exists := nodes[a.Node]; exists {
			return nil, fmt.Errorf("repeated node assignment %q", a.Node)
		}
		nodes[a.Node] = struct{}{}
		cells = append(cells, partition.Cell{ID: a.Cell, Bounds: a.Bounds})
	}
	return partition.NewFixed(c.Bounds, cells)
}
