package main

import (
	"errors"
	"os"

	v1 "distributed_world_engine/management/v1"
)

func readTopologyApplyFile(path string) (v1.TopologyApplyPlan, error) {
	if path == "" {
		return v1.TopologyApplyPlan{}, errors.New("a topology plan path is required")
	}
	info, err := os.Stat(path)
	if err != nil {
		return v1.TopologyApplyPlan{}, err
	}
	if !info.Mode().IsRegular() {
		return v1.TopologyApplyPlan{}, errors.New("the topology plan must be a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return v1.TopologyApplyPlan{}, err
	}
	defer file.Close()
	return v1.ReadTopologyApplyPlan(file)
}
