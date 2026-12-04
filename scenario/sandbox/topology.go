package sandbox

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

type TopologySample struct {
	Phase            string            `json:"phase"`
	SampledAt        time.Time         `json:"sampledAt"`
	Nodes            []v1.TopologyNode `json:"nodes"`
	ConfiguredLinks  []v1.TopologyLink `json:"configuredLinks"`
	AssignmentSource string            `json:"assignmentSource"`
	TopologyVersion  uint64            `json:"topologyVersion,string,omitempty"`
	Cells            []v1.Cell         `json:"cells,omitempty"`
}

type topologyCheckpoints struct {
	baseline, fault, recovery string
}

func (r *recoveryRun) withTopology(id string, execution scenario.Execution) scenario.Execution {
	var checkpoints topologyCheckpoints
	switch id {
	case WorkerRecovery:
		checkpoints = topologyCheckpoints{"schedule-timer", "outage", "recover"}
	case StandbyTakeover:
		checkpoints = topologyCheckpoints{"standby", "outage", "recover"}
	case StorageRecovery:
		checkpoints = topologyCheckpoints{"checkpoint", "storage-outage", "storage-restored"}
	case MigrationFailure:
		checkpoints = topologyCheckpoints{"checkpoint", "source-failure", "verify-retry"}
	case LinkRecovery:
		checkpoints = topologyCheckpoints{"delay", "interrupt", "restore"}
	case GatewayRecovery:
		checkpoints = topologyCheckpoints{"standby", "gateway-outage", "gateway-reconnect"}
	}
	for i := range execution.Steps {
		step := &execution.Steps[i]
		var phase string
		switch step.ID {
		case checkpoints.baseline:
			phase = "baseline"
		case checkpoints.fault:
			phase = "fault"
		case checkpoints.recovery:
			phase = "recovery"
		default:
			continue
		}
		execute := step.Execute
		step.Execute = func(ctx context.Context) error {
			if err := execute(ctx); err != nil {
				return err
			}
			r.result.Topology = append(r.result.Topology, r.cluster.sampleTopology(ctx, phase))
			return nil
		}
	}
	return execution
}

func (c *cluster) sampleTopology(ctx context.Context, phase string) TopologySample {
	workers := []*workerNode{&c.west, &c.east}
	if c.spare.process != nil {
		workers = append(workers, &c.spare)
	}
	probe, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	reports := make([]v1.TopologyReport, len(workers))
	var probes sync.WaitGroup
	type componentProbe struct {
		process  *process
		id       foundation.NodeID
		role     string
		responds func(context.Context) error
	}
	base := []componentProbe{
		{c.directory, "directory", "coordinator", func(ctx context.Context) error {
			return c.checkStatus(ctx, "http://"+c.directoryAddr+"/healthz")
		}},
		{c.storage, "storage", "storage", func(ctx context.Context) error {
			return c.checkStorage(ctx, "studio-"+c.id, "http://"+c.peerAddr)
		}},
	}
	if c.gateway != nil {
		base = append(base, componentProbe{c.gateway, "gateway", "gateway", func(ctx context.Context) error {
			return c.checkStatus(ctx, "http://"+c.gatewayAddr+"/healthz")
		}})
	}
	nodes := make([]v1.TopologyNode, len(base)+len(workers))
	for i, component := range base {
		probes.Add(1)
		go func() {
			defer probes.Done()
			node := ownedTopologyNode(component.process, component.id, component.role)
			if node.Connection == "unknown" && component.responds(probe) == nil {
				node.Connection = "responding"
			}
			nodes[i] = node
		}()
	}
	links := make([]v1.TopologyLink, 0, len(workers)*2+1)
	for i, worker := range workers {
		probes.Add(1)
		go func() {
			defer probes.Done()
			node := ownedTopologyNode(worker.process, worker.id, "")
			if node.Connection == "unknown" {
				report, err := worker.client.Topology(probe, c.config.World, c.config.Space)
				if err == nil && report.Nodes[0].ID == worker.id {
					nodes[i+len(base)], reports[i] = report.Nodes[0], report
					return
				}
			}
			nodes[i+len(base)] = node
		}()
		links = append(links, v1.TopologyLink{From: worker.id, To: "directory", Kind: "worker.directory"},
			v1.TopologyLink{From: worker.id, To: "storage", Kind: "worker.persistence"})
	}
	if c.gateway != nil {
		links = append(links, v1.TopologyLink{From: "gateway", To: c.west.id, Kind: "gateway.ingress"},
			v1.TopologyLink{From: "gateway", To: c.east.id, Kind: "gateway.ingress"})
	}
	if c.ready != nil {
		links = append(links, v1.TopologyLink{From: c.west.id, To: c.east.id, Kind: "worker.managed_relay"})
	}
	probes.Wait()
	sample := TopologySample{Phase: phase, SampledAt: time.Now().UTC(), Nodes: nodes, ConfiguredLinks: links,
		AssignmentSource: "unavailable"}
	for _, report := range reports {
		if report.AssignmentSource != "durable" || report.Partial {
			continue
		}
		slices.SortFunc(report.Cells, func(first, second v1.Cell) int {
			return strings.Compare(string(first.ID), string(second.ID))
		})
		if sample.AssignmentSource == "unavailable" {
			sample.AssignmentSource = "durable"
			sample.Cells, sample.TopologyVersion = report.Cells, report.TopologyVersion
			continue
		}
		if sample.TopologyVersion != report.TopologyVersion || !slices.Equal(sample.Cells, report.Cells) {
			sample.AssignmentSource, sample.Cells, sample.TopologyVersion = "divergent", nil, 0
			break
		}
	}
	return sample
}

func ownedTopologyNode(p *process, id foundation.NodeID, role string) v1.TopologyNode {
	now := time.Now().UTC()
	node := v1.TopologyNode{ID: id, Role: role, Connection: "unknown", SampledAt: &now}
	if p != nil {
		select {
		case <-p.done:
			node.Connection = "stopped"
		default:
		}
	}
	return node
}
