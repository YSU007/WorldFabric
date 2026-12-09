package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/scenario"
)

type fixedCoverageRun struct {
	*recoveryRun
	sources [2]string
	space   v1.Space
}

func (r *fixedCoverageRun) execution() scenario.Execution {
	execution := r.recoveryRun.execution()
	execution.Steps = []scenario.Step{
		{ID: "environment", Name: "start the isolated fixed-ownership Mesh", Kind: scenario.Setup, Execute: r.start},
		{ID: "complete", Name: "verify both actual Worker publications", Kind: scenario.AssertionStep,
			Execute: func(ctx context.Context) error { return r.observe(ctx, "complete", false) }},
		{ID: "stop-east", Name: "stop the managed East Worker", Kind: scenario.Command,
			Execute: func(ctx context.Context) error { return r.cluster.east.process.crash(ctx) }},
		{ID: "partial", Name: "verify the surviving count and missing East coverage", Kind: scenario.AssertionStep,
			Execute: func(ctx context.Context) error { return r.observe(ctx, "partial", true) }},
		{ID: "restore-east", Name: "restart East and populate its new Runtime generation", Kind: scenario.Command, Execute: r.restoreEast},
		{ID: "restored", Name: "verify both Workers are covered again", Kind: scenario.AssertionStep,
			Execute: func(ctx context.Context) error { return r.observe(ctx, "restored", false) }},
	}
	return execution
}

func (r *fixedCoverageRun) start(ctx context.Context) error {
	if r.binaries.dir == "" {
		return fmt.Errorf("%w: sandbox binaries", scenario.ErrUnsupported)
	}
	c, err := newCluster(ctx, r.binaries, false)
	if err != nil {
		return err
	}
	r.cluster = c
	c.fixedOwnership = true
	c.config.SpatialTileDepth = 1
	if err := c.writeMeshConfig(); err != nil {
		return err
	}
	if err := c.startServices(ctx); err != nil {
		return err
	}
	r.evidence = &scenario.RuntimeEvidence{WorldID: c.config.World, SpaceID: c.config.Space}
	for i, node := range []*workerNode{&c.west, &c.east} {
		if err := r.discover(ctx, i, node); err != nil {
			return err
		}
		if err := r.spawn(ctx, node, [...]float64{-8, 8}[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *fixedCoverageRun) discover(ctx context.Context, index int, node *workerNode) error {
	caps, err := node.client.Capabilities(ctx)
	if err != nil {
		return err
	}
	c := r.cluster
	if caps.Mode != "mesh" || caps.WorldID != c.config.World || caps.WorkerID != node.id || caps.InstanceID == "" ||
		len(caps.Spaces) != 1 || caps.Spaces[0].ID != c.config.Space || caps.Spaces[0].Bounds != c.config.Bounds {
		return fmt.Errorf("unexpected fixed Worker capability scope for %s", node.id)
	}
	if err := scenario.Supports([]string{v1.WorkerSpatialTilesQuery}, caps.Queries); err != nil {
		return err
	}
	space := caps.Spaces[0]
	if index == 0 {
		r.space = space
	} else if space.TopologyVersion != r.space.TopologyVersion || !slices.Equal(space.Cells, r.space.Cells) {
		return errors.New("fixed Workers disagree on the published Space topology")
	}
	if caps.InstanceID == r.sources[index] {
		return fmt.Errorf("Worker %s did not publish a new incarnation", node.id)
	}
	r.sources[index] = caps.InstanceID
	return nil
}

func (r *fixedCoverageRun) spawn(ctx context.Context, node *workerNode, x float64) error {
	c := r.cluster
	var result mesh.Authority
	spec := entity.Spec{Kind: "coverage-marker", Position: foundation.Vec2{X: x, Y: -8}}
	if err := mesh.Call(ctx, c.http, "http://"+node.gameAddr, "/v1/spawn", c.config.ClientToken, spec, &result); err != nil {
		return err
	}
	if result.Entity == 0 || result.Node != node.id {
		return fmt.Errorf("the marker was not assigned to %s", node.id)
	}
	return nil
}

func (r *fixedCoverageRun) restoreEast(ctx context.Context) error {
	c := r.cluster
	if err := c.startWorker(&c.east); err != nil {
		return err
	}
	if err := c.wait(ctx, c.east.process, func(ctx context.Context) error { return c.checkWorker(ctx, &c.east) }); err != nil {
		return err
	}
	if err := r.discover(ctx, 1, &c.east); err != nil {
		return err
	}
	// The restarted fixed Worker opens an empty Space. Populate its new sample.
	return r.spawn(ctx, &c.east, 8)
}

func (r *fixedCoverageRun) observe(ctx context.Context, phase string, missingEast bool) error {
	c := r.cluster
	query := v1.TileQuery{World: c.config.World, Space: c.config.Space, Level: 1, Width: 2, Height: 2}
	pages := make([]v1.SpatialTilePage, 0, len(r.sources))
	for i, node := range []*workerNode{&c.west, &c.east} {
		scope := query
		scope.Worker = node.id
		source := r.sources[i]
		page, err := node.client.WithInstance(source).SpatialTiles(ctx, scope)
		if i == 1 && missingEast {
			if err == nil || ctx.Err() != nil {
				return fmt.Errorf("expected only the stopped East publication to be unavailable: %v", err)
			}
			continue
		}
		if err != nil {
			return err
		}
		if len(page.Sources) != 1 || page.Sources[0].InstanceID != source || page.Sources[0].WorkerID != node.id ||
			!page.Matches(scope, source) || page.ProjectedCount != 1 {
			return fmt.Errorf("invalid actual publication from %s", node.id)
		}
		pages = append(pages, page)
	}
	sample, err := v1.MergeFixedWorkerTiles(query, c.id, r.space, pages)
	if err != nil {
		return err
	}
	coverage := v1.TileCoverageComplete
	var missing []foundation.NodeID
	east := uint64(1)
	if missingEast {
		coverage, missing, east = v1.TileCoveragePartial, []foundation.NodeID{c.east.id}, 0
	}
	if sample.Coverage != coverage || sample.LogicalCount != 1+east || !slices.Equal(sample.MissingWorkers, missing) ||
		sample.Tiles[0].LogicalCount != 1 || sample.Tiles[1].LogicalCount != east ||
		sample.Tiles[2].LogicalCount != 0 || sample.Tiles[3].LogicalCount != 0 {
		return fmt.Errorf("unexpected %s coverage: %s, count=%d, missing=%v", phase, sample.Coverage, sample.LogicalCount, sample.MissingWorkers)
	}
	r.evidence.Measurements = append(r.evidence.Measurements,
		scenario.Measurement{Name: phase + ".coverage", Value: string(sample.Coverage), Unit: "state", Source: "worker.management"},
		scenario.Measurement{Name: phase + ".logicalCount", Value: strconv.FormatUint(sample.LogicalCount, 10), Unit: "entities", Source: "worker.management"},
	)
	return nil
}
