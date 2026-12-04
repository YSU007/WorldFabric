package sandbox

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/scenario"
)

type storageRun struct {
	*recoveryRun
	deferred mesh.CommandRequest
}

func (r *storageRun) execution() scenario.Execution {
	execution := r.recoveryRun.execution()
	execution.Steps = []scenario.Step{
		{ID: "environment", Name: "start isolated etcd, Coordinator and Workers", Kind: scenario.Setup, Execute: r.start},
		{ID: "checkpoint", Name: "commit entity state and establish storage identity", Kind: scenario.Command, Execute: r.prepare},
		{ID: "stop-storage", Name: "crash the managed etcd process", Kind: scenario.Command, Execute: r.stopStorage},
		{ID: "storage-outage", Name: "observe storage unavailability and reject a fresh write", Kind: scenario.AssertionStep, Execute: r.checkUnavailable},
		{ID: "storage-restart", Name: "restart the same isolated etcd member", Kind: scenario.Command, Execute: r.restartStorage},
		{ID: "storage-restored", Name: "verify the durable state and retry the previously rejected write", Kind: scenario.AssertionStep, Execute: r.checkRestored},
	}
	return execution
}

func (r *storageRun) prepare(ctx context.Context) error {
	if err := r.checkpoint(ctx); err != nil {
		return err
	}
	c := r.cluster
	out, err := c.west.client.Storage(ctx, c.config.World, c.config.Space)
	if err != nil {
		return err
	}
	if !storageResponding(out, r.caps.InstanceID) {
		return errors.New("could not confirm the single managed storage member")
	}
	r.result.StorageBefore = &out
	r.deferred = mesh.CommandRequest{ID: "chaos-storage-write", Command: entity.Command{
		Target: r.entity, Kind: entity.Move, Vector: foundation.Vec2{X: -5},
	}}
	return nil
}

func (r *storageRun) stopStorage(ctx context.Context) error {
	if err := r.cluster.storage.crash(ctx); err != nil {
		return err
	}
	r.stopped = time.Now()
	stopped := r.stopped.UTC()
	r.result.StoppedAt = &stopped
	return nil
}

func (r *storageRun) checkUnavailable(ctx context.Context) error {
	c := r.cluster
	if err := c.wait(ctx, c.west.process, func(probe context.Context) error {
		out, err := c.west.client.Storage(probe, c.config.World, c.config.Space)
		if err != nil {
			return err
		}
		if !out.Partial || len(out.Endpoints) != 1 || out.Endpoints[0].Connection != "unavailable" ||
			out.InstanceID != r.caps.InstanceID || !out.SampledAt.After(r.result.StorageBefore.SampledAt) {
			return errors.New("Worker has not observed the isolated storage outage")
		}
		r.result.StorageDuring = &out
		return nil
	}); err != nil {
		return err
	}
	now := time.Now()
	r.result.DetectionNS = uint64(now.Sub(r.stopped))
	detected := now.UTC()
	r.result.DetectedAt = &detected
	var httpError *mesh.HTTPError
	err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v2/command", c.config.ClientToken, r.deferred, nil)
	if !errors.As(err, &httpError) || httpError.Status != http.StatusServiceUnavailable {
		return errors.New("the Worker did not report unavailability for a new write during the storage outage")
	}
	query := r.query(runtimeevents.CommandAccepted)
	query.CommandID = r.deferred.ID
	window, err := c.west.client.Events(ctx, query)
	if err != nil {
		return err
	}
	if len(window.Events) != 1 || window.Events[0].TraceID == "" {
		return errors.New("storage fault command did not retain its native intake trace")
	}
	event := window.Events[0]
	return c.wait(ctx, c.west.process, func(probe context.Context) error {
		trace, err := c.west.client.Trace(probe, v1.TraceQuery{World: c.config.World, Space: c.config.Space, TraceID: event.TraceID})
		if err != nil {
			return err
		}
		failedStorage := slices.ContainsFunc(trace.Spans, func(span v1.TraceSpan) bool {
			return strings.HasPrefix(span.Name, "storage.etcd.") && span.Error && span.EntityID == r.entity
		})
		if !failedStorage {
			return errors.New("no real failed storage span for the original command")
		}
		r.result.FailureTrace = &trace
		return nil
	})
}

func (r *storageRun) restartStorage(ctx context.Context) error {
	return r.cluster.startStorage(ctx)
}

func (r *storageRun) checkRestored(ctx context.Context) error {
	c := r.cluster
	err := c.wait(ctx, c.storage, func(probe context.Context) error {
		storage, err := c.west.client.Storage(probe, c.config.World, c.config.Space)
		if err != nil {
			return err
		}
		expected := r.result.StorageBefore.Endpoints[0]
		if !storageResponding(storage, r.caps.InstanceID) || storage.Endpoints[0].ClusterID != expected.ClusterID ||
			storage.Endpoints[0].MemberID != expected.MemberID || !storage.SampledAt.After(r.result.StorageDuring.SampledAt) {
			return errors.New("Worker has not confirmed the same storage member after recovery")
		}
		r.result.StorageAfter = &storage
		return nil
	})
	if err != nil {
		return err
	}
	before, err := c.west.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil {
		return err
	}
	baseline, err := c.west.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, r.command.ID)
	if err != nil {
		return err
	}
	if !baseline.SameOutcome(r.receipt) || before.Position.X != -6 || before.Epoch != r.result.BeforeEpoch || before.Version != r.receipt.Version {
		return errors.New("the previously acknowledged state changed while storage was unavailable")
	}
	uncommitted, err := c.west.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, r.deferred.ID)
	if err != nil {
		return err
	}
	if uncommitted.Found {
		return errors.New("the unavailable write unexpectedly persisted a receipt")
	}
	query := r.query(runtimeevents.CommandCommitted)
	query.CommandID, query.After = r.deferred.ID, r.cursor
	window, err := c.west.client.Events(ctx, query)
	if err != nil {
		return err
	}
	if window.More || len(window.Events) != 0 || window.Next.Generation != r.cursor.Generation {
		return errors.New("storage failure did not leave an uncommitted operation in the same Worker generation")
	}
	r.result.ObservedGaps = window.Gap
	query.After = window.Next
	if err := mesh.Call(ctx, c.http, "http://"+c.west.gameAddr, "/v2/command", c.config.ClientToken, r.deferred, nil); err != nil {
		return err
	}
	after, err := c.west.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil {
		return err
	}
	committed, err := c.west.client.Receipt(ctx, c.config.World, c.config.Space, r.entity, r.deferred.ID)
	if err != nil {
		return err
	}
	if !committed.Found || committed.Revision <= baseline.Revision || after.Position.X != -5 ||
		after.Epoch != before.Epoch || after.Version != before.Version+1 || committed.Version != after.Version {
		return errors.New("retried write did not produce a single acknowledged state update")
	}
	r.result.AfterEpoch = after.Epoch
	now := time.Now()
	r.result.OutageNS = uint64(now.Sub(r.stopped))
	recovered := now.UTC()
	r.result.RecoveredAt = &recovered
	page, err := c.west.client.Events(ctx, query)
	if err != nil {
		return err
	}
	if len(page.Gap) != 0 || page.More || len(page.Events) != 1 || page.Events[0].EventOrigin != v1.NativeRuntimeEvent ||
		page.Events[0].StateVersion != after.Version {
		return errors.New("missing native commit for the first successful retry")
	}
	r.evidence.Events = page.Events
	return nil
}

func storageResponding(storage v1.StorageReport, instance string) bool {
	return !storage.Partial && !storage.Divergent && storage.InstanceID == instance && len(storage.Endpoints) == 1 &&
		storage.Endpoints[0].Connection == "responding"
}
