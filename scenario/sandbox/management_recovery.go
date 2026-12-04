package sandbox

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/runtimeevents"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario"
)

type ManagementRecoveryReport struct {
	Entity              foundation.EntityID `json:"entityId,string"`
	PreviousInstance    string              `json:"previousInstance"`
	CurrentInstance     string              `json:"currentInstance,omitempty"`
	PreviousGeneration  string              `json:"previousGeneration"`
	CurrentGeneration   string              `json:"currentGeneration,omitempty"`
	WatchInterrupted    bool                `json:"watchInterrupted,omitempty"`
	SnapshotUnavailable bool                `json:"snapshotUnavailable,omitempty"`
	Gap                 []string            `json:"gap,omitempty"`
	SnapshotAt          *time.Time          `json:"snapshotAt,omitempty"`
}

func (r ManagementRecoveryReport) measurements() []scenario.Measurement {
	if r.CurrentGeneration == "" || r.CurrentInstance == "" {
		return nil
	}
	return []scenario.Measurement{
		{Name: "management.event_generation.before", Value: r.PreviousGeneration, Unit: "id", Source: "sandbox.management"},
		{Name: "management.event_generation.resumed", Value: r.CurrentGeneration, Unit: "id", Source: "sandbox.management"},
		{Name: "management.snapshot_instance.before", Value: r.PreviousInstance, Unit: "id", Source: "sandbox.management"},
		{Name: "management.snapshot_instance.resumed", Value: r.CurrentInstance, Unit: "id", Source: "sandbox.management"},
	}
}

// crashWithObservation checks that a real subscribed stream is active before
// applying the fault, then witnesses the transport failure on that stream.
func (r *recoveryRun) crashWithObservation(ctx context.Context) error {
	c := r.cluster
	baseline, err := c.west.client.Snapshot(ctx, r.snapshotQuery())
	if err != nil {
		return err
	}
	if baseline.InstanceID != r.caps.InstanceID || !r.matchesSnapshot(baseline, r.result.BeforeEpoch) {
		return errors.New("initial Management Snapshot does not contain the authoritative entity")
	}
	transport := c.transport.Clone()
	defer transport.CloseIdleConnections()
	client, err := v1.NewClient("http://"+c.west.managementAddr,
		&http.Client{Transport: transport, CheckRedirect: c.http.CheckRedirect})
	if err != nil {
		return err
	}
	watchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	query := r.query(runtimeevents.Recovered)
	query.After = r.cursor
	pages, done := make(chan v1.EventPage, 1), make(chan error, 1)
	go func() {
		done <- client.WatchEvents(watchCtx, query, func(page v1.EventPage) error {
			select {
			case pages <- page:
			default:
			}
			return nil
		})
	}()
	var page v1.EventPage
	select {
	case page = <-pages:
	case err := <-done:
		return err
	case <-watchCtx.Done():
		return watchCtx.Err()
	}
	if page.Next.Generation != r.cursor.Generation || len(page.Gap) != 0 {
		return errors.New("could not establish an uninterrupted original event stream")
	}
	r.cursor = page.Next
	select {
	case err := <-done:
		return err
	default:
	}
	r.result.ManagementRecovery = &ManagementRecoveryReport{Entity: r.entity, PreviousInstance: baseline.InstanceID,
		PreviousGeneration: page.Next.Generation}
	r.snapshotBeforeAt = baseline.SampledAt
	if err := r.crash(ctx); err != nil {
		return err
	}
	select {
	case err := <-done:
		if !errors.Is(err, io.EOF) && !errors.Is(err, v1.ErrUnavailable) {
			return err
		}
	case <-watchCtx.Done():
		return watchCtx.Err()
	}
	r.result.ManagementRecovery.WatchInterrupted = true
	return nil
}

func (r *recoveryRun) snapshotQuery() v1.Query {
	c := r.cluster
	return v1.Query{World: c.config.World, Space: c.config.Space, Bounds: c.config.Bounds, Kind: "chaos-checkpoint", Limit: 8}
}

func (r *recoveryRun) matchesSnapshot(snapshot v1.Snapshot, epoch foundation.Epoch) bool {
	if len(snapshot.Entities) != 1 || snapshot.Next != 0 {
		return false
	}
	current := snapshot.Entities[0]
	return current.ID == r.entity && current.AuthorityWorker == r.cluster.west.id && current.Epoch == epoch &&
		current.Position.X == -6
}

func (r *recoveryRun) verifyManagementResync(ctx context.Context, generation string, gap []string) error {
	current, err := r.cluster.west.client.Snapshot(ctx, r.snapshotQuery())
	if err != nil {
		return err
	}
	result := r.result.ManagementRecovery
	if result == nil || !result.WatchInterrupted || !result.SnapshotUnavailable ||
		current.InstanceID == result.PreviousInstance || !current.SampledAt.After(r.snapshotBeforeAt) ||
		!r.matchesSnapshot(current, r.result.AfterEpoch) {
		return errors.New("fresh Management Snapshot disagrees with the recovered Runtime")
	}
	result.CurrentInstance, result.CurrentGeneration = current.InstanceID, generation
	result.Gap, result.SnapshotAt = slices.Clone(gap), &current.SampledAt
	return nil
}

// observeFirst receives one actual bounded Management stream page and closes
// the request before the caller proceeds.
func observeFirst(ctx context.Context, client *v1.Client, query v1.EventQuery) (v1.EventPage, error) {
	complete := errors.New("captured first event page")
	var result v1.EventPage
	err := client.WatchEvents(ctx, query, func(page v1.EventPage) error {
		result = page
		return complete
	})
	if !errors.Is(err, complete) {
		return v1.EventPage{}, err
	}
	return result, nil
}
