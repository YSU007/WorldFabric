package distributed_test

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	v1 "distributed_world_engine/management/v1"
)

func TestWorkerNativeEventWatchSeesActualGracefulStop(t *testing.T) {
	cluster := startAuthorityCluster(t)
	address := authorityAddresses(t, 1)[0]
	cluster.westProcess.stop()
	cluster.westProcess = cluster.startWorkerAtStore("management-lifecycle-west", "west", cluster.store,
		"-management-listen", address)
	client, err := v1.NewClient("http://"+address, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(cluster.ctx)
	if err != nil {
		t.Fatal(err)
	}
	query := v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space, Worker: "west"}
	watch, cancel := context.WithTimeout(cluster.ctx, 12*time.Second)
	defer cancel()
	started := make(chan v1.Event, 1)
	stopped := make(chan v1.Event, 1)
	exited := make(chan error, 1)
	observedTerminal := errors.New("observed terminal Worker event")
	go func() {
		exited <- client.WithInstance(caps.InstanceID).WatchEvents(watch, query, func(page v1.EventPage) error {
			for _, event := range page.Events {
				switch event.Type {
				case "worker.started":
					started <- event
				case "worker.stopped":
					stopped <- event
					return observedTerminal
				}
			}
			return nil
		})
	}()
	var begin v1.Event
	select {
	case begin = <-started:
	case err := <-exited:
		t.Fatalf("watch ended before the Worker start event: %v", err)
	case <-watch.Done():
		t.Fatal("did not receive the real Worker start within the fixture timeout")
	}
	if err := cluster.westProcess.command.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if !errors.Is(err, observedTerminal) {
			t.Fatalf("watch ended before the graceful Worker stop event: %v", err)
		}
	case <-watch.Done():
		t.Fatal("did not receive the real Worker stop within the fixture timeout")
	}
	end := <-stopped
	payload, ok := end.Payload.(map[string]any)
	if !ok || payload["reason"] != "shutdown" || end.WorkerID != "west" || end.EventOrigin != v1.NativeRuntimeEvent ||
		end.SourceGeneration != caps.InstanceID || begin.SourceGeneration != end.SourceGeneration ||
		begin.Sequence >= end.Sequence || end.Timestamp.Before(begin.Timestamp) {
		t.Fatalf("Worker start or stop has incorrect lifecycle identity: start=%+v stop=%+v", begin, end)
	}
	select {
	case <-cluster.westProcess.done:
		if cluster.westProcess.waitErr != nil {
			t.Fatalf("Worker signal did not close the real process normally: %v", cluster.westProcess.waitErr)
		}
	case <-watch.Done():
		t.Fatal("Worker process did not exit within the fixture timeout")
	}
	t.Logf("actual Worker observed native start %d and graceful shutdown %d in the same generation",
		begin.Sequence, end.Sequence)

	cluster.westProcess = cluster.startWorkerAtStore("management-lifecycle-west-replacement", "west", cluster.store,
		"-management-listen", address)
	replacement, err := client.Capabilities(cluster.ctx)
	if err != nil || replacement.InstanceID == caps.InstanceID || replacement.WorkerID != caps.WorkerID ||
		replacement.WorldID != caps.WorldID {
		t.Fatalf("replacement Worker did not preserve scope with a new generation: %+v %v", replacement, err)
	}
	old := client.WithInstance(caps.InstanceID)
	if _, err := old.Diagnostics(cluster.ctx, query.World, query.Space); !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("stale Management pin inspected a replacement Worker: %v", err)
	}
	if err := old.WatchEvents(cluster.ctx, query, func(v1.EventPage) error {
		return errors.New("accepted replacement Worker data")
	}); !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("stale Management pin watched a replacement Worker: %v", err)
	}
	fresh := client.WithInstance(replacement.InstanceID)
	page, err := fresh.Events(cluster.ctx, query)
	if err != nil || page.Next.Generation != replacement.InstanceID {
		t.Fatalf("fresh event query omitted the current Worker generation: %+v %v", page, err)
	}
}
