package distributed_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

func TestMeshProcessesRecoverAfterWorkerRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("starts three processes on local TCP ports")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(root, "deployments", "mesh", "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	configPath := filepath.Join(work, "mesh.json")
	if err := os.WriteFile(configPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := mesh.LoadConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, world := buildServices(t, ctx, root, work)
	addresses := reserveAddresses(t)
	directory := "http://" + addresses[0]
	west := "http://" + addresses[1]
	east := "http://" + addresses[2]
	client := mesh.NewHTTPClient()

	directoryProcess := startService(t, work, "coordinator", coordinator, "-config", configPath, "-listen", addresses[0])
	waitHealthy(t, ctx, "coordinator", client, directory, directoryProcess)
	startWorker := func(name string, node foundation.NodeID, address, endpoint string) *serviceProcess {
		t.Helper()
		process := startService(t, work, name, world, "-mesh", configPath, "-node", string(node),
			"-listen", address, "-advertise", endpoint, "-directory", directory)
		waitHealthy(t, ctx, name, client, endpoint, process)
		return process
	}
	westProcess := startWorker("west", "west", addresses[1], west)
	eastProcess := startWorker("east", "east", addresses[2], east)

	call := func(callCtx context.Context, endpoint, path string, input, output any) error {
		return mesh.Call(callCtx, client, endpoint, path, config.ClientToken, input, output)
	}
	query := func(callCtx context.Context, endpoint string) ([]entity.View, error) {
		var views []entity.View
		err := call(callCtx, endpoint, "/v1/query", config.Bounds, &views)
		return views, err
	}
	waitFor(t, ctx, "both workers ready for cross-node query", func(probeCtx context.Context) error {
		_, err := query(probeCtx, west)
		return err
	})
	if err := mesh.Call(ctx, client, west, "/v1/query", config.Secret, config.Bounds, nil); !httpStatus(err, http.StatusUnauthorized) {
		t.Fatalf("internal credential accepted as client bearer: %v", err)
	}
	spawn := func(endpoint, kind string, position foundation.Vec2, node foundation.NodeID) mesh.Authority {
		t.Helper()
		var authority mesh.Authority
		spec := entity.Spec{Kind: kind, Position: position, Components: map[string]entity.Component{
			"public": {Public: true, Data: []byte("initial")},
			"secret": {Data: []byte("private actor state")},
		}}
		if err := call(ctx, endpoint, "/v1/spawn", spec, &authority); err != nil {
			t.Fatalf("spawn %s through %s: %v", kind, endpoint, err)
		}
		if authority.Entity == 0 || authority.Epoch == 0 || authority.Node != node || authority.Incarnation == "" {
			t.Fatalf("spawn authority = %+v, want node %s with a versioned authority", authority, node)
		}
		return authority
	}
	westEntity := spawn(west, "west-real", foundation.Vec2{X: -8}, "west")
	eastEntity := spawn(east, "east-real", foundation.Vec2{X: 8}, "east")
	if westEntity.Entity == eastEntity.Entity {
		t.Fatal("nodes reused an entity ID")
	}

	checkWorld := func(callCtx context.Context, endpoint string, expected map[foundation.EntityID]foundation.Vec2) error {
		views, err := query(callCtx, endpoint)
		if err != nil {
			return err
		}
		if len(views) != len(expected) {
			return fmt.Errorf("views = %+v, expected IDs and positions %v", views, expected)
		}
		seen := make(map[foundation.EntityID]struct{}, len(views))
		for _, view := range views {
			position, ok := expected[view.ID]
			_, duplicate := seen[view.ID]
			if !ok || duplicate || view.Position != position {
				return fmt.Errorf("unexpected, duplicate, or stale view: %+v", view)
			}
			if _, ok := view.Components["secret"]; ok {
				return fmt.Errorf("private component leaked for entity %d", view.ID)
			}
			seen[view.ID] = struct{}{}
		}
		return nil
	}
	initial := map[foundation.EntityID]foundation.Vec2{
		westEntity.Entity: {X: -8},
		eastEntity.Entity: {X: 8},
	}
	for _, endpoint := range []string{west, east} {
		waitFor(t, ctx, "local and remote views from "+endpoint, func(probeCtx context.Context) error {
			return checkWorld(probeCtx, endpoint, initial)
		})
	}
	move := func(target foundation.EntityID, x float64) entity.Command {
		return entity.Command{Kind: entity.Move, Target: target, Vector: foundation.Vec2{X: x}}
	}
	if err := call(ctx, west, "/v1/apply", move(eastEntity.Entity, 11), nil); err != nil {
		t.Fatalf("route west -> east command: %v", err)
	}
	initial[eastEntity.Entity] = foundation.Vec2{X: 11}
	waitFor(t, ctx, "remote position revision across cache refresh", func(probeCtx context.Context) error {
		return checkWorld(probeCtx, west, initial)
	})

	eastProcess.stop()
	waitFor(t, ctx, "west rejects an incomplete world after east is killed", func(probeCtx context.Context) error {
		views, err := query(probeCtx, west)
		var response *mesh.HTTPError
		if errors.As(err, &response) && response.Status >= 500 {
			return nil
		}
		return fmt.Errorf("incomplete query returned views %v, error %v", views, err)
	})
	eastReplacementProcess := startWorker("east-replacement", "east", addresses[2], east)
	waitFor(t, ctx, "query resync after east replacement", func(probeCtx context.Context) error {
		return checkWorld(probeCtx, west, map[foundation.EntityID]foundation.Vec2{westEntity.Entity: {X: -8}})
	})
	if err := call(ctx, west, "/v1/apply", move(eastEntity.Entity, 12), nil); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("old ID remained routable after restart: %v", err)
	}

	replacement := spawn(east, "east-replacement", foundation.Vec2{X: 10}, "east")
	if replacement.Entity == eastEntity.Entity || replacement.Entity == westEntity.Entity ||
		replacement.Incarnation == eastEntity.Incarnation {
		t.Fatalf("restart reused entity or node incarnation: old=%+v new=%+v", eastEntity, replacement)
	}
	waitFor(t, ctx, "world includes freshly registered replica instead of old entity", func(probeCtx context.Context) error {
		return checkWorld(probeCtx, west, map[foundation.EntityID]foundation.Vec2{
			westEntity.Entity: {X: -8}, replacement.Entity: {X: 10},
		})
	})

	// Simulate a full restart with only the directory's ID high-water mark intact.
	westProcess.stop()
	eastReplacementProcess.stop()
	directoryProcess.stop()
	client.CloseIdleConnections()
	directoryProcess = startService(t, work, "coordinator-replacement", coordinator, "-config", configPath, "-listen", addresses[0])
	waitHealthy(t, ctx, "coordinator replacement", client, directory, directoryProcess)
	startWorker("west-after-directory-restart", "west", addresses[1], west)
	startWorker("east-after-directory-restart", "east", addresses[2], east)
	newest := spawn(east, "post-restart", foundation.Vec2{X: 12}, "east")
	if newest.Entity <= max(westEntity.Entity, eastEntity.Entity, replacement.Entity) {
		t.Fatalf("directory restart reused an issued range: prior=%d,%d,%d newest=%d",
			westEntity.Entity, eastEntity.Entity, replacement.Entity, newest.Entity)
	}
	waitFor(t, ctx, "fresh cross-node view after restarting the cluster", func(probeCtx context.Context) error {
		return checkWorld(probeCtx, west, map[foundation.EntityID]foundation.Vec2{newest.Entity: {X: 12}})
	})
}

func httpStatus(err error, status int) bool {
	var response *mesh.HTTPError
	return errors.As(err, &response) && response.Status == status
}

func waitHealthy(t *testing.T, ctx context.Context, name string, client *http.Client, endpoint string, process *serviceProcess) {
	t.Helper()
	waitFor(t, ctx, name+" health", func(probeCtx context.Context) error {
		select {
		case <-process.done:
			t.Fatalf("%s exited before becoming healthy: %v", name, process.waitErr)
		default:
		}
		return healthy(probeCtx, client, endpoint)
	})
}

func healthy(ctx context.Context, client *http.Client, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/healthz", nil)
	if err != nil {
		return err
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("health status %s", response.Status)
	}
	return nil
}

func waitFor(t *testing.T, ctx context.Context, name string, probe func(context.Context) error) {
	t.Helper()
	deadline, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := probe(deadline); err != nil {
			select {
			case <-deadline.Done():
				t.Fatalf("%s: %v", name, err)
			case <-ticker.C:
			}
		} else {
			return
		}
	}
}

func reserveAddresses(t *testing.T) [3]string {
	t.Helper()
	var addresses [3]string
	for i := range addresses {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		addresses[i] = listener.Addr().String()
	}
	return addresses
}

func buildServices(t *testing.T, ctx context.Context, root, work string) (coordinator, world string) {
	t.Helper()
	bin := filepath.Join(work, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	build := exec.CommandContext(ctx, "go", "build", "-o", bin, "./cmd/coordinatord", "./cmd/worldd")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build mesh processes: %v\n%s", err, output)
	}
	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}
	return filepath.Join(bin, "coordinatord"+suffix), filepath.Join(bin, "worldd"+suffix)
}

type serviceProcess struct {
	command *exec.Cmd
	done    chan struct{}
	waitErr error
}

func startService(t *testing.T, work, name, executable string, args ...string) *serviceProcess {
	t.Helper()
	logPath := filepath.Join(work, name+".log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	command := exec.Command(executable, args...)
	command.Stdout = log
	command.Stderr = log
	process := &serviceProcess{command: command, done: make(chan struct{})}
	if err := command.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	go func() {
		process.waitErr = command.Wait()
		close(process.done)
	}()
	t.Cleanup(func() {
		process.stop()
		if t.Failed() {
			file, err := os.Open(logPath)
			if err != nil {
				return
			}
			defer file.Close()
			raw, _ := io.ReadAll(io.LimitReader(file, 32<<10))
			t.Logf("%s logs:\n%s", name, raw)
		}
	})
	return process
}

func (p *serviceProcess) stop() {
	_ = p.command.Process.Kill()
	<-p.done
}
