package distributed_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestStudioBrowserResumesAfterWorkerRestart(t *testing.T) {
	if os.Getenv("WF_STUDIO_WORKER_RECOVERY") != "1" {
		t.Skip("run make studio-worker-recovery-e2e to start the browser and managed cluster")
	}
	c := startAuthorityCluster(t)
	addresses := authorityAddresses(t, 5)
	startDirectory := func(name string) *serviceProcess {
		return c.startCoordinator(name, "-management-listen", addresses[4])
	}
	c.dirProcess.stop()
	c.dirProcess = startDirectory("browser-managed-coordinator")
	gatewayBin := buildGateway(t, c)
	startGateway := func(name string) *serviceProcess {
		proc := startService(t, c.work, name, gatewayBin, "-mesh", c.configPath, "-worlds", c.west+","+c.east,
			"-listen", addresses[2], "-management-listen", addresses[3], "-join-token", "studio-browser-recovery-managed-local")
		waitHealthy(t, c.ctx, name, c.client, "http://"+addresses[2], proc)
		return proc
	}
	gatewayProc := startGateway("browser-managed-gateway")
	c.westProcess.stop()
	c.eastProcess.stop()
	startWest := func(name string) *serviceProcess {
		return c.startWorkerAtStore(name, "west", c.store, "-management-listen", addresses[0], "-management-traces")
	}
	c.eastProcess = c.startWorkerAtStore("browser-recovery-east", "east", c.store, "-management-listen", addresses[1], "-management-traces")
	c.westProcess = startWest("browser-recovery-west")
	// East applies the actual Ready RPC. Withhold its response until the
	// source HTTP child's deadline expires, so the trace shows the true
	// transport outcome separately from the committed handoff.
	heldReady := &readyGate{reached: make(chan struct{}), release: make(chan struct{})}
	c.eastProxy.holdNextReady.Store(heldReady)
	root, studio := startStudioBrowserWorkspaceWithOptions(c, addresses[:2],
		"-gateway-management", "http://"+addresses[3], "-coordinator-management", "http://"+addresses[4])

	logPath := filepath.Join(c.work, "browser-recovery.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	web := filepath.Join(root, "web/studio")
	browser := exec.CommandContext(ctx, "node", filepath.Join(web, "node_modules/@playwright/test/cli.js"), "test", "--reporter=line")
	browser.Dir = web
	browser.Env = append(os.Environ(), "WF_STUDIO_WORKER_RECOVERY_ORIGIN="+studio, "WF_STUDIO_WORKER_RECOVERY_WEST="+c.west,
		"WF_STUDIO_WORKER_RECOVERY_EAST="+c.east,
		"WF_STUDIO_WORKER_RECOVERY_FIXTURE="+c.work, "WF_STUDIO_WORKER_RECOVERY_CLIENT_TOKEN="+c.config.ClientToken)
	browser.Stdout, browser.Stderr = log, log
	if err := browser.Start(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan struct{})
	var browserResult error
	go func() {
		browserResult = browser.Wait()
		close(finished)
	}()
	defer func() { cancel(); <-finished }()
	report := func(err error) {
		t.Helper()
		output, _ := os.ReadFile(logPath)
		if err != nil {
			t.Fatalf("real Chromium worker recovery: %v\n%s", err, output)
		}
		t.Logf("real Chromium worker recovery: %s", output)
	}
	waitForBrowser := func(name string) {
		t.Helper()
		waitForWithin(t, ctx, "Chromium milestone "+name, 30*time.Second, func(context.Context) error {
			select {
			case <-finished:
				report(browserResult)
				t.Fatalf("Chromium exited before milestone %s", name)
			default:
			}
			_, err := os.Stat(filepath.Join(c.work, name))
			return err
		})
	}

	waitForBrowser("cursor-seeded")
	select {
	case <-heldReady.reached:
	default:
		t.Fatal("expected the proxy to hold the actual Ready response")
	}
	c.westProcess.stop()
	waitForBrowser("outage-observed")
	c.westProcess = startWest("browser-recovery-west-restarted")
	waitForBrowser("dependents-ready")
	gatewayProc.stop()
	c.dirProcess.stop()
	waitForBrowser("dependents-down")
	c.dirProcess = startDirectory("browser-managed-coordinator-restarted")
	startGateway("browser-managed-gateway-restarted")
	select {
	case <-finished:
		report(browserResult)
	case <-ctx.Done():
		report(ctx.Err())
	}
}

func startStudioBrowserWorkspace(c *authorityCluster, endpoints ...string) (root, studioOrigin string) {
	c.t.Helper()
	return startStudioBrowserWorkspaceWithOptions(c, endpoints)
}

func startStudioBrowserWorkspaceWithOptions(c *authorityCluster, endpoints []string, extra ...string) (root, studioOrigin string) {
	t := c.t
	t.Helper()
	address := authorityAddresses(t, 1)[0]
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	studio := "http://" + address
	args := []string{"-listen", address, "-assets", filepath.Join(root, "web/studio/dist")}
	for _, endpoint := range endpoints {
		args = append(args, "-runtime", "http://"+endpoint)
	}
	startService(t, c.work, "attached-studio-browser", filepath.Join(root, "web/studio/.build/studiod"), append(args, extra...)...)
	waitForStudioCapabilities(t, c.ctx, c.client, studio)
	return root, studio
}

func waitForStudioCapabilities(t *testing.T, ctx context.Context, client *http.Client, studio string) {
	t.Helper()
	waitFor(t, ctx, "Studio readiness", func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, studio+"/studio/v1/capabilities", nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("Studio capabilities returned %s", resp.Status)
		}
		return nil
	})
}
