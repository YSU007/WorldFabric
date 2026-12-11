package distributed_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

func TestDurableHandoffAndTimer(t *testing.T) {
	cluster := startAuthorityCluster(t)
	initial := cluster.spawn(cluster.west, "traveler", -8)
	spawnedView := cluster.awaitView(cluster.west, authorityRegion(-8), initial.Entity, -8, "", "")
	firesAt := time.Now().UTC().Add(3 * time.Second)
	timer := mesh.TimerRequest{
		ID: "arrival-timer", At: firesAt,
		Command: entity.Command{Target: initial.Entity, Kind: entity.SetComponent, Key: "arrival",
			Component: entity.Component{Public: true, Data: []byte("reached")}},
	}
	if err := cluster.call(cluster.ctx, cluster.west, "/v2/timer", timer, nil); err != nil {
		t.Fatalf("schedule timer before handoff: %v", err)
	}

	move := moveRequest("concurrent-handoff", initial.Entity, 8)
	type result struct {
		authority mesh.Authority
		err       error
	}
	start := make(chan struct{})
	results := make(chan result, 8)
	for i := range cap(results) {
		go func() {
			<-start
			endpoint := []string{cluster.west, cluster.east}[i%2]
			authority, err := cluster.command(cluster.ctx, endpoint, move)
			results <- result{authority: authority, err: err}
		}()
	}
	close(start)
	for range cap(results) {
		outcome := <-results
		if outcome.err != nil {
			var response *mesh.HTTPError
			if !errors.As(outcome.err, &response) || (response.Status != http.StatusConflict && response.Status < 500) {
				t.Fatalf("unexpected concurrent handoff error: %v", outcome.err)
			}
			continue
		}
		requireAuthority(t, outcome.authority, initial.Entity, "east", initial.Epoch+1)
	}
	committed := cluster.awaitCommand(cluster.east, move)
	requireAuthority(t, committed, initial.Entity, "east", initial.Epoch+1)
	if !time.Now().Before(firesAt) {
		t.Fatal("timer deadline passed before handoff was verified")
	}
	cluster.westProcess.stop()
	if _, err := cluster.command(cluster.ctx, cluster.east, moveRequest(move.ID, initial.Entity, 9)); !httpStatus(err, http.StatusConflict) {
		t.Fatalf("different payload with existing command ID should conflict: %v", err)
	}
	arrived := cluster.awaitView(cluster.east, authorityRegion(8), initial.Entity, 8, "arrival", "reached")
	if arrived.Version != spawnedView.Version+2 {
		t.Fatalf("public state advanced by %d versions, expected one move and one timer", arrived.Version-spawnedView.Version)
	}
	cluster.westProcess = cluster.startWorker("west-after-timer", "west")

	for _, endpoint := range []string{cluster.west, cluster.east} {
		cluster.awaitView(endpoint, cluster.config.Bounds, initial.Entity, 8, "arrival", "reached")
	}
	returned := cluster.awaitCommand(cluster.east, moveRequest("return-handoff", initial.Entity, -8))
	requireAuthority(t, returned, initial.Entity, "west", committed.Epoch+1)
	cluster.awaitView(cluster.east, cluster.config.Bounds, initial.Entity, -8, "arrival", "reached")
}

func TestDurableHandoffFaults(t *testing.T) {
	cluster := startAuthorityCluster(t)
	initial := cluster.spawn(cluster.west, "fault-test", -8)

	cluster.eastProxy.rejectReady.Store(true)
	blocked := moveRequest("ready-blocked", initial.Entity, 8)
	if _, err := cluster.command(cluster.ctx, cluster.west, blocked); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("migration unexpectedly completed when Ready was blocked: %v", err)
	}
	if cluster.eastProxy.rejected.Load() == 0 {
		t.Fatal("Ready did not traverse the fault proxy")
	}
	cluster.awaitView(cluster.west, cluster.config.Bounds, initial.Entity, -8, "", "")
	unchanged := cluster.awaitCommand(cluster.west, moveRequest("check-origin-fence", initial.Entity, -8))
	requireAuthority(t, unchanged, initial.Entity, "west", initial.Epoch)
	cluster.eastProxy.rejectReady.Store(false)

	cluster.eastProxy.dropNextReady.Store(true)
	dropped := moveRequest("ready-ack-dropped", initial.Entity, 8)
	outcome, err := cluster.command(cluster.ctx, cluster.west, dropped)
	if err == nil {
		requireAuthority(t, outcome, initial.Entity, "east", initial.Epoch+1)
	}
	if cluster.eastProxy.dropped.Load() != 1 {
		t.Fatalf("expected one successful Ready response to be dropped, observed %d", cluster.eastProxy.dropped.Load())
	}
	// Observe the replicated commit before replaying the external request.
	cluster.awaitView(cluster.east, authorityRegion(8), initial.Entity, 8, "", "")
	migrated := cluster.awaitCommand(cluster.east, dropped)
	requireAuthority(t, migrated, initial.Entity, "east", initial.Epoch+1)

	cluster.eastProcess.stop()
	staleWrite := mesh.CommandRequest{ID: "fenced-write", Command: entity.Command{
		Target: initial.Entity, Kind: entity.SetComponent, Key: "fenced",
		Component: entity.Component{Public: true, Data: []byte("unexpected")},
	}}
	if _, err := cluster.command(cluster.ctx, cluster.west, staleWrite); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("write with unreachable authority = %v, expected a retryable failure", err)
	}
	cluster.eastProcess = cluster.startWorker("east-recovery", "east")
	view := cluster.awaitView(cluster.west, cluster.config.Bounds, initial.Entity, 8, "", "")
	if _, exists := view.Components["fenced"]; exists {
		t.Fatalf("failed command was applied by stale authority: %+v", view)
	}
	recovered := cluster.awaitCommand(cluster.west, moveRequest("check-recovered-fence", initial.Entity, 8))
	requireAuthority(t, recovered, initial.Entity, "east", migrated.Epoch+1)
	if recovered.Incarnation == migrated.Incarnation {
		t.Fatal("worker restart reused its registered incarnation")
	}

	cluster.storeProcess.stop()
	unavailable := mesh.CommandRequest{ID: "store-disconnected", Command: entity.Command{
		Target: initial.Entity, Kind: entity.SetComponent, Key: "store-test",
		Component: entity.Component{Public: true, Data: []byte("reconciled")},
	}}
	if _, err := cluster.command(cluster.ctx, cluster.west, unavailable); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("write while ownership store was down: %v", err)
	}
	cluster.storeProcess = cluster.startEtcd("store-recovery")
	view = cluster.awaitView(cluster.west, cluster.config.Bounds, initial.Entity, 8, "", "")
	if _, exists := view.Components["store-test"]; exists {
		t.Fatalf("command mutated state while ownership store was down: %+v", view)
	}
	stored := cluster.awaitCommand(cluster.west, unavailable)
	requireAuthority(t, stored, initial.Entity, "east", recovered.Epoch)
	cluster.awaitView(cluster.west, cluster.config.Bounds, initial.Entity, 8, "store-test", "reconciled")
	next := cluster.spawn(cluster.west, "after-store-restart", -4)
	if next.Entity <= initial.Entity {
		t.Fatalf("entity ID high-water regressed after etcd restart: initial=%d next=%d", initial.Entity, next.Entity)
	}
}

func TestSourceDeathAfterDestinationReady(t *testing.T) {
	cluster := startAuthorityCluster(t)
	address := authorityAddresses(t, 1)[0]
	cluster.eastProcess.stop()
	cluster.eastProcess = cluster.startWorkerAtStore("east-source-death-observer", "east", cluster.store, "-management-listen", address)
	target, err := v1.NewClient("http://"+address, cluster.client)
	if err != nil {
		t.Fatal(err)
	}
	initial := cluster.spawn(cluster.west, "crash-test", -8)
	move := moveRequest("source-dies-after-ready", initial.Entity, 8)
	gate := &readyGate{reached: make(chan struct{}), release: make(chan struct{})}
	cluster.eastProxy.holdNextReady.Store(gate)

	result := make(chan error, 1)
	go func() {
		_, err := cluster.command(cluster.ctx, cluster.west, move)
		result <- err
	}()
	select {
	case <-gate.reached:
	case err := <-result:
		close(gate.release)
		t.Fatalf("source request finished before destination Ready: %v", err)
	case <-time.After(8 * time.Second):
		close(gate.release)
		t.Fatal("destination never acknowledged Ready")
	}
	// Destination has acknowledged Ready and the source has not received it.
	cluster.westProcess.stop()
	close(gate.release)
	if err := <-result; err == nil {
		t.Fatal("client unexpectedly received a result from the killed source")
	}

	// The destination commits without any live source process or external retry.
	cluster.awaitView(cluster.east, authorityRegion(8), initial.Entity, 8, "", "")
	store := geometryAuthorityStore(cluster)
	row, err := store.GetActive(cluster.ctx, initial.Entity)
	if err != nil || row.Migration == nil || row.Authority.Node != "east" {
		t.Fatalf("destination did not commit before client retry: %+v %v", row, err)
	}
	proof, err := store.InspectMigration(cluster.ctx, initial.Entity, row.Migration.ID)
	if err != nil || proof.Metadata == nil || proof.Metadata.Stage != authority.Committed || proof.Revision <= 0 {
		t.Fatalf("canonical interrupted handoff evidence is missing: %+v %v", proof, err)
	}
	query := v1.EventQuery{World: cluster.config.World, Space: cluster.config.Space, Worker: "east", Entity: initial.Entity,
		Type: "authority.handoff.stage", CommandID: move.ID, MigrationID: row.Migration.ID}
	var ready, committed v1.Event
	waitFor(t, cluster.ctx, "destination records actual Ready and recovery commit", func(ctx context.Context) error {
		page, err := target.Events(ctx, query)
		if err != nil {
			return err
		}
		for _, event := range page.Events {
			payload, _ := event.Payload.(map[string]any)
			switch payload["stage"] {
			case "TARGET_READY":
				ready = event
			case "COMMITTED":
				committed = event
			}
		}
		if ready.ID == "" || committed.ID == "" {
			return fmt.Errorf("actual destination journal has not published both transaction stages: %+v", page.Events)
		}
		return nil
	})
	receipt, err := target.Receipt(cluster.ctx, query.World, query.Space, initial.Entity, move.ID)
	revision := strconv.FormatInt(proof.Revision, 10)
	if err != nil || !receipt.Found || receipt.Revision != proof.Revision ||
		committed.Payload.(map[string]any)["revision"] != revision || committed.Sequence <= ready.Sequence ||
		committed.CommandID != move.ID || committed.MigrationID != ready.MigrationID ||
		committed.CorrelationID != ready.CorrelationID || committed.EventOrigin != v1.NativeRuntimeEvent ||
		committed.WorkerID != "east" || committed.Epoch != initial.Epoch+1 {
		t.Fatalf("native recovery did not match exact committed receipt: ready=%+v commit=%+v receipt=%+v %v",
			ready, committed, receipt, err)
	}
	activation := requireHandoffActivation(cluster, target, row, "local_commit", "work_reconciliation")
	if activation.MigrationID != committed.MigrationID || activation.CommandID != committed.CommandID ||
		activation.TraceID != "" || activation.SpanID != "" {
		t.Fatalf("autonomous destination publication lost the durable identity or invented a request Trace: %+v", activation)
	}
	t.Logf("source lost before acknowledgement; destination alone confirmed Ready seq=%d commit seq=%d revision=%s epoch=%d",
		ready.Sequence, committed.Sequence, revision, committed.Epoch)
	recovered := cluster.awaitCommand(cluster.east, move)
	requireAuthority(t, recovered, initial.Entity, "east", initial.Epoch+1)
	cluster.westProcess = cluster.startWorker("west-after-source-death", "west")
	cluster.awaitView(cluster.west, cluster.config.Bounds, initial.Entity, 8, "", "")
	after := cluster.awaitCommand(cluster.west, move)
	requireAuthority(t, after, initial.Entity, "east", recovered.Epoch)
}

func moveRequest(id string, target foundation.EntityID, x float64) mesh.CommandRequest {
	return mesh.CommandRequest{ID: id, Command: entity.Command{
		Target: target, Kind: entity.Move, Vector: foundation.Vec2{X: x},
	}}
}

func requireAuthority(t *testing.T, authority mesh.Authority, id foundation.EntityID, node foundation.NodeID, epoch foundation.Epoch) {
	t.Helper()
	if authority.Entity != id || authority.Node != node || authority.Epoch != epoch || authority.Incarnation == "" {
		t.Fatalf("authority = %+v, expected ID %d and owner %s at epoch %d", authority, id, node, epoch)
	}
}

func authorityRegion(x float64) foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: x - 1, Y: -1},
		Max: foundation.Vec2{X: x + 1, Y: 1},
	}
}

type authorityCluster struct {
	t            *testing.T
	ctx          context.Context
	client       *http.Client
	config       mesh.Config
	configPath   string
	work         string
	world        string
	coordinator  string
	directory    string
	west         string
	east         string
	store        string
	storePeer    string
	etcd         string
	storeProcess *serviceProcess
	dirProcess   *serviceProcess
	westProcess  *serviceProcess
	eastProcess  *serviceProcess
	eastProxy    *readyProxy
}

func startAuthorityCluster(t *testing.T, configure ...func(*mesh.Config)) *authorityCluster {
	t.Helper()
	return startAuthorityClusterWithWestStore(t, nil, configure...)
}

func startAuthorityClusterWithWestStore(t *testing.T, westStoreEndpoint func(string) string, configure ...func(*mesh.Config)) *authorityCluster {
	t.Helper()
	return startTimedAuthorityCluster(t, westStoreEndpoint, 2*time.Minute, nil, configure...)
}

func startTimedAuthorityCluster(t *testing.T, westStoreEndpoint func(string) string, timeout time.Duration, storeFlags []string,
	configure ...func(*mesh.Config),
) *authorityCluster {
	t.Helper()
	if testing.Short() {
		t.Skip("starts mesh services and a standalone etcd")
	}
	etcd, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("etcd is required for durable multi-process acceptance")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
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
	for _, change := range configure {
		change(&config)
	}
	configData, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, configData, 0o600); err != nil {
		t.Fatal(err)
	}
	coordinator, world := buildServices(t, ctx, root, work)
	listeners := reserveAuthorityListeners(t, 5)
	directoryPort, westPort, eastPort := listeners[0], listeners[1], listeners[2]
	etcdClientPort, etcdPeerPort := listeners[3], listeners[4]
	cluster := &authorityCluster{
		t: t, ctx: ctx, client: mesh.NewHTTPClient(), config: config,
		configPath: configPath, work: work, world: world, coordinator: coordinator,
		directory: "http://" + directoryPort.Addr().String(),
		west:      "http://" + westPort.Addr().String(), east: "http://" + eastPort.Addr().String(),
		store: "http://" + etcdClientPort.Addr().String(), storePeer: "http://" + etcdPeerPort.Addr().String(), etcd: etcd,
	}
	// Keep the Worker ports reserved while etcd, the coordinator and the proxy start.
	_ = etcdClientPort.Close()
	_ = etcdPeerPort.Close()
	cluster.storeProcess = cluster.startEtcdInDirectory("etcd", filepath.Join(work, "etcd-data"), storeFlags...)
	_ = directoryPort.Close()
	cluster.dirProcess = cluster.startCoordinator("coordinator")
	cluster.eastProxy = startReadyProxy(t, cluster.east)
	westStore := cluster.store
	if westStoreEndpoint != nil {
		westStore = westStoreEndpoint(cluster.store)
	}
	_ = westPort.Close()
	cluster.westProcess = cluster.startWorkerAtStore("west", "west", westStore)
	_ = eastPort.Close()
	cluster.eastProcess = cluster.startWorker("east", "east")
	return cluster
}

func (c *authorityCluster) startCoordinator(name string, extra ...string) *serviceProcess {
	c.t.Helper()
	address, err := url.Parse(c.directory)
	if err != nil {
		c.t.Fatal(err)
	}
	args := []string{"-config", c.configPath, "-listen", address.Host, "-id-file", filepath.Join(c.work, "coordinator-id")}
	process := startService(c.t, c.work, name, c.coordinator, append(args, extra...)...)
	waitHealthy(c.t, c.ctx, name, c.client, c.directory, process)
	return process
}

func authorityAddresses(t *testing.T, count int) []string {
	t.Helper()
	listeners := reserveAuthorityListeners(t, count)
	addresses := make([]string, count)
	for i, listener := range listeners {
		addresses[i] = listener.Addr().String()
		_ = listener.Close()
	}
	return addresses
}

func reserveAuthorityListeners(t *testing.T, count int) []net.Listener {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	for range count {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		listeners = append(listeners, listener)
	}
	return listeners
}

func (c *authorityCluster) startEtcd(name string) *serviceProcess {
	c.t.Helper()
	return c.startEtcdInDirectory(name, filepath.Join(c.work, "etcd-data"))
}

func (c *authorityCluster) startEtcdInDirectory(name, dataDir string, extra ...string) *serviceProcess {
	c.t.Helper()
	args := []string{
		"--name", "authority", "--data-dir", dataDir,
		"--listen-client-urls", c.store, "--advertise-client-urls", c.store,
		"--listen-peer-urls", c.storePeer, "--initial-advertise-peer-urls", c.storePeer,
		"--initial-cluster", "authority=" + c.storePeer, "--log-level", "warn"}
	process := startService(c.t, c.work, name, c.etcd, append(args, extra...)...)
	waitFor(c.t, c.ctx, name+" transaction API", func(probeCtx context.Context) error {
		select {
		case <-process.done:
			c.t.Fatalf("%s exited before serving transactions: %v", name, process.waitErr)
		default:
		}
		return mesh.Call(probeCtx, c.client, c.store, "/v3/kv/range", "",
			map[string]string{"key": "bm90LXVzZWQ="}, nil)
	})
	return process
}

func (c *authorityCluster) startWorker(processName string, node foundation.NodeID) *serviceProcess {
	c.t.Helper()
	return c.startWorkerAtStore(processName, node, c.store)
}

func (c *authorityCluster) startWorkerAtStore(processName string, node foundation.NodeID, storeEndpoint string, extra ...string) *serviceProcess {
	c.t.Helper()
	endpoint, advertised := c.west, c.west
	if node == "east" {
		endpoint, advertised = c.east, c.eastProxy.endpoint
	}
	address, err := url.Parse(endpoint)
	if err != nil {
		c.t.Fatal(err)
	}
	args := []string{"-mesh", c.configPath, "-node", string(node),
		"-listen", address.Host, "-advertise", advertised, "-directory", c.directory, "-store", storeEndpoint}
	process := startService(c.t, c.work, processName, c.world, append(args, extra...)...)
	waitHealthy(c.t, c.ctx, processName, c.client, endpoint, process)
	return process
}

func (c *authorityCluster) call(ctx context.Context, endpoint, path string, input, output any) error {
	return mesh.Call(ctx, c.client, endpoint, path, c.config.ClientToken, input, output)
}

func (c *authorityCluster) command(ctx context.Context, endpoint string, request mesh.CommandRequest) (mesh.Authority, error) {
	var authority mesh.Authority
	err := c.call(ctx, endpoint, "/v2/command", request, &authority)
	return authority, err
}

func (c *authorityCluster) awaitCommand(endpoint string, request mesh.CommandRequest) mesh.Authority {
	c.t.Helper()
	var authority mesh.Authority
	waitFor(c.t, c.ctx, "command receipt "+request.ID, func(ctx context.Context) error {
		var err error
		authority, err = c.command(ctx, endpoint, request)
		return err
	})
	return authority
}

func (c *authorityCluster) spawn(endpoint, kind string, x float64) mesh.Authority {
	c.t.Helper()
	var authority mesh.Authority
	spec := entity.Spec{Kind: kind, Position: foundation.Vec2{X: x}}
	if err := c.call(c.ctx, endpoint, "/v1/spawn", spec, &authority); err != nil {
		c.t.Fatalf("spawn %s: %v", kind, err)
	}
	return authority
}

func (c *authorityCluster) awaitView(endpoint string, region foundation.Bounds, id foundation.EntityID, x float64, key, value string) entity.View {
	c.t.Helper()
	var view entity.View
	waitFor(c.t, c.ctx, fmt.Sprintf("unique replicated view of %d at x=%g on %s", id, x, endpoint), func(ctx context.Context) error {
		var views []entity.View
		if err := c.call(ctx, endpoint, "/v1/query", region, &views); err != nil {
			return err
		}
		if len(views) != 1 || views[0].ID != id || views[0].Position != (foundation.Vec2{X: x}) {
			return fmt.Errorf("query returned absent, stale or duplicate entity: %+v", views)
		}
		view = views[0]
		if key != "" && string(view.Components[key]) != value {
			return fmt.Errorf("component %q = %q; expected %q", key, view.Components[key], value)
		}
		return nil
	})
	return view
}

const (
	readyPath         = "/internal/v2/ready"
	activatePath      = "/internal/v2/activate"
	batchReadyPath    = "/internal/v3/ready-batch"
	batchActivatePath = "/internal/v3/activate-batch"
)

type readyGate struct {
	reached chan struct{}
	release chan struct{}
}

type readyProxy struct {
	endpoint              string
	rejectReady           atomic.Bool
	rejectActivation      atomic.Bool
	activationFailures    atomic.Uint64
	rejectOffloadReady    atomic.Bool
	rejectOffloadRelay    atomic.Bool
	dropNextReady         atomic.Bool
	holdNextReady         atomic.Pointer[readyGate]
	dropNextBatchReady    atomic.Bool
	rejectBatchReady      atomic.Bool
	rejectBatchActivation atomic.Bool
	batchActivationDrops  atomic.Uint64
	batchReadyCalls       atomic.Uint64
	batchDrops            atomic.Uint64
	dropNextSpawn         atomic.Bool
	spawnDrops            atomic.Uint64
	dropNextJoinClaim     atomic.Bool
	joinClaimDrops        atomic.Uint64
	rejected              atomic.Uint64
	dropped               atomic.Uint64
}

var (
	errDroppedReady = errors.New("test dropped the successful Ready HTTP response")
	errDroppedSpawn = errors.New("test dropped the successful Spawn HTTP response")
)

func startReadyProxy(t *testing.T, upstream string) *readyProxy {
	t.Helper()
	target, err := url.Parse(upstream)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fault := &readyProxy{endpoint: "http://" + listener.Addr().String()}
	reverse := httputil.NewSingleHostReverseProxy(target)
	reverse.ModifyResponse = func(response *http.Response) error {
		path := response.Request.URL.Path
		if response.StatusCode == http.StatusOK {
			switch path {
			case mesh.KeyedSpawnPath, mesh.PendingJoinCreatePath, "/v2/join":
				if fault.dropNextSpawn.CompareAndSwap(true, false) {
					fault.spawnDrops.Add(1)
					return errDroppedSpawn
				}
			case mesh.PendingJoinClaimPath:
				if fault.dropNextJoinClaim.CompareAndSwap(true, false) {
					fault.joinClaimDrops.Add(1)
					return errDroppedSpawn
				}
			}
		}
		if response.Request.URL.Path == batchReadyPath && response.StatusCode == http.StatusOK {
			if fault.dropNextBatchReady.CompareAndSwap(true, false) {
				fault.batchDrops.Add(1)
				return errDroppedReady
			}
		}
		if response.Request.URL.Path != readyPath || response.StatusCode != http.StatusOK {
			return nil
		}
		if fault.dropNextReady.CompareAndSwap(true, false) {
			fault.dropped.Add(1)
			return errDroppedReady
		}
		if gate := fault.holdNextReady.Swap(nil); gate != nil {
			close(gate.reached)
			select {
			case <-gate.release:
			case <-response.Request.Context().Done():
			}
		}
		return nil
	}
	reverse.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if errors.Is(err, errDroppedReady) || errors.Is(err, errDroppedSpawn) {
			conn, _, hijackErr := http.NewResponseController(w).Hijack()
			if hijackErr == nil {
				_ = conn.Close()
				return
			}
			t.Errorf("could not drop %s response over TCP: %v", r.URL.Path, hijackErr)
		}
		http.Error(w, "test relay transport unavailable", http.StatusBadGateway)
	}
	server := &http.Server{
		ReadHeaderTimeout: 3 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			if request.URL.Path == batchReadyPath {
				fault.batchReadyCalls.Add(1)
				if fault.rejectBatchReady.Load() {
					http.NotFound(w, request)
					return
				}
			}
			if request.URL.Path == batchActivatePath && fault.rejectBatchActivation.Load() {
				fault.batchActivationDrops.Add(1)
				http.Error(w, "test relay disconnected from batch activation", http.StatusServiceUnavailable)
				return
			}
			if (request.URL.Path == mesh.AuthorityOffloadReadyPath && fault.rejectOffloadReady.Load()) ||
				(request.URL.Path == mesh.RoutedAuthorityOffloadPath && fault.rejectOffloadRelay.Load()) {
				http.NotFound(w, request)
				return
			}
			if request.URL.Path == activatePath && fault.rejectActivation.Load() {
				fault.activationFailures.Add(1)
				http.Error(w, "test relay disconnected from activation", http.StatusServiceUnavailable)
				return
			}
			if request.URL.Path == readyPath && fault.rejectReady.Load() {
				fault.rejected.Add(1)
				http.Error(w, "test relay disconnected from Ready", http.StatusServiceUnavailable)
				return
			}
			reverse.ServeHTTP(w, request)
		}),
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("ready relay stopped unexpectedly: %v", err)
		}
	})
	return fault
}
