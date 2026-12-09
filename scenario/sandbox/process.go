// Package sandbox owns the isolated processes used by distributed experiments.
package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/protocol/mesh"
)

const (
	etcd        = "etcd"
	coordinator = "coordinatord"
	worker      = "worldd"
	gatewayBin  = "gatewayd"
)

type Binaries struct {
	dir            string
	hasGateway     bool
	processHistory *ProcessHistory
}

// OpenBinaries selects the fixed launch manifest from a trusted installation.
func OpenBinaries(dir string) (Binaries, error) {
	path, err := filepath.Abs(dir)
	if err != nil {
		return Binaries{}, err
	}
	for _, name := range []string{etcd, coordinator, worker} {
		file, err := os.Lstat(filepath.Join(path, name))
		if err != nil {
			return Binaries{}, fmt.Errorf("sandbox binary %s: %w", name, err)
		}
		if !file.Mode().IsRegular() || file.Mode().Perm()&0o111 == 0 {
			return Binaries{}, fmt.Errorf("sandbox binary %s is not a regular executable", name)
		}
	}
	gatewayFile, err := os.Lstat(filepath.Join(path, gatewayBin))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return Binaries{}, fmt.Errorf("sandbox binary %s: %w", gatewayBin, err)
	}
	if err == nil && (!gatewayFile.Mode().IsRegular() || gatewayFile.Mode().Perm()&0o111 == 0) {
		return Binaries{}, fmt.Errorf("sandbox binary %s is not a regular executable", gatewayBin)
	}
	return Binaries{dir: path, hasGateway: err == nil}, nil
}

type cluster struct {
	binaries       Binaries
	processes      []*process
	reserved       map[string]net.Listener
	storage        *process
	directory      *process
	gateway        *process
	gatewayAddr    string
	ready          *readyRelay
	storageHistory time.Duration
	retainTraces   bool
	run            context.Context
	cancel         context.CancelFunc
	dir            string
	configPath     string
	config         mesh.Config
	id             string
	transport      *http.Transport
	http           *http.Client
	fixedOwnership bool
	storageAddr    string
	peerAddr       string
	directoryAddr  string
	west           workerNode
	east           workerNode
	spare          workerNode
}

type workerNode struct {
	committedTiles bool
	id             foundation.NodeID
	gameAddr       string
	managementAddr string
	client         *v1.Client
	process        *process
}

type process struct {
	role    string
	command *exec.Cmd
	done    chan struct{}
	exit    error
}

func newCluster(ctx context.Context, binaries Binaries, standby bool) (*cluster, error) {
	return newIsolatedCluster(ctx, binaries, "worldfabric-chaos-", func(c *cluster, secret, clientToken string) error {
		return c.configure(secret, clientToken, standby)
	})
}

func newIsolatedCluster(ctx context.Context, binaries Binaries, prefix string,
	configure func(*cluster, string, string) error,
) (*cluster, error) {
	var identifier, secret, clientToken [16]byte
	for _, dest := range []*[16]byte{&identifier, &secret, &clientToken} {
		if _, err := rand.Read(dest[:]); err != nil {
			return nil, err
		}
	}
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return nil, err
	}
	run, cancel := context.WithCancel(ctx)
	id := hex.EncodeToString(identifier[:])
	c := &cluster{binaries: binaries, dir: dir, run: run, cancel: cancel, id: id,
		reserved: make(map[string]net.Listener)}
	c.transport = &http.Transport{DialContext: (&net.Dialer{Timeout: time.Second}).DialContext,
		MaxConnsPerHost: 4, MaxResponseHeaderBytes: 8 << 10}
	c.http = &http.Client{Transport: c.transport, Timeout: time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if err := configure(c, hex.EncodeToString(secret[:]), hex.EncodeToString(clientToken[:])); err != nil {
		return nil, errors.Join(err, c.close())
	}
	return c, nil
}

func (c *cluster) configure(secret, token string, standby bool) error {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -32, Y: -32}, Max: foundation.Vec2{X: 32, Y: 32}}
	c.config = mesh.Config{
		World: foundation.WorldID("chaos-" + c.id), Space: "overworld", Bounds: bounds,
		Assignments: []mesh.Assignment{
			{Cell: "west", Node: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
			{Cell: "east", Node: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
		},
		Secret: secret, ClientToken: token, ChunkSize: 8, IndexSize: 2, TickInterval: 50 * time.Millisecond,
		EventLimit: 256, HistoryLimit: 64, CacheLimit: 64, CacheMaxAge: 100 * time.Millisecond,
	}
	if standby {
		c.config.MemberLeaseTTL = 3 * time.Second
		c.config.Standby = []mesh.Standby{{Node: "spare-west", Cell: "west"}}
	}
	if err := c.writeMeshConfig(); err != nil {
		return err
	}
	count := 7
	if standby {
		count += 2
	}
	addrs, err := c.reserveAddresses(count)
	if err != nil {
		return err
	}
	c.storageAddr, c.peerAddr, c.directoryAddr = addrs[0], addrs[1], addrs[2]
	c.west = workerNode{id: "west", gameAddr: addrs[3], managementAddr: addrs[4]}
	c.east = workerNode{id: "east", gameAddr: addrs[5], managementAddr: addrs[6]}
	nodes := []*workerNode{&c.west, &c.east}
	if standby {
		c.spare = workerNode{id: "spare-west", gameAddr: addrs[7], managementAddr: addrs[8]}
		nodes = append(nodes, &c.spare)
	}
	return c.connectManagement(nodes)
}

func (c *cluster) writeMeshConfig() error {
	data, err := json.Marshal(c.config)
	if err != nil {
		return err
	}
	c.configPath = filepath.Join(c.dir, "mesh.json")
	return os.WriteFile(c.configPath, data, 0o600)
}

func (c *cluster) connectManagement(nodes []*workerNode) error {
	for _, node := range nodes {
		var err error
		node.client, err = v1.NewClient("http://"+node.managementAddr, c.http)
		if err != nil {
			return err
		}
	}
	return nil
}

// reserveAddresses holds each listener until the child that owns its address
// starts. The relay, other sandbox instances, and our own clients also take
// ephemeral ports while this cluster is getting ready.
func (c *cluster) reserveAddresses(n int) ([]string, error) {
	addrs := make([]string, 0, n)
	for range n {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		address := listener.Addr().String()
		c.reserved[address] = listener
		addrs = append(addrs, address)
	}
	return addrs, nil
}

func (c *cluster) releaseAddresses(addresses ...string) {
	for _, address := range addresses {
		if listener := c.reserved[address]; listener != nil {
			_ = listener.Close()
			delete(c.reserved, address)
		}
	}
}

func (c *cluster) start(role, binary string, addresses []string, args ...string) (*process, error) {
	cmd := exec.CommandContext(c.run, filepath.Join(c.binaries.dir, binary), args...)
	cmd.Dir = c.dir
	cmd.Env = []string{}
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	c.releaseAddresses(addresses...)
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", role, err)
	}
	child := &process{role: role, command: cmd, done: make(chan struct{})}
	c.processes = append(c.processes, child)
	ordinal := len(c.processes)
	history := c.binaries.processHistory
	if history != nil {
		history.Record(ProcessEvent{Ordinal: ordinal, Role: role, State: "started", At: time.Now().UTC()})
	}
	go func() {
		child.exit = cmd.Wait()
		if history != nil {
			event := ProcessEvent{Ordinal: ordinal, Role: role, State: "exited", At: time.Now().UTC()}
			if cmd.ProcessState != nil {
				code := cmd.ProcessState.ExitCode()
				event.ExitCode = &code
			}
			history.Record(event)
		}
		close(child.done)
	}()
	return child, nil
}

func (p *process) crash(ctx context.Context) error {
	select {
	case <-p.done:
		return fmt.Errorf("%s stopped before the experiment", p.role)
	default:
	}
	if err := p.command.Process.Kill(); err != nil {
		return fmt.Errorf("stop managed %s: %w", p.role, err)
	}
	select {
	case <-p.done:
		if p.exit != nil && p.command.ProcessState != nil && !p.command.ProcessState.Success() {
			return nil
		}
		return fmt.Errorf("managed %s did not record a crash", p.role)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *cluster) close() error {
	c.cancel()
	for address := range c.reserved {
		c.releaseAddresses(address)
	}
	var relayErr error
	if c.ready != nil {
		relayErr = c.ready.close()
	}
	for _, child := range c.processes {
		<-child.done
	}
	if c.transport != nil {
		c.transport.CloseIdleConnections()
	}
	return errors.Join(relayErr, os.RemoveAll(c.dir))
}

func (c *cluster) wait(ctx context.Context, child *process, check func(context.Context) error) error {
	probe, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-child.done:
			return fmt.Errorf("%s exited before readiness: %v", child.role, child.exit)
		default:
		}
		err := check(probe)
		if err == nil {
			select {
			case <-child.done:
				return fmt.Errorf("%s exited during readiness: %v", child.role, child.exit)
			default:
				return nil
			}
		}
		select {
		case <-child.done:
			return fmt.Errorf("%s exited before readiness: %v", child.role, child.exit)
		case <-probe.Done():
			return fmt.Errorf("waiting for %s: %w", child.role, errors.Join(probe.Err(), err))
		case <-ticker.C:
		}
	}
}
