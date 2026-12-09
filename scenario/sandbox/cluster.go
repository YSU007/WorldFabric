package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
)

func (c *cluster) startServices(ctx context.Context) error {
	return c.startWorkerGroup(ctx, []*workerNode{&c.west, &c.east})
}

func (c *cluster) startWorkerGroup(ctx context.Context, nodes []*workerNode) error {
	return c.startWorkerGroupWithReady(ctx, nodes, nil)
}

func (c *cluster) startWorkerGroupWithReady(ctx context.Context, nodes []*workerNode, onReady func(int)) error {
	if !c.fixedOwnership {
		if err := c.startStorage(ctx); err != nil {
			return err
		}
	}
	directory, err := c.start("directory", coordinator, []string{c.directoryAddr},
		"-config", c.configPath, "-listen", c.directoryAddr, "-id-file", filepath.Join(c.dir, "entity-sequence"))
	if err != nil {
		return err
	}
	c.directory = directory
	if err := c.wait(ctx, directory, func(ctx context.Context) error {
		return c.checkStatus(ctx, "http://"+c.directoryAddr+"/healthz")
	}); err != nil {
		return err
	}
	for _, node := range nodes {
		if err := c.startWorker(node); err != nil {
			return err
		}
	}
	for i, node := range nodes {
		if err := c.wait(ctx, node.process, func(ctx context.Context) error {
			return c.checkWorker(ctx, node)
		}); err != nil {
			return err
		}
		if onReady != nil {
			onReady(i + 1)
		}
	}
	return nil
}

func (c *cluster) startStorage(ctx context.Context) error {
	if c.storage != nil {
		select {
		case <-c.storage.done:
		default:
			return errors.New("sandbox storage is already running")
		}
	}
	etcdName := "studio-" + c.id
	storage := "http://" + c.storageAddr
	peer := "http://" + c.peerAddr
	args := []string{
		"--name", etcdName, "--data-dir", filepath.Join(c.dir, "etcd"), "--log-level", "warn",
		"--listen-client-urls", storage, "--advertise-client-urls", storage,
		"--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
		"--initial-cluster", etcdName + "=" + peer, "--initial-cluster-token", c.id,
	}
	if c.storageHistory > 0 {
		args = append(args, "--auto-compaction-mode", "periodic", "--auto-compaction-retention", c.storageHistory.String())
	}
	store, err := c.start("storage", etcd, []string{c.storageAddr, c.peerAddr}, args...)
	if err != nil {
		return err
	}
	c.storage = store
	return c.wait(ctx, store, func(ctx context.Context) error { return c.checkStorage(ctx, etcdName, peer) })
}

func (c *cluster) startWorker(node *workerNode) error {
	if node.process != nil {
		select {
		case <-node.process.done:
		default:
			return fmt.Errorf("Worker %s is already running", node.id)
		}
	}
	args := []string{"-mesh", c.configPath, "-node", string(node.id), "-listen", node.gameAddr,
		"-directory", "http://" + c.directoryAddr, "-management-listen", node.managementAddr}
	if !c.fixedOwnership {
		args = append(args, "-store", "http://"+c.storageAddr)
	}
	if c.retainTraces {
		args = append(args, "-management-traces")
	}
	if !c.fixedOwnership && (node == &c.west || node.committedTiles) && c.config.SpatialTileDepth != 0 {
		args = append(args, "-management-committed-tiles")
	}
	if c.ready != nil && node == &c.east {
		args = append(args, "-advertise", c.ready.origin)
	}
	process, err := c.start(string(node.id), worker, []string{node.gameAddr, node.managementAddr}, args...)
	if err != nil {
		return err
	}
	node.process = process
	return nil
}

func (c *cluster) checkWorker(ctx context.Context, node *workerNode) error {
	if err := c.checkStatus(ctx, "http://"+node.gameAddr+"/readyz"); err != nil {
		return err
	}
	topology, err := node.client.Topology(ctx, c.config.World, c.config.Space)
	if err != nil {
		return err
	}
	if len(topology.Nodes) != 1 || topology.Nodes[0].ID != node.id || topology.Nodes[0].Ready == nil || !*topology.Nodes[0].Ready {
		return errors.New("isolated World Worker did not report readiness")
	}
	return nil
}

func (c *cluster) checkStatus(ctx context.Context, localURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, localURL, nil)
	if err != nil {
		return err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New("readiness HTTP " + strconv.Itoa(res.StatusCode))
	}
	return nil
}

func (c *cluster) checkStorage(ctx context.Context, name, peer string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+c.storageAddr+"/v3/cluster/member/list", strings.NewReader("{}"))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New("storage member list HTTP " + strconv.Itoa(res.StatusCode))
	}
	var membership struct {
		Members []struct {
			Name  string   `json:"name"`
			Peers []string `json:"peerURLs"`
		} `json:"members"`
	}
	err = json.NewDecoder(io.LimitReader(res.Body, 8<<10)).Decode(&membership)
	if err != nil {
		return err
	}
	if len(membership.Members) != 1 || membership.Members[0].Name != name ||
		len(membership.Members[0].Peers) != 1 || membership.Members[0].Peers[0] != peer {
		return errors.New("storage identity does not match the isolated experiment")
	}
	return nil
}
