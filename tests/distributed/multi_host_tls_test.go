package distributed_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeTLSMeshSurvivesEtcdLeaderLoss(t *testing.T) {
	if testing.Short() {
		t.Skip("requires local binaries and three native TLS etcd voters")
	}
	etcd, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("etcd is required for a native TLS quorum")
	}
	etcdctl, err := exec.LookPath("etcdctl")
	if err != nil {
		t.Skip("etcdctl is required for mTLS leader identification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	work := t.TempDir()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	build := exec.CommandContext(ctx, "go", "build", "-o", work+string(os.PathSeparator),
		"./cmd/worldd", "./cmd/gatewayd", "./cmd/worldctl")
	build.Dir = root
	if raw, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build native TLS binaries: %v\n%s", err, raw)
	}
	base, err := os.ReadFile(filepath.Join(root, "deployments", "ha", "multi-host", "examples", "mesh.base.json"))
	if err != nil {
		t.Fatal(err)
	}
	var config mesh.Config
	if err := json.Unmarshal(base, &config); err != nil {
		t.Fatal(err)
	}
	config.World = "native-tls-quorum"
	config.Secret, config.ClientToken = "isolated-native-https-peer", "isolated-native-https-client"
	configData, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	configPath := writeDeploymentFile(t, work, "mesh.json", configData)
	if _, err := mesh.LoadConfig(configPath); err != nil {
		t.Fatalf("multi-host sample mesh is not loadable: %v", err)
	}

	addresses := authorityAddresses(t, 14)
	authorityCA := newDeploymentCA(t, "native-authority-api")
	raftCA := newDeploymentCA(t, "native-authority-raft")
	meshCA := newDeploymentCA(t, "native-mesh-https")
	authorityCAFile := writeDeploymentFile(t, work, "authority-ca.pem", authorityCA.pem)
	raftCAFile := writeDeploymentFile(t, work, "raft-ca.pem", raftCA.pem)
	meshCAFile := writeDeploymentFile(t, work, "mesh-ca.pem", meshCA.pem)
	inspector := authorityCA.issue(t, "worldctl-client", x509.ExtKeyUsageClientAuth)
	auditCert, auditKey := writeDeploymentIdentity(t, work, "worldctl-client", inspector)
	storeClient := deploymentClient(t, authorityCA, inspector)
	apiClient := deploymentClient(t, meshCA)

	var voters [3]haMember
	var endpoints, bootstrap []string
	for i := range voters {
		name := fmt.Sprintf("voter-%d", i+1)
		voters[i] = haMember{name: name, dataDir: filepath.Join(work, name+"-data"),
			clientURL: "https://" + addresses[i*2], peerURL: "https://" + addresses[i*2+1]}
		endpoints = append(endpoints, voters[i].clientURL)
		bootstrap = append(bootstrap, name+"="+voters[i].peerURL)
	}
	for i := range voters {
		voter := &voters[i]
		// The JSON gateway dials its own gRPC service with this same identity.
		listener := authorityCA.issue(t, voter.name+"-api", x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth)
		raft := raftCA.issue(t, voter.name+"-raft", x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth)
		cert, key := writeDeploymentIdentity(t, work, voter.name+"-api", listener)
		peerCert, peerKey := writeDeploymentIdentity(t, work, voter.name+"-raft", raft)
		voter.process = startService(t, work, voter.name, etcd, "--name", voter.name, "--data-dir", voter.dataDir,
			"--listen-client-urls", voter.clientURL, "--advertise-client-urls", voter.clientURL,
			"--listen-peer-urls", voter.peerURL, "--initial-advertise-peer-urls", voter.peerURL,
			"--initial-cluster", strings.Join(bootstrap, ","), "--initial-cluster-token", filepath.Base(work),
			"--cert-file", cert, "--key-file", key, "--trusted-ca-file", authorityCAFile, "--client-cert-auth",
			"--peer-cert-file", peerCert, "--peer-key-file", peerKey, "--peer-trusted-ca-file", raftCAFile,
			"--peer-client-cert-auth", "--enable-grpc-gateway=true", "--log-level", "warn")
	}
	requireLinearizable := func(endpoint string) {
		t.Helper()
		kv, err := authoritykv.NewEtcd([]string{endpoint}, storeClient)
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, ctx, "linearizable mTLS read at "+endpoint, func(probeCtx context.Context) error {
			_, _, err := kv.Get(probeCtx, "native-tls/quorum-proof")
			return err
		})
	}
	for _, endpoint := range endpoints {
		requireLinearizable(endpoint)
	}
	raftInspector := raftCA.issue(t, "inspect-raft-listener", x509.ExtKeyUsageClientAuth)
	for i := range voters {
		requireDeploymentMutualTLS(t, ctx, addresses[i*2], authorityCA, inspector)
		requireDeploymentMutualTLS(t, ctx, addresses[i*2+1], raftCA, raftInspector)
	}
	requireRejectedTLSRole(t, ctx, addresses[0], authorityCA, raftInspector)
	requireRejectedTLSRole(t, ctx, addresses[1], raftCA, inspector)
	requireWrongTLSName(t, ctx, storeClient, endpoints[0])

	storeURLs := strings.Join(endpoints, ",")
	workerURL := make(map[string]string, 3)
	workers := make(map[string]*serviceProcess, 3)
	for i, name := range []string{"west", "east", "spare-west"} {
		api, ops := addresses[6+i*2], addresses[7+i*2]
		workerURL[name] = "https://" + api
		leaf := meshCA.issue(t, name+"-native", x509.ExtKeyUsageServerAuth)
		cert, key := writeDeploymentIdentity(t, work, name, leaf)
		storeLeaf := authorityCA.issue(t, name+"-store-client", x509.ExtKeyUsageClientAuth)
		storeCert, storeKey := writeDeploymentIdentity(t, work, name+"-store", storeLeaf)
		worker := startService(t, work, name, filepath.Join(work, "worldd"),
			"-mesh", configPath, "-node", name, "-listen", api, "-advertise", workerURL[name], "-ops-listen", ops,
			"-tls-cert-file", cert, "-tls-key-file", key, "-peer-ca-file", meshCAFile,
			"-store", storeURLs, "-store-ca-file", authorityCAFile, "-store-cert-file", storeCert, "-store-key-file", storeKey)
		workers[name] = worker
		waitHealthy(t, ctx, name+" native HTTPS", apiClient, workerURL[name], worker)
		waitFor(t, ctx, name+" ready through native HTTPS", func(probeCtx context.Context) error {
			request, err := http.NewRequestWithContext(probeCtx, http.MethodGet, workerURL[name]+"/readyz", nil)
			if err != nil {
				return err
			}
			response, err := apiClient.Do(request)
			if err != nil {
				return err
			}
			response.Body.Close()
			if response.StatusCode != http.StatusOK {
				return fmt.Errorf("readiness returned %s", response.Status)
			}
			return nil
		})
		requireNativeTLSMetrics(t, ctx, apiClient, "https://"+ops, "dwe_world_ticks_total")
		requireWrongTLSName(t, ctx, apiClient, workerURL[name])
	}
	west, east := workerURL["west"], workerURL["east"]
	cluster := &authorityCluster{t: t, ctx: ctx, config: config, client: apiClient, west: west, east: east}
	gatewayURL := "https://" + addresses[12]
	gatewayOps := "https://" + addresses[13]
	gatewayCert, gatewayKey := writeDeploymentIdentity(t, work, "gateway-native",
		meshCA.issue(t, "gateway-native", x509.ExtKeyUsageServerAuth))
	const joinToken = "isolated-native-https-join"
	joinPath := writeDeploymentFile(t, work, "join-token", []byte(joinToken+"\n"))
	process := startService(t, work, "gateway-native", filepath.Join(work, "gatewayd"),
		"-mesh", configPath, "-worlds", west+","+east, "-listen", addresses[12], "-ops-listen", addresses[13],
		"-tls-cert-file", gatewayCert, "-tls-key-file", gatewayKey, "-peer-ca-file", meshCAFile,
		"-join-token-file", joinPath, "-max-sessions", "1")
	waitHealthy(t, ctx, "native HTTPS Gateway", apiClient, gatewayURL, process)
	requireWrongTLSName(t, ctx, apiClient, gatewayURL)
	var session gateway.JoinResponse
	join := profile.JoinRequest{Name: "native-quorum-pilot", Position: foundation.Vec2{X: -8}}
	if err := mesh.Call(ctx, apiClient, gatewayURL, "/v1/join", joinToken, join, &session); err != nil {
		t.Fatal(err)
	}
	if session.Token == "" || session.Entity == 0 {
		t.Fatal("Gateway failed to establish a durable session")
	}
	requireNativeTLSMetrics(t, ctx, apiClient, gatewayOps, "dwe_gateway_sessions 1")
	input := func(ctx context.Context, request profile.InputRequest) error {
		return mesh.Call(ctx, apiClient, gatewayURL, "/v1/input", session.Token, request, nil)
	}

	var ack, positionSequence uint64
	observe := func(expect func(gateway.PositionUpdate) bool) gateway.PositionUpdate {
		t.Helper()
		var observed gateway.PositionUpdate
		waitFor(t, ctx, "original Gateway session sees current position", func(probeCtx context.Context) error {
			var frame gateway.ObserveResponse
			if err := mesh.Call(probeCtx, apiClient, gatewayURL, "/v1/observe", session.Token,
				gateway.ObserveRequest{Ack: ack}, &frame); err != nil {
				return err
			}
			if frame.PositionSequence <= positionSequence {
				t.Fatalf("Gateway position sequence regressed: %d <= %d", frame.PositionSequence, positionSequence)
			}
			positionSequence = frame.PositionSequence
			if frame.Reliable != nil {
				if frame.Reliable.Sequence <= ack || (ack != 0 && frame.Reliable.Reset) {
					t.Fatal("the original Gateway stream was reset or its reliable sequence regressed")
				}
				ack = frame.Reliable.Sequence
			}
			for _, position := range frame.Positions {
				if position.Entity == session.Entity && ack > 0 && expect(position) {
					observed = position
					return nil
				}
			}
			return errors.New("the original player position has not converged")
		})
		return observed
	}
	inspect := func(endpoints string, receiptIDs ...string) authority.OperationInspection {
		t.Helper()
		args := []string{"inspect-operations", "-world", string(config.World), "-space", string(config.Space),
			"-entity", fmt.Sprint(session.Entity), "-store", endpoints, "-timeout", "5s",
			"-store-ca-file", authorityCAFile, "-store-cert-file", auditCert, "-store-key-file", auditKey}
		for _, id := range receiptIDs {
			args = append(args, "-operation", id)
		}
		raw, err := exec.CommandContext(ctx, filepath.Join(work, "worldctl"), args...).CombinedOutput()
		if err != nil {
			t.Fatalf("worldctl native mTLS inspection: %v\n%s", err, raw)
		}
		var result authority.OperationInspection
		if err := json.Unmarshal(raw, &result); err != nil || result.Entity != session.Entity || result.Deleted ||
			len(result.Receipts) != len(receiptIDs) || result.RecordRevision <= 0 {
			t.Fatalf("worldctl inspection lacks exact entity or receipts: %+v, %v", result, err)
		}
		return result
	}

	origin := observe(func(update gateway.PositionUpdate) bool { return update.Position.X == -8 })
	move := moveRequest("native-https-handoff", session.Entity, 8)
	movedID := "command:" + move.ID
	before := inspect(storeURLs, movedID)
	if before.Node != "west" || before.Cell != "west" || before.Epoch != 1 || before.Position.X != -8 ||
		before.Receipts[0] != (authority.InspectedReceipt{ID: movedID}) {
		t.Fatalf("unexpected source state or pre-existing receipt: %+v", before)
	}
	kv, err := authoritykv.NewEtcd(endpoints, storeClient)
	if err != nil {
		t.Fatal(err)
	}
	store, err := authority.New(kv, authority.Namespace(config.World, config.Space))
	if err != nil {
		t.Fatal(err)
	}
	source := failoverRecord(t, ctx, store, session.Entity)
	moved := cluster.awaitCommand(west, move)
	requireAuthority(t, moved, session.Entity, "east", source.Authority.Epoch+1)
	target := failoverRecord(t, ctx, store, session.Entity)
	if moved != target.Authority || moved.Cell != "east" || moved.Endpoint != east || source.Fencing == "" || target.Fencing == "" ||
		target.Fencing == source.Fencing || target.State.Position.X != 8 {
		t.Fatalf("native HTTPS handoff did not establish new target authority: %+v", moved)
	}
	crossed := observe(func(update gateway.PositionUpdate) bool { return update.Position.X == 8 })
	migration := inspect(storeURLs, movedID)
	receipt := migration.Receipts[0]
	if crossed.Version != origin.Version+1 || migration.Node != "east" || migration.Cell != "east" ||
		migration.Epoch != moved.Epoch || migration.Position.X != 8 || receipt.ID != movedID || !receipt.Found ||
		receipt.Outcome != authority.Applied || receipt.Owner != "east" || receipt.Epoch != moved.Epoch ||
		receipt.Revision <= before.RecordRevision || receipt.Revision > migration.RecordRevision {
		t.Fatalf("handoff did not produce a valid target receipt and Gateway view: %+v", migration)
	}

	leader := nativeTLSLeader(t, ctx, etcdctl, storeURLs, authorityCAFile, auditCert, auditKey)
	var survivors []string
	for _, voter := range voters {
		if voter.clientURL == leader.endpoint {
			voter.process.stop()
			if voter.process.waitErr == nil {
				t.Fatal("elected etcd leader did not fail under a hard process kill")
			}
		} else {
			survivors = append(survivors, voter.clientURL)
		}
	}
	if len(survivors) != len(voters)-1 {
		t.Fatalf("elected leader URL did not name one launched voter: %q", leader.endpoint)
	}
	for _, endpoint := range survivors {
		requireLinearizable(endpoint)
	}
	afterElection := nativeTLSLeader(t, ctx, etcdctl, strings.Join(survivors, ","), authorityCAFile, auditCert, auditKey)
	if leader.memberID == afterElection.memberID || leader.endpoint == afterElection.endpoint ||
		leader.clusterID != afterElection.clusterID {
		t.Fatal("leader election did not choose a new member of the same cluster")
	}
	oneEndpoint, err := authoritykv.NewEtcd([]string{afterElection.endpoint}, storeClient)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "new etcd leader reports the complete registered quorum through one authenticated endpoint", func(probe context.Context) error {
		inspection, err := oneEndpoint.InspectEndpoints(probe)
		if err != nil {
			return err
		}
		membership := inspection.Membership
		if inspection.Configured != 1 || membership == nil || membership.ClusterID != afterElection.clusterID ||
			membership.SourceSlot != 1 || len(membership.Members) != len(voters) {
			return fmt.Errorf("unexpected storage membership: %+v", inspection)
		}
		var formerFound, currentFound bool
		for _, member := range membership.Members {
			if !member.Started || member.Learner {
				return fmt.Errorf("unexpected roster entry: %+v", member)
			}
			formerFound = formerFound || member.ID == leader.memberID
			currentFound = currentFound || member.ID == afterElection.memberID
		}
		if !formerFound || !currentFound || inspection.Endpoints[0].MemberID != afterElection.memberID {
			return fmt.Errorf("storage membership conflated members with available endpoints: %+v", inspection)
		}
		return nil
	})
	const inputID = "native-https-after-leader"
	request := profile.InputRequest{ID: inputID, Velocity: foundation.Vec2{X: 3}}
	waitFor(t, ctx, "original Gateway session writes after leader loss", func(probeCtx context.Context) error {
		return input(probeCtx, request)
	})
	resumed := observe(func(update gateway.PositionUpdate) bool {
		return update.Position.X > 8 && update.Version > crossed.Version
	})
	newID := nativeTLSInputReceipt(session.Entity, inputID)
	survivorURLs := strings.Join(survivors, ",")
	after := inspect(survivorURLs, movedID, newID)
	fresh := after.Receipts[1]
	if after.Node != "east" || after.Cell != "east" || after.Epoch != moved.Epoch || after.Position.X < resumed.Position.X ||
		after.Velocity != request.Velocity || after.Receipts[0] != receipt || fresh.ID != newID || !fresh.Found ||
		fresh.Outcome != authority.Applied || fresh.Owner != "east" || fresh.Epoch != moved.Epoch ||
		fresh.Revision <= migration.RecordRevision || fresh.Revision > after.RecordRevision {
		t.Fatalf("leader loss did not preserve old receipt and authorize fresh motion: %+v", after)
	}
	durable := failoverRecord(t, ctx, store, session.Entity)
	if durable.Authority != moved || durable.Fencing != target.Fencing {
		t.Fatalf("leader loss changed the target Worker authority or fence: %+v", durable.Authority)
	}
	requireNativeTLSMetrics(t, ctx, apiClient, gatewayOps, "dwe_gateway_sessions 1")
	t.Logf("native TLS cluster=%d leader=%d -> %d, entity %d west/%d -> east/%d, original Gateway sequence=%d, retained/new receipt revisions=%d/%d",
		leader.clusterID, leader.memberID, afterElection.memberID, session.Entity, source.Authority.Epoch, moved.Epoch,
		positionSequence, receipt.Revision, fresh.Revision)
	verifyNativeTLSStandby(cluster, store, session.Entity, workers["west"], workerURL["spare-west"], after.Receipts, input, observe,
		func(receiptIDs ...string) authority.OperationInspection { return inspect(survivorURLs, receiptIDs...) }, &positionSequence)
	requireNativeTLSMetrics(t, ctx, apiClient, gatewayOps, "dwe_gateway_sessions 1")
}

func nativeTLSInputReceipt(id foundation.EntityID, input string) string {
	return fmt.Sprintf("command:mmo:%x", sha256.Sum256([]byte(fmt.Sprintf("input:%d:%s", id, input))))
}

func requireRejectedTLSRole(t *testing.T, ctx context.Context, address string, ca deploymentCA, forbidden tls.Certificate) {
	t.Helper()
	timeout, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	dialer := tls.Dialer{Config: &tls.Config{
		RootCAs: ca.roots, MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return &forbidden, nil
		},
	}}
	conn, err := dialer.DialContext(timeout, "tcp", address)
	if err == nil {
		conn.Close()
		t.Fatalf("authority listener %s accepted a cert from the other TLS role", address)
	}
	if !strings.Contains(err.Error(), "tls:") {
		t.Fatalf("other-role connection did not fail at TLS: %v", err)
	}
}

func requireWrongTLSName(t *testing.T, ctx context.Context, client *http.Client, endpoint string) {
	t.Helper()
	transport := client.Transport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	transport.TLSClientConfig.ServerName = "wrong-san.invalid"
	bad := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	var invalid x509.HostnameError
	if err := healthy(ctx, bad, endpoint); !errors.As(err, &invalid) {
		t.Fatalf("wrong SAN for %s did not fail certificate validation: %v", endpoint, err)
	}
}

func requireNativeTLSMetrics(t *testing.T, ctx context.Context, client *http.Client, endpoint, metric string) {
	t.Helper()
	waitFor(t, ctx, "native HTTPS metrics at "+endpoint, func(probeCtx context.Context) error {
		request, err := http.NewRequestWithContext(probeCtx, http.MethodGet, endpoint+"/metrics", nil)
		if err != nil {
			return err
		}
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		data, err := io.ReadAll(io.LimitReader(response.Body, 2<<20))
		if err != nil {
			return err
		}
		if response.StatusCode != http.StatusOK || !strings.Contains(string(data), "\n"+metric) {
			return fmt.Errorf("missing native HTTPS metric %q, status %s", metric, response.Status)
		}
		return nil
	})
}

type nativeTLSLeadership struct {
	endpoint  string
	clusterID uint64
	memberID  uint64
}

func nativeTLSLeader(t *testing.T, ctx context.Context, etcdctl, endpoints, ca, cert, key string) nativeTLSLeadership {
	t.Helper()
	expected := make(map[string]bool)
	for _, endpoint := range strings.Split(endpoints, ",") {
		expected[endpoint] = true
	}
	var leader nativeTLSLeadership
	waitFor(t, ctx, "etcd leader reported by authenticated endpoint status", func(probeCtx context.Context) error {
		raw, err := exec.CommandContext(probeCtx, etcdctl, "--endpoints", endpoints, "--dial-timeout=2s", "--command-timeout=4s",
			"--cacert", ca, "--cert", cert, "--key", key, "--write-out=json", "endpoint", "status").Output()
		if err != nil {
			if failure, ok := err.(*exec.ExitError); ok {
				return fmt.Errorf("authenticated etcdctl status: %w: %s", err, failure.Stderr)
			}
			return err
		}
		var statuses []haEndpointStatus
		if err := json.Unmarshal(raw, &statuses); err != nil {
			return err
		}
		if len(statuses) == 0 || len(statuses) != len(expected) {
			return errors.New("missing etcd endpoint status")
		}
		clusterID := statuses[0].Status.Header.ClusterID
		leaderID := statuses[0].Status.Leader
		leader = nativeTLSLeadership{}
		members := make(map[uint64]bool, len(statuses))
		for _, status := range statuses {
			member := status.Status.Header.MemberID
			if !expected[status.Endpoint] || member == 0 || members[member] || clusterID == 0 ||
				status.Status.Header.ClusterID != clusterID || leaderID == 0 || status.Status.Leader != leaderID {
				return errors.New("etcd voters disagree about cluster or current leader")
			}
			members[member] = true
			if member == leaderID {
				leader = nativeTLSLeadership{endpoint: status.Endpoint, clusterID: clusterID, memberID: leaderID}
			}
		}
		if leader.endpoint == "" {
			return errors.New("no live leader identified")
		}
		return nil
	})
	return leader
}
