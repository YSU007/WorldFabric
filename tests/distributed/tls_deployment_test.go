package distributed_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestDurableWorldTLSDeployment(t *testing.T) {
	if testing.Short() {
		t.Skip("starts two local Workers and a standalone TLS etcd")
	}
	etcd, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("etcd is required for durable multi-process TLS acceptance")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	work := t.TempDir()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(root, "deployments", "mesh", "config.json")
	config, err := mesh.LoadConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}

	etcdCA := newDeploymentCA(t, "authority-test-ca")
	meshCA := newDeploymentCA(t, "mesh-test-ca")
	wrongCA := newDeploymentCA(t, "untrusted-test-ca")
	// etcd’s JSON gateway presents the listener certificate when dialing its own gRPC service.
	serverCert := etcdCA.issue(t, "authority-client-listener", x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth)
	peerCert := etcdCA.issue(t, "authority-peer-listener", x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth)
	clientCert := etcdCA.issue(t, "authority-proxy-client", x509.ExtKeyUsageClientAuth)
	eastCert := meshCA.issue(t, "east-ingress", x509.ExtKeyUsageServerAuth)
	wrongEastCert := wrongCA.issue(t, "east-ingress", x509.ExtKeyUsageServerAuth)

	world := buildTLSWorld(t, ctx, root, work, meshCA.pem)
	addresses := authorityAddresses(t, 4)
	etcdURL, peerURL := "https://"+addresses[0], "https://"+addresses[1]
	etcdClient := deploymentClient(t, etcdCA, clientCert)
	startTLSAuthority(t, ctx, work, etcd, etcdURL, peerURL, etcdClient, etcdCA, serverCert, peerCert)
	requireDeploymentMutualTLS(t, ctx, addresses[0], etcdCA, clientCert)
	requireDeploymentMutualTLS(t, ctx, addresses[1], etcdCA, peerCert)

	westStore := deploymentProxy(t, etcdURL, deploymentClient(t, etcdCA, clientCert).Transport, nil)
	eastStore := deploymentProxy(t, etcdURL, deploymentClient(t, etcdCA, clientCert).Transport, nil)
	westCert := meshCA.issue(t, "west-ingress", x509.ExtKeyUsageServerAuth)
	var westKey, eastKey atomic.Pointer[tls.Certificate]
	westKey.Store(&westCert)
	eastKey.Store(&eastCert)
	westIngress := deploymentProxy(t, "http://"+addresses[2], nil, &westKey)
	eastIngress := deploymentProxy(t, "http://"+addresses[3], nil, &eastKey)

	client := deploymentClient(t, meshCA)
	startWorker := func(name, address, endpoint, store string) {
		t.Helper()
		process := startService(t, work, name, world, "-mesh", configPath, "-node", name,
			"-listen", address, "-advertise", endpoint, "-store", store)
		waitHealthy(t, ctx, name, client, "http://"+address, process)
		waitHealthy(t, ctx, name+" HTTPS endpoint", client, endpoint, process)
	}
	startWorker("west", addresses[2], westIngress.URL, westStore.URL)
	startWorker("east", addresses[3], eastIngress.URL, eastStore.URL)
	cluster := &authorityCluster{t: t, ctx: ctx, client: client, config: config}
	kv, err := authoritykv.NewEtcd([]string{etcdURL}, etcdClient)
	if err != nil {
		t.Fatal(err)
	}
	store, err := authority.New(kv, authority.Namespace(config.World, config.Space))
	if err != nil {
		t.Fatal(err)
	}
	read := func(id foundation.EntityID) authority.Record {
		t.Helper()
		row, err := store.GetActive(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return row
	}

	initial := cluster.spawn(westIngress.URL, "tls-traveler", -8)
	requireAuthority(t, initial, initial.Entity, "west", 1)
	before := read(initial.Entity)
	// East routes to West, then West prepares and commits the handoff to East.
	move := moveRequest("tls-handoff", initial.Entity, 8)
	migrated := cluster.awaitCommand(eastIngress.URL, move)
	requireAuthority(t, migrated, initial.Entity, "east", initial.Epoch+1)
	if migrated.Endpoint != eastIngress.URL {
		t.Fatalf("handoff advertised %q, want %q", migrated.Endpoint, eastIngress.URL)
	}
	requireGeometryStaleWriter(t, cluster, westIngress.URL, before, "tls-stale-authority")
	visible := cluster.awaitView(westIngress.URL, authorityRegion(8), initial.Entity, 8, "", "")
	afterMove := read(initial.Entity)
	if afterMove.Authority != migrated || afterMove.Fencing == "" || afterMove.Fencing == before.Fencing ||
		afterMove.State.ViewVersion != visible.Version || visible.Version != before.State.ViewVersion+1 ||
		visible.Components["forbidden"] != nil {
		t.Fatalf("invalid handoff state or public projection: durable=%+v visible=%+v", afterMove, visible)
	}

	// Terminate pooled sessions and disable resumptions in the proxy so the next
	// Worker request must authenticate the replacement leaf.
	eastKey.Store(&wrongEastCert)
	eastIngress.CloseClientConnections()
	fresh := deploymentClient(t, meshCA)
	var untrusted x509.UnknownAuthorityError
	if err := healthy(ctx, fresh, eastIngress.URL); !errors.As(err, &untrusted) {
		t.Fatalf("unknown ingress CA did not fail TLS verification: %v", err)
	}
	write := haCommand(initial.Entity, "tls-peer-retry", "tls-write", "settled")
	if _, err := cluster.command(ctx, westIngress.URL, write); !httpStatus(err, http.StatusServiceUnavailable) {
		t.Fatalf("write through untrusted peer returned %v, want 503", err)
	}
	blocked := read(initial.Entity)
	if blocked.Authority != afterMove.Authority || blocked.Fencing != afterMove.Fencing ||
		blocked.State.ViewVersion != afterMove.State.ViewVersion || blocked.State.Components["tls-write"].Data != nil {
		t.Fatalf("untrusted peer attempt changed authority or state: %+v", blocked)
	}

	eastKey.Store(&eastCert)
	eastIngress.CloseClientConnections()
	requireAuthority(t, cluster.awaitCommand(westIngress.URL, write), initial.Entity, "east", migrated.Epoch)
	requireAuthority(t, cluster.awaitCommand(eastIngress.URL, write), initial.Entity, "east", migrated.Epoch)
	settled := cluster.awaitView(westIngress.URL, authorityRegion(8), initial.Entity, 8, "tls-write", "settled")
	if settled.Version != visible.Version+1 {
		t.Fatalf("same command advanced the public version from %d to %d", visible.Version, settled.Version)
	}
	var receipts int
	_, err = store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		switch entry.ID {
		case "command:" + write.ID:
			receipts++
		case "command:tls-stale-authority":
			return errors.New("stale writer committed a receipt")
		}
		return nil
	})
	if err != nil || receipts != 1 {
		t.Fatalf("expected one durable retry receipt: count=%d error=%v", receipts, err)
	}
	t.Log("verified client and Peer listener mTLS, two Worker HTTPS ingresses, fenced handoff, remote view, and retry after untrusted ingress")
}

func requireDeploymentMutualTLS(t *testing.T, ctx context.Context, address string, ca deploymentCA, identity tls.Certificate) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	// TLS 1.2 completes server-side client verification before Dial returns.
	// Test the TLS handshake directly so HTTP/2 cannot obscure the alert.
	config := &tls.Config{RootCAs: ca.roots, MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}
	dialer := tls.Dialer{Config: config}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err == nil {
		conn.Close()
		t.Fatalf("authority listener %s accepted an unauthenticated connection", address)
	}
	if !strings.Contains(err.Error(), "tls:") {
		t.Fatalf("authority listener %s did not reject identity at TLS: %v", address, err)
	}
	authenticated := config.Clone()
	authenticated.Certificates = []tls.Certificate{identity}
	dialer.Config = authenticated
	conn, err = dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		t.Fatalf("authority listener %s rejected its authenticated identity: %v", address, err)
	}
	conn.Close()
}

func startTLSAuthority(t *testing.T, ctx context.Context, work, etcd, endpoint, peer string, client *http.Client,
	ca deploymentCA, serverCert, peerCert tls.Certificate,
) {
	t.Helper()
	caPath := writeDeploymentFile(t, work, "etcd-ca.pem", ca.pem)
	certFile, keyFile := writeDeploymentIdentity(t, work, "etcd-client-listener", serverCert)
	peerCertFile, peerKeyFile := writeDeploymentIdentity(t, work, "etcd-peer-listener", peerCert)
	process := startService(t, work, "etcd-tls", etcd, "--name", "authority",
		"--data-dir", filepath.Join(work, "etcd-data"), "--initial-cluster", "authority="+peer,
		"--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
		"--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
		"--cert-file", certFile, "--key-file", keyFile, "--trusted-ca-file", caPath, "--client-cert-auth",
		"--peer-cert-file", peerCertFile, "--peer-key-file", peerKeyFile, "--peer-trusted-ca-file", caPath, "--peer-client-cert-auth",
		"--log-level", "warn")
	waitFor(t, ctx, "etcd mTLS transaction API", func(probeCtx context.Context) error {
		select {
		case <-process.done:
			t.Fatalf("etcd exited before serving TLS requests: %v", process.waitErr)
		default:
		}
		return mesh.Call(probeCtx, client, endpoint, "/v3/kv/range", "", map[string]string{"key": "bm90LXVzZWQ="}, nil)
	})
}

func buildTLSWorld(t *testing.T, ctx context.Context, root, work string, trust []byte) string {
	t.Helper()
	// The Worker uses the normal HTTP transport. Inject fallback trust only
	// into this temporary binary, including when macOS would use Keychain.
	const source = `//go:debug x509usefallbackroots=1

package main

import "crypto/x509"

func init() {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(%q)) {
		panic("invalid TLS acceptance CA")
	}
	x509.SetFallbackRoots(roots)
}
`
	patch := writeDeploymentFile(t, work, "trust.go", []byte(fmt.Sprintf(source, string(trust))))
	overlay, err := json.Marshal(struct{ Replace map[string]string }{
		Replace: map[string]string{filepath.Join(root, "cmd", "worldd", "tls_acceptance_roots.go"): patch},
	})
	if err != nil {
		t.Fatal(err)
	}
	overlayFile := writeDeploymentFile(t, work, "overlay.json", overlay)
	world := filepath.Join(work, "worldd-tls")
	build := exec.CommandContext(ctx, "go", "build", "-overlay", overlayFile, "-o", world, "./cmd/worldd")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build test Worker with ephemeral trust: %v\n%s", err, output)
	}
	return world
}

func deploymentClient(t *testing.T, ca deploymentCA, identities ...tls.Certificate) *http.Client {
	t.Helper()
	client := mesh.NewHTTPClient()
	transport := client.Transport.(*http.Transport)
	transport.Proxy = nil
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: ca.roots, Certificates: identities}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func deploymentProxy(t *testing.T, upstream string, transport http.RoundTripper, certificate *atomic.Pointer[tls.Certificate]) *httptest.Server {
	t.Helper()
	target, err := url.Parse(upstream)
	if err != nil {
		t.Fatal(err)
	}
	proxy := &httputil.ReverseProxy{
		Rewrite:   func(request *httputil.ProxyRequest) { request.SetURL(target) },
		Transport: transport,
	}
	server := httptest.NewUnstartedServer(proxy)
	if certificate == nil {
		server.Start()
	} else {
		server.TLS = &tls.Config{
			Certificates: []tls.Certificate{*certificate.Load()},
			GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
				return &tls.Config{
					MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*certificate.Load()}, SessionTicketsDisabled: true,
				}, nil
			},
		}
		server.StartTLS()
	}
	t.Cleanup(server.Close)
	return server
}

type deploymentCA struct {
	cert  *x509.Certificate
	key   ed25519.PrivateKey
	pem   []byte
	roots *x509.CertPool
}

func newDeploymentCA(t *testing.T, name string) deploymentCA {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	cert := &x509.Certificate{
		SerialNumber: certificateSerial(t), Subject: pkix.Name{CommonName: name},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	return deploymentCA{cert: parsed, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), roots: roots}
}

func (ca deploymentCA) issue(t *testing.T, name string, usage ...x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: certificateSerial(t), Subject: pkix.Name{CommonName: name},
		NotBefore: ca.cert.NotBefore, NotAfter: ca.cert.NotAfter,
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, DNSNames: []string{"localhost"},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usage,
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, ca.cert, pub, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func certificateSerial(t *testing.T) *big.Int {
	t.Helper()
	number, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	return number.Add(number, big.NewInt(1))
}

func writeDeploymentIdentity(t *testing.T, work, name string, identity tls.Certificate) (cert, key string) {
	t.Helper()
	pkcs8, err := x509.MarshalPKCS8PrivateKey(identity.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	return writeDeploymentFile(t, work, name+".crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: identity.Certificate[0]})),
		writeDeploymentFile(t, work, name+".key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}))
}

func writeDeploymentFile(t *testing.T, work, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(work, name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
