package distributed_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func TestNativeStandbyProbeFencesReachableSourceStore(t *testing.T) {
	const grace = 750 * time.Millisecond
	var relay *standbyHealthRelay
	ha := startHAClusterWithWestAdvertiser(t, func(source string) string {
		relay = startStandbyHealthRelay(t, source)
		return relay.endpoint
	}, func(config *mesh.Config) {
		configureLeaseFailover(config)
		config.MemberLeaseTTL = 24 * time.Second
		config.StandbyFailureProbeGrace = grace
		config.DurableStickyOwnership = true
		config.StickyMotionPages, config.StickyMotionMarkerDelta = true, true
		config.ScopedWorkIndex, config.RevisionedWorkIndex = true, true
		setGuardedMotionPageV2(config, true)
	})
	c := ha.authorityCluster
	ctx, cancel := context.WithTimeout(c.ctx, 40*time.Second)
	defer cancel()
	kv, _ := failoverStore(t, c.config, strings.Split(ha.endpoints(), ","))
	namespace := authority.Namespace(c.config.World, c.config.Space)
	store, err := authority.OpenExistingMotionPageTopology(ctx, kv, namespace)
	if err != nil {
		t.Fatal(err)
	}
	part := base64.RawURLEncoding.EncodeToString
	prefix := "authority/" + part([]byte(namespace)) + "/"
	publication := startMatchingEtcdPutGate(t, ha.members[0].clientURL, func(key string) bool {
		return strings.HasPrefix(key, prefix+"topology-changes/")
	}, 0, false)
	t.Cleanup(publication.allow)
	publication.armed.Store(true)
	addresses := authorityAddresses(t, 2)
	spare, metrics := "http://"+addresses[0], "http://"+addresses[1]
	startService(t, c.work, "early-probe-standby", c.world,
		"-mesh", c.configPath, "-node", "spare-west", "-listen", addresses[0], "-advertise", spare,
		"-directory", c.directory, "-store", publication.endpoint, "-ops-listen", addresses[1])
	ha.awaitStatus(spare, "/readyz", http.StatusOK)
	source, err := store.Member(ctx, "west")
	if err != nil || source.Endpoint != relay.endpoint {
		t.Fatalf("original Worker did not register the probe origin: %+v %v", source, err)
	}
	target, err := store.Member(ctx, "spare-west")
	if err != nil || target.Endpoint != spare {
		t.Fatalf("standby did not register its real endpoint: %+v %v", target, err)
	}
	memberKey := prefix + "members/" + part([]byte(source.Node))
	sourceLease, found, err := kv.Get(ctx, memberKey)
	if err != nil || !found || sourceLease.LeaseID == 0 {
		t.Fatalf("load original lease: found=%t error=%v", found, err)
	}
	initial, err := store.TopologyState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	original := c.spawn(c.west, "early-probe-subject", -8)
	id := original.Entity
	relay.next(t, ctx, relay.healthy)

	// A response, including HTTP 503, proves transport reachability.
	relay.mode.Store(standbyProbeRespond503)
	first503 := relay.next(t, ctx, relay.responded503)
	for last503 := first503; last503.Sub(first503) < grace; {
		last503 = relay.next(t, ctx, relay.responded503)
	}
	checkpoint := haCommand(id, "probe-503-source-write", "before-fence", "recorded")
	requireAuthority(t, c.awaitCommand(c.west, checkpoint), id, source.Node, original.Epoch)
	before := failoverRecord(t, ctx, store, id)
	if layout, err := store.TopologyState(ctx); err != nil || layout.Revision != initial.Revision {
		t.Fatalf("HTTP 503 changed the published authority: %+v %v", layout, err)
	}
	if same, found, err := kv.Get(ctx, memberKey); err != nil || !found ||
		same.Revision != sourceLease.Revision || same.LeaseID != sourceLease.LeaseID {
		t.Fatalf("HTTP 503 changed the source registration: found=%t error=%v", found, err)
	}
	if err := checkStandbyEarlyFenceCounter(ctx, c.client, metrics, "0"); err != nil {
		t.Fatal(err)
	}

	// Only the advertised GET /healthz loses transport. Direct source HTTP
	// and all real etcd links stay available.
	relay.mode.Store(standbyProbeAbortTransport)
	firstAbort := relay.next(t, ctx, relay.aborted)
	select {
	case <-publication.reached:
	case <-ctx.Done():
		t.Fatal("standby did not reach held publication after probe loss")
	}
	if elapsed := time.Since(firstAbort); elapsed < grace {
		t.Fatalf("standby skipped its continuous probe grace: %v", elapsed)
	}
	ha.awaitStatus(c.west, "/healthz", http.StatusOK)
	if err := kv.KeepAlive(ctx, sourceLease.LeaseID); err != nil {
		t.Fatalf("original lease expired or its store was unreachable: %v", err)
	}
	if _, found, err := kv.Get(ctx, memberKey); err != nil || found {
		t.Fatalf("reservation did not remove the exact original registration: found=%t error=%v", found, err)
	}
	if layout, err := store.TopologyState(ctx); err != nil || layout.Topology.Version != initial.Topology.Version {
		t.Fatalf("standby already published before the final compare: %+v %v", layout, err)
	}
	if _, err := store.GetActive(ctx, id); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("a prepared standby row was writable before topology publication: %v", err)
	}
	originalIdentity := mesh.Identity{Node: source.Node, Incarnation: source.Incarnation}
	if _, err := store.Commit(ctx, originalIdentity, before, authority.Update{State: before.State}); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("original store writer escaped fencing with its lease still alive: %v", err)
	}
	retry := haCommand(id, "probe-retired-source-write", "after-fence", "applied-once")
	stale := mesh.RoutedCommandV2{Authority: before.Authority, Fencing: before.Fencing, Request: retry}
	err = mesh.Call(ctx, c.client, c.west, "/internal/v2/command", c.config.Secret, stale, nil)
	var rejected *mesh.HTTPError
	if !errors.As(err, &rejected) || rejected.Status != http.StatusConflict || rejected.Code != "stale_authority" {
		t.Fatalf("live original Worker did not explicitly reject obsolete authority: %v", err)
	}
	publication.allow()
	waitFor(t, ctx, "exact standby authority after releasing publication", func(ctx context.Context) error {
		current, err := store.GetActive(ctx, id)
		if err != nil {
			return err
		}
		if current.Authority.Epoch != original.Epoch+1 || current.Authority.Node != target.Node ||
			current.Authority.Incarnation != target.Incarnation || current.Authority.Endpoint != target.Endpoint ||
			current.Authority.Cell != original.Cell || current.Fencing == before.Fencing ||
			current.State.ViewVersion != before.State.ViewVersion {
			return fmt.Errorf("unexpected successor authority %+v", current.Authority)
		}
		return nil
	})
	current, err := store.TopologyState(ctx)
	published := slices.Clone(initial.Topology.Assignments)
	for i := range published {
		if published[i].Cell == source.Cell {
			published[i].Node = target.Node
		}
	}
	if err != nil || current.Topology.Version != initial.Topology.Version+1 ||
		current.Topology.EffectiveGeometryVersion() != initial.Topology.EffectiveGeometryVersion() ||
		current.Topology.ChangeID == "" || !slices.Equal(current.Topology.Assignments, published) {
		t.Fatalf("standby changed more than the owner of its Cell: %+v %v", current, err)
	}
	inspect := func() authority.OperationInspection {
		t.Helper()
		got, err := store.InspectOperations(ctx, id, []string{"command:" + checkpoint.ID, "command:" + retry.ID})
		if err != nil || len(got.Receipts) != 2 {
			t.Fatalf("inspect exact durable receipts: %+v %v", got, err)
		}
		return got
	}
	beforeRetry := inspect()
	if old, absent := beforeRetry.Receipts[0], beforeRetry.Receipts[1]; !old.Found || old.Owner != source.Node ||
		old.Epoch != original.Epoch || old.Outcome != authority.Applied || absent.Found {
		t.Fatalf("original acknowledged or fenced command receipt changed: %+v", beforeRetry.Receipts)
	}
	requireAuthority(t, c.awaitCommand(spare, retry), id, target.Node, original.Epoch+1)
	applied := inspect()
	if fresh := applied.Receipts[1]; !fresh.Found || fresh.Owner != target.Node || fresh.Epoch != original.Epoch+1 ||
		fresh.Outcome != authority.Applied || applied.ViewVersion != beforeRetry.ViewVersion+1 {
		t.Fatalf("the retried command did not settle at the successor: %+v", applied)
	}
	requireAuthority(t, c.awaitCommand(spare, retry), id, target.Node, original.Epoch+1)
	if replay := inspect(); replay.RecordRevision != applied.RecordRevision || replay.Version != applied.Version ||
		!slices.Equal(replay.Receipts, applied.Receipts) || replay.Receipts[0] != beforeRetry.Receipts[0] {
		t.Fatalf("command replay changed state or durable receipt: first=%+v replay=%+v", applied, replay)
	}
	if err := store.AttachLeased(ctx, source, sourceLease.LeaseID); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("the original incarnation enrolled again on its still-live lease: %v", err)
	}
	awaitWorkerLeaseExit(t, ctx, c.westProcess, filepath.Join(c.work, "west.log"))
	waitFor(t, ctx, "one confirmed early fence", func(ctx context.Context) error {
		return checkStandbyEarlyFenceCounter(ctx, c.client, metrics, "1")
	})
	t.Logf("fenced live source %s while lease renewal succeeded, source self-retired, and successor %s published one receipt at epoch %d",
		source.Node, target.Node, applied.Epoch)
}

const (
	standbyProbeRespond503 = iota + 1
	standbyProbeAbortTransport
)

type standbyHealthRelay struct {
	endpoint                       string
	mode                           atomic.Uint32
	healthy, responded503, aborted chan time.Time
}

func startStandbyHealthRelay(t *testing.T, source string) *standbyHealthRelay {
	t.Helper()
	upstream, err := url.Parse(source)
	if err != nil {
		t.Fatal(err)
	}
	reverse := httputil.NewSingleHostReverseProxy(upstream)
	relay := &standbyHealthRelay{
		healthy: make(chan time.Time, 32), responded503: make(chan time.Time, 32), aborted: make(chan time.Time, 32),
	}
	record := func(samples chan time.Time) {
		select {
		case samples <- time.Now():
		default:
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
			switch relay.mode.Load() {
			case standbyProbeRespond503:
				record(relay.responded503)
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			case standbyProbeAbortTransport:
				record(relay.aborted)
				panic(http.ErrAbortHandler)
			default:
				record(relay.healthy)
			}
		}
		reverse.ServeHTTP(w, r)
	}))
	relay.endpoint = server.URL
	t.Cleanup(server.Close)
	return relay
}

func (relay *standbyHealthRelay) next(t *testing.T, ctx context.Context, samples <-chan time.Time) time.Time {
	t.Helper()
	select {
	case sample := <-samples:
		return sample
	case <-ctx.Done():
		t.Fatalf("probe relay %s did not receive a health observation: %v", relay.endpoint, ctx.Err())
		return time.Time{}
	}
}

func checkStandbyEarlyFenceCounter(ctx context.Context, client *http.Client, endpoint, want string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/metrics", nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("standby metrics returned %s", res.Status)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return err
	}
	if !bytes.Contains(raw, []byte("\ndwe_world_standby_early_fence_total "+want+"\n")) {
		return fmt.Errorf("standby early fence counter did not equal %s", want)
	}
	return nil
}
