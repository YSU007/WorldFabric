// Command loadedrecovery verifies fencing in an isolated loopback recovery drill.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	worldPrefix         = "dwe-linux-recovery-"
	operationTimeout    = 20 * time.Second
	handshakeTimeout    = 3 * time.Minute
	maxHandshakeTimeout = 10 * time.Minute
)

type armedEvidence struct {
	Status         string             `json:"status"`
	Node           foundation.NodeID  `json:"node"`
	Epoch          foundation.Epoch   `json:"epoch"`
	RecordRevision int64              `json:"record_revision"`
	Placement      *placementEvidence `json:"placement,omitempty"`
}

type fenceEvidence struct {
	Status                         string             `json:"status"`
	Source                         foundation.NodeID  `json:"source"`
	Successor                      foundation.NodeID  `json:"successor"`
	Cell                           foundation.CellID  `json:"cell"`
	SourceEpoch                    foundation.Epoch   `json:"source_epoch"`
	SuccessorEpoch                 foundation.Epoch   `json:"successor_epoch"`
	SourceRecordRevision           int64              `json:"source_record_revision"`
	SuccessorRecordRevision        int64              `json:"successor_record_revision"`
	IncarnationChanged             bool               `json:"incarnation_changed"`
	FenceChanged                   bool               `json:"fence_changed"`
	SuccessorBoundToPrearmedMember bool               `json:"successor_bound_to_prearmed_member"`
	HeldStatePreserved             bool               `json:"held_state_preserved"`
	StaleStoreWriteFenced          bool               `json:"stale_store_write_fenced"`
	StalePeerHTTPStatus            int                `json:"stale_peer_http_status"`
	StalePeerErrorCode             string             `json:"stale_peer_error_code"`
	StaleReceiptAbsent             bool               `json:"stale_receipt_absent"`
	RecordUnchanged                bool               `json:"record_unchanged"`
	Placement                      *placementEvidence `json:"placement,omitempty"`
	SourceMemberExpired            bool               `json:"source_member_expired,omitempty"`
}

type verifier struct {
	assignment mesh.Assignment
	config     mesh.Config
	successor  foundation.NodeID
	entity     foundation.EntityID
	store      *authority.Store
	client     *http.Client
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, input io.Reader, output io.Writer) error {
	flags := flag.NewFlagSet("loadedrecovery", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("mesh", "", "private mesh config")
	id := flags.Uint64("entity", 0, "held fixture player")
	source := flags.String("source", "", "primary node")
	successor := flags.String("successor", "", "configured standby node")
	fixtureTimer := flags.String("fixture-timer", "", "optional original timer ID in the loaded placement drill")
	handshake := flags.Duration("handshake-timeout", handshakeTimeout, "maximum wait for the operator's fault confirmation")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *configPath == "" || *id == 0 || *source == "" || *successor == "" || *source == *successor {
		return errors.New("usage: loadedrecovery -mesh PATH -entity ID -source NODE -successor NODE")
	}
	if *handshake <= 0 || *handshake > maxHandshakeTimeout {
		return errors.New("invalid fault confirmation timeout")
	}
	config, err := mesh.LoadConfig(*configPath)
	if err != nil {
		return errors.New("could not read fixture mesh configuration")
	}
	beforeCtx, cancel := context.WithTimeout(ctx, operationTimeout)
	v, err := newVerifier(beforeCtx, config, foundation.EntityID(*id), foundation.NodeID(*source), foundation.NodeID(*successor))
	if err != nil {
		cancel()
		return err
	}
	defer v.client.CloseIdleConnections()
	before, standby, topologyVersion, err := v.capture(beforeCtx)
	var armedPlacement *placementEvidence
	var timer authority.Timer
	if err == nil && *fixtureTimer != "" {
		var row authority.Record
		var placement placementEvidence
		row, placement, err = v.inspectPlacement(beforeCtx, *fixtureTimer)
		if err == nil {
			timer, err = pendingPlacementTimer(row, placement, *fixtureTimer)
		}
		if err == nil && (!reflect.DeepEqual(row, before) || placement.RouteVersion != topologyVersion) {
			err = errors.New("placement snapshot does not match the armed authority")
		}
		armedPlacement = &placement
	}
	cancel()
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(output)
	if err := encoder.Encode(armedEvidence{Status: "armed", Node: before.Authority.Node,
		Epoch: before.Authority.Epoch, RecordRevision: before.Revision, Placement: armedPlacement}); err != nil {
		return errors.New("could not publish arming evidence")
	}

	waitCtx, cancel := context.WithTimeout(ctx, *handshake)
	err = waitAfter(waitCtx, input)
	cancel()
	if err != nil {
		return err
	}
	afterCtx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	evidence, err := v.verify(afterCtx, before, standby, topologyVersion)
	if err != nil {
		return err
	}
	var active authority.Record
	if armedPlacement != nil {
		var placement placementEvidence
		active, placement, err = v.inspectPlacement(afterCtx, *fixtureTimer)
		if err != nil {
			return err
		}
		pending, err := pendingPlacementTimer(active, placement, *fixtureTimer)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(pending, timer) || active.Revision != evidence.SuccessorRecordRevision ||
			placement.SpatialCell != armedPlacement.SpatialCell || placement.GeometryVersion != armedPlacement.GeometryVersion ||
			placement.Operations.Receipts[0] != armedPlacement.Operations.Receipts[0] {
			return errors.New("successor changed the original timer or spatial placement")
		}
		evidence.Placement = &placement
		evidence.SourceMemberExpired = true
	}
	if err := encoder.Encode(evidence); err != nil {
		return errors.New("could not publish fence evidence")
	}
	if armedPlacement == nil {
		return nil
	}
	settlementCtx, stop := context.WithDeadline(ctx, timer.At.Add(12*time.Second))
	defer stop()
	settled, err := v.awaitSettlement(settlementCtx, timer, active)
	if err != nil {
		return err
	}
	return encoder.Encode(settled)
}

func newVerifier(ctx context.Context, config mesh.Config, id foundation.EntityID, source, successor foundation.NodeID) (*verifier, error) {
	if !strings.HasPrefix(string(config.World), worldPrefix) || len(config.World) == len(worldPrefix) ||
		config.MemberLeaseTTL <= 0 || len(config.StoreEndpoints) == 0 ||
		!allLoopback(config.StoreEndpoints) {
		return nil, errors.New("fixture needs a synthetic recovery world, membership leases and numeric loopback stores")
	}
	index := slices.IndexFunc(config.Assignments, func(a mesh.Assignment) bool { return a.Node == source })
	if index < 0 {
		return nil, errors.New("source is outside the assigned fixture layout")
	}
	assignment := config.Assignments[index]
	if !slices.ContainsFunc(config.Standby, func(n mesh.Standby) bool { return n.Node == successor && n.Cell == assignment.Cell }) {
		return nil, errors.New("successor is outside the configured source Cell standby set")
	}
	// Never send an authority credential through an environment proxy or a redirect.
	client := &http.Client{
		Transport:     &http.Transport{},
		Timeout:       4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	kv, err := authoritykv.NewEtcd(config.StoreEndpoints, client)
	if err != nil {
		return nil, errors.New("could not configure fixture coordination backend")
	}
	namespace := authority.Namespace(config.World, config.Space)
	var store *authority.Store
	if config.StickyMotionPages {
		store, err = authority.OpenExistingMotionPageTopology(ctx, kv, namespace)
	} else {
		store, err = authority.New(kv, namespace)
	}
	if err != nil {
		return nil, errors.New("could not select fixture authority namespace")
	}
	return &verifier{assignment: assignment, config: config, successor: successor, entity: id, store: store, client: client}, nil
}

func allLoopback(endpoints []string) bool {
	for _, endpoint := range endpoints {
		value, err := url.Parse(endpoint)
		if err != nil || !mesh.ValidEndpoint(endpoint) {
			return false
		}
		address, err := netip.ParseAddr(value.Hostname())
		if err != nil || !address.IsLoopback() || address.Zone() != "" {
			return false
		}
		port, err := strconv.ParseUint(value.Port(), 10, 16)
		if err != nil || port == 0 {
			return false
		}
	}
	return true
}

func waitAfter(ctx context.Context, input io.Reader) error {
	reply := make(chan bool, 1)
	go func() {
		line, err := bufio.NewReaderSize(input, 16).ReadSlice('\n')
		reply <- err == nil && string(line) == "after\n"
	}()
	select {
	case valid := <-reply:
		if valid {
			return nil
		}
		return errors.New("expected after command on fixture pipe")
	case <-ctx.Done():
		return errors.New("fixture handshake expired or was interrupted")
	}
}

func (v *verifier) capture(ctx context.Context) (authority.Record, mesh.Member, uint64, error) {
	version, err := v.layoutVersion(ctx, v.assignment.Node)
	if err != nil {
		return authority.Record{}, mesh.Member{}, 0, err
	}
	primary, err := v.store.Member(ctx, v.assignment.Node)
	if err != nil || primary.Cell != v.assignment.Cell || primary.Incarnation == "" {
		return authority.Record{}, mesh.Member{}, 0, errors.New("fixture primary is not registered")
	}
	standby, err := v.store.Member(ctx, v.successor)
	if err != nil || standby.Cell != v.assignment.Cell || standby.Incarnation == "" ||
		standby.Incarnation == primary.Incarnation ||
		strings.TrimSuffix(standby.Endpoint, "/") == strings.TrimSuffix(primary.Endpoint, "/") ||
		!allLoopback([]string{primary.Endpoint, standby.Endpoint}) {
		return authority.Record{}, mesh.Member{}, 0, errors.New("fixture standby does not match a distinct numeric loopback member")
	}
	if !v.ready(ctx, primary.Endpoint) || !v.ready(ctx, standby.Endpoint) {
		return authority.Record{}, mesh.Member{}, 0, errors.New("fixture primary or standby is not ready")
	}
	before, err := v.store.GetActive(ctx, v.entity)
	if err != nil || !boundTo(before.Authority, primary) || before.Authority.Epoch == 0 ||
		before.Authority.Epoch == math.MaxUint64 || before.Fencing == "" || before.Deleted ||
		before.State.Velocity != (foundation.Vec2{}) || before.Revision <= 0 {
		return authority.Record{}, mesh.Member{}, 0, errors.New("fixture player is not held under the active primary")
	}
	return before, standby, version, nil
}

func (v *verifier) verify(ctx context.Context, before authority.Record, standby mesh.Member, previousTopology uint64) (fenceEvidence, error) {
	version, err := v.layoutVersion(ctx, v.successor)
	if err != nil || version <= previousTopology {
		return fenceEvidence{}, errors.New("standby topology did not publish at a newer version")
	}
	live, err := v.store.Member(ctx, v.successor)
	if err != nil || live != standby || !v.ready(ctx, standby.Endpoint) {
		return fenceEvidence{}, errors.New("recovered standby differs from the prearmed member or is unavailable")
	}
	if _, err := v.store.Member(ctx, v.assignment.Node); !errors.Is(err, authority.ErrNoMember) {
		return fenceEvidence{}, errors.New("former primary has not left live membership")
	}
	current, err := v.store.GetActive(ctx, v.entity)
	if err != nil || current.Deleted || !boundTo(current.Authority, live) ||
		current.Authority.Epoch != before.Authority.Epoch+1 || current.Revision <= before.Revision ||
		current.Fencing == "" || current.Fencing == before.Fencing ||
		current.Authority.Incarnation == before.Authority.Incarnation ||
		!reflect.DeepEqual(current.State, before.State) || !reflect.DeepEqual(current.Timers, before.Timers) {
		return fenceEvidence{}, errors.New("successor did not preserve held state with advanced authority")
	}

	probe, err := v.staleWrites(ctx, before, current)
	if err != nil {
		return fenceEvidence{}, err
	}
	return fenceEvidence{
		Status: "passed", Source: before.Authority.Node, Successor: current.Authority.Node, Cell: current.Authority.Cell,
		SourceEpoch: before.Authority.Epoch, SuccessorEpoch: current.Authority.Epoch,
		SourceRecordRevision: before.Revision, SuccessorRecordRevision: current.Revision,
		IncarnationChanged: true, FenceChanged: true, SuccessorBoundToPrearmedMember: true, HeldStatePreserved: true,
		StaleStoreWriteFenced: true, StalePeerHTTPStatus: probe.Status, StalePeerErrorCode: probe.Code,
		StaleReceiptAbsent: true, RecordUnchanged: true,
	}, nil
}

func (v *verifier) layoutVersion(ctx context.Context, node foundation.NodeID) (uint64, error) {
	topology, err := v.store.Topology(ctx)
	if err != nil || topology.Bounds != v.config.Bounds || !slices.ContainsFunc(topology.Assignments, func(a mesh.Assignment) bool {
		return a.Cell == v.assignment.Cell && a.Node == node && a.Bounds == v.assignment.Bounds
	}) {
		return 0, errors.New("durable topology does not match the fixture Cell")
	}
	return topology.Version, nil
}

func (v *verifier) ready(ctx context.Context, endpoint string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(endpoint, "/")+"/readyz", nil)
	if err != nil {
		return false
	}
	res, err := v.client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	return res.StatusCode == http.StatusOK
}

func boundTo(a mesh.Authority, member mesh.Member) bool {
	return a.Node == member.Node && a.Cell == member.Cell && a.Incarnation == member.Incarnation && a.Endpoint == member.Endpoint
}

func (v *verifier) staleWrites(ctx context.Context, before, current authority.Record) (*mesh.HTTPError, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, errors.New("could not allocate a unique probe operation")
	}
	id := "loaded-recovery-" + hex.EncodeToString(nonce[:])
	cmd := entity.Command{Target: v.entity, Kind: entity.SetComponent, Key: id,
		Component: entity.Component{Data: []byte("stale write probe")}}
	// Use the retired identity against the canonical persistence boundary.
	retired, err := entity.Restore(before.State)
	if err != nil || retired.Apply(cmd) != nil {
		return nil, errors.New("could not construct the stale storage write")
	}
	actor := mesh.Identity{Node: before.Authority.Node, Incarnation: before.Authority.Incarnation}
	change := authority.Update{State: retired.Snapshot(), Timers: before.Timers}
	if _, err := v.store.Commit(ctx, actor, before, change); !errors.Is(err, authority.ErrFenced) ||
		errors.Is(err, authority.ErrPlacementMode) {
		return nil, errors.New("retired storage writer did not receive a fencing rejection")
	}

	// Match the new routing identity while keeping the old fence. This passes
	// the receiving Worker's routing gate and tests its command fencing.
	request := mesh.RoutedCommandV2{Authority: current.Authority, Fencing: before.Fencing,
		Request: mesh.CommandRequest{ID: id, Command: cmd}}
	err = mesh.Call(ctx, v.client, current.Authority.Endpoint, "/internal/v2/command", v.config.Secret, request, nil)
	var failure *mesh.HTTPError
	if !errors.As(err, &failure) || failure.Status != http.StatusConflict || failure.Code != "stale_authority" {
		return nil, errors.New("successor did not reject the historical fence as stale")
	}
	result, err := v.store.InspectOperations(ctx, v.entity, []string{"command:" + id})
	if err != nil || result.RecordRevision != current.Revision || len(result.Receipts) != 1 || result.Receipts[0].Found {
		return nil, errors.New("stale writes changed the canonical record or persisted a receipt")
	}
	return failure, nil
}
