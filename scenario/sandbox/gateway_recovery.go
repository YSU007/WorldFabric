package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/protocol/mesh"
	"distributed_world_engine/scenario"
)

type GatewaySessionReport struct {
	BeforeSequence      uint64 `json:"beforeSequence,string"`
	RecoveredSequence   uint64 `json:"recoveredSequence,string,omitempty"`
	ReconnectedSequence uint64 `json:"reconnectedSequence,string,omitempty"`
	FaultHTTPStatus     int    `json:"faultHttpStatus,omitempty"`
	ReceiptsRetained    int    `json:"receiptsRetained,omitempty"`
	TransportReopened   bool   `json:"transportReopened,omitempty"`
	ObserverReset       uint64 `json:"observerResetSequence,string,omitempty"`
}

func (r GatewaySessionReport) measurements() []scenario.Measurement {
	values := []struct {
		name  string
		value uint64
		unit  string
	}{
		{"gateway.position_sequence.before", r.BeforeSequence, "sequence"},
		{"gateway.position_sequence.recovered", r.RecoveredSequence, "sequence"},
		{"gateway.position_sequence.reconnected", r.ReconnectedSequence, "sequence"},
		{"gateway.input.fault_status", uint64(r.FaultHTTPStatus), "http_status"},
		{"gateway.receipts.retained", uint64(r.ReceiptsRetained), "receipts"},
		{"gateway.observer.reset_sequence", r.ObserverReset, "sequence"},
	}
	measurements := make([]scenario.Measurement, 0, len(values))
	for _, value := range values {
		if value.value != 0 {
			measurements = append(measurements, scenario.Measurement{Name: value.name,
				Value: strconv.FormatUint(value.value, 10), Unit: value.unit, Source: "sandbox.gateway-session"})
		}
	}
	return measurements
}

type gatewayRun struct {
	*recoveryRun
	session        gateway.JoinResponse
	ack            uint64
	sequence       uint64
	position       foundation.Vec2
	originalInputs map[string]authority.JournalEntry
}

var gatewayWalk = profile.InputRequest{ID: "chaos-gateway-pre-failure-move", Velocity: foundation.Vec2{X: 1}}
var gatewayStop = profile.InputRequest{ID: "chaos-gateway-pre-failure-stop"}
var gatewayResume = profile.InputRequest{ID: "chaos-gateway-recovered-input"}

func (r *gatewayRun) execution() scenario.Execution {
	execution := r.recoveryRun.execution()
	execution.Steps = []scenario.Step{
		{ID: "environment", Name: "start isolated Storage, Workers and Gateway", Kind: scenario.Setup, Execute: r.start},
		{ID: "join", Name: "join the Gateway and acknowledge the original player view", Kind: scenario.Command, Execute: r.join},
		{ID: "standby", Name: "check the registered Standby and two acknowledged inputs", Kind: scenario.Setup, Execute: r.checkpoint},
		{ID: "kill-worker", Name: "crash the managed primary Worker", Kind: scenario.Command, Execute: r.crash},
		{ID: "gateway-outage", Name: "observe unavailable Gateway input while the Gateway still responds", Kind: scenario.AssertionStep, Execute: r.checkUnavailable},
		{ID: "takeover", Name: "wait for durable Standby promotion", Kind: scenario.Await, Execute: r.waitPromotion},
		{ID: "gateway-resume", Name: "resume the original Gateway session and verify durable input deduplication", Kind: scenario.AssertionStep, Execute: r.resume},
		{ID: "gateway-reconnect", Name: "reconnect the same client session over a fresh HTTP transport", Kind: scenario.AssertionStep, Execute: r.reconnect},
		{ID: "gateway-observer-resync", Name: "request a fresh observer baseline on the same Gateway session", Kind: scenario.AssertionStep, Execute: r.resyncObserver},
		{ID: "takeover-events", Name: "match real membership loss and takeover events", Kind: scenario.AssertionStep, Execute: r.checkPromotionEvents},
	}
	return execution
}

func (r *gatewayRun) start(ctx context.Context) error {
	if !r.binaries.hasGateway {
		return fmt.Errorf("%w: managed gatewayd binary", scenario.ErrUnsupported)
	}
	if err := r.recoveryRun.start(ctx); err != nil {
		return err
	}
	c := r.cluster
	addresses, err := c.reserveAddresses(1)
	if err != nil {
		return err
	}
	c.gatewayAddr = addresses[0]
	var secret [16]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return err
	}
	credential := filepath.Join(c.dir, "gateway-join")
	if err := os.WriteFile(credential, []byte(hex.EncodeToString(secret[:])), 0600); err != nil {
		return err
	}
	c.gateway, err = c.start("gateway", gatewayBin, []string{c.gatewayAddr}, "-listen", c.gatewayAddr, "-mesh", c.configPath,
		"-worlds", "http://"+c.west.gameAddr+",http://"+c.east.gameAddr, "-join-token-file", credential)
	if err != nil {
		return err
	}
	return c.wait(ctx, c.gateway, func(probe context.Context) error {
		return c.checkStatus(probe, "http://"+c.gatewayAddr+"/healthz")
	})
}

func (r *gatewayRun) join(ctx context.Context) error {
	c := r.cluster
	var err error
	r.caps, err = c.west.client.Capabilities(ctx)
	if err != nil {
		return err
	}
	credential, err := os.ReadFile(filepath.Join(c.dir, "gateway-join"))
	if err != nil {
		return err
	}
	join := profile.JoinRequest{Name: "sandbox-recovery-player", Position: foundation.Vec2{X: -8}}
	origin := "http://" + c.gatewayAddr
	if err := mesh.Call(ctx, c.http, origin, "/v1/join", string(credential), join, &r.session); err != nil {
		return err
	}
	if r.session.Token == "" || r.session.Entity == 0 {
		return errors.New("Gateway join did not provide an authenticated player")
	}
	r.entity, r.evidence.EntityID = r.session.Entity, r.session.Entity
	for _, input := range []profile.InputRequest{gatewayWalk, gatewayStop} {
		if err := r.input(ctx, input); err != nil {
			return err
		}
	}
	player, err := c.west.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil {
		return err
	}
	if player.AuthorityWorker != c.west.id || player.Epoch == 0 {
		return errors.New("player is not owned by the managed primary")
	}
	r.result.BeforeEpoch, r.position = player.Epoch, player.Position
	r.result.GatewaySession = &GatewaySessionReport{}
	if err := c.wait(ctx, c.gateway, func(probe context.Context) error {
		return r.observe(probe, c.http)
	}); err != nil {
		return err
	}
	if r.ack == 0 {
		return errors.New("Gateway did not publish the original reliable view")
	}
	r.result.GatewaySession.BeforeSequence = r.sequence
	return nil
}

func (r *gatewayRun) checkpoint(ctx context.Context) error {
	if err := r.startStandby(ctx); err != nil {
		return err
	}
	var err error
	r.originalInputs, err = r.receipts(ctx)
	if err != nil {
		return err
	}
	if len(r.originalInputs) != 2 {
		return fmt.Errorf("expected two durable input receipts, got %d", len(r.originalInputs))
	}
	return nil
}

func (r *gatewayRun) checkUnavailable(ctx context.Context) error {
	c := r.cluster
	var status *mesh.HTTPError
	if err := r.input(ctx, gatewayResume); !errors.As(err, &status) || status.Status != http.StatusServiceUnavailable {
		return fmt.Errorf("expected a retryable Gateway input response after Worker loss: %v", err)
	}
	if err := c.checkStatus(ctx, "http://"+c.gatewayAddr+"/healthz"); err != nil {
		return err
	}
	now := time.Now()
	at := now.UTC()
	r.result.DetectedAt, r.result.DetectionNS = &at, uint64(now.Sub(r.stopped))
	r.result.GatewaySession.FaultHTTPStatus = status.Status
	return nil
}

func (r *gatewayRun) resume(ctx context.Context) error {
	c := r.cluster
	if err := c.wait(ctx, c.gateway, func(probe context.Context) error {
		return r.observe(probe, c.http)
	}); err != nil {
		return err
	}
	if err := c.wait(ctx, c.gateway, func(probe context.Context) error {
		return r.input(probe, gatewayResume)
	}); err != nil {
		return err
	}
	now := time.Now()
	at := now.UTC()
	r.result.RecoveredAt, r.result.OutageNS = &at, uint64(now.Sub(r.stopped))
	r.result.GatewaySession.RecoveredSequence = r.sequence
	player, err := c.spare.client.Entity(ctx, c.config.World, c.config.Space, r.entity)
	if err != nil {
		return err
	}
	if player.AuthorityWorker != c.spare.id || player.Epoch != r.result.BeforeEpoch+1 || player.Position != r.position {
		return errors.New("recovered Gateway view disagrees with the promoted authority")
	}
	r.result.AfterEpoch = player.Epoch
	receipts, err := r.receipts(ctx)
	if err != nil {
		return err
	}
	for id, original := range r.originalInputs {
		if !reflect.DeepEqual(receipts[id], original) {
			return errors.New("a pre-fault Gateway input receipt changed")
		}
	}
	if len(receipts) != 3 {
		return errors.New("Gateway recovery did not commit exactly one new input")
	}
	if err := r.input(ctx, gatewayWalk); err != nil {
		return err
	}
	replayed, err := r.receipts(ctx)
	if err != nil || !reflect.DeepEqual(receipts, replayed) {
		return errors.New("Gateway replay changed a durable input receipt")
	}
	r.result.GatewaySession.ReceiptsRetained = len(r.originalInputs)
	return nil
}

func (r *gatewayRun) reconnect(ctx context.Context) error {
	c := r.cluster
	c.transport.CloseIdleConnections()
	transport := c.transport.Clone()
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: c.http.Timeout, CheckRedirect: c.http.CheckRedirect}
	fresh := make(chan bool, 1)
	observed := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			select {
			case fresh <- !info.Reused:
			default:
			}
		},
	})
	if err := r.observe(observed, client); err != nil {
		return err
	}
	select {
	case reopened := <-fresh:
		if !reopened {
			return errors.New("reconnect reused a connection")
		}
	default:
		return errors.New("no Gateway HTTP transport observed")
	}
	r.result.GatewaySession.ReconnectedSequence = r.sequence
	r.result.GatewaySession.TransportReopened = true
	return nil
}

func (r *gatewayRun) resyncObserver(ctx context.Context) error {
	c := r.cluster
	var view gateway.ObserveResponse
	if err := mesh.Call(ctx, c.http, "http://"+c.gatewayAddr, "/v1/observe", r.session.Token,
		gateway.ObserveRequest{Ack: r.ack, Resync: true}, &view); err != nil {
		return err
	}
	if view.Reliable == nil || !view.Reliable.Reset || view.Reliable.Sequence <= r.ack || view.PositionSequence <= r.sequence {
		return errors.New("explicit player resync did not publish a new reliable baseline")
	}
	for _, update := range view.Positions {
		if update.Entity == r.entity && foundation.Vec2(update.Position) == r.position {
			r.result.GatewaySession.ObserverReset = view.Reliable.Sequence
			return nil
		}
	}
	return errors.New("explicit player resync omitted the established actor")
}

func (r *gatewayRun) input(ctx context.Context, input profile.InputRequest) error {
	c := r.cluster
	return mesh.Call(ctx, c.http, "http://"+c.gatewayAddr, "/v1/input", r.session.Token, input, nil)
}

func (r *gatewayRun) observe(ctx context.Context, client *http.Client) error {
	var view gateway.ObserveResponse
	if err := mesh.Call(ctx, client, "http://"+r.cluster.gatewayAddr, "/v1/observe", r.session.Token,
		gateway.ObserveRequest{Ack: r.ack}, &view); err != nil {
		return err
	}
	if view.PositionSequence <= r.sequence || view.Reliable != nil && r.ack != 0 && view.Reliable.Reset {
		return errors.New("Gateway reset or regressed a previously acknowledged player view")
	}
	r.sequence = view.PositionSequence
	if view.Reliable != nil {
		r.ack = view.Reliable.Sequence
	}
	for _, update := range view.Positions {
		if update.Entity == r.entity && foundation.Vec2(update.Position) == r.position {
			return nil
		}
	}
	return errors.New("Gateway view has no position for the original player")
}

func (r *gatewayRun) receipts(ctx context.Context) (map[string]authority.JournalEntry, error) {
	entries := make(map[string]authority.JournalEntry)
	_, err := r.store.ReplayJournal(ctx, 0, func(entry authority.JournalEntry) error {
		if entry.Entity == r.entity && entry.Effect != nil && entry.Effect.Kind == entity.SetVelocity {
			if _, duplicate := entries[entry.ID]; duplicate || len(entries) >= 3 || entry.Outcome != authority.Applied {
				return errors.New("invalid acknowledged Gateway input")
			}
			entries[entry.ID] = entry
		}
		return nil
	})
	return entries, err
}
