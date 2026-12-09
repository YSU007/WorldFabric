package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	random "math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/internal/gateway"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/profiles/mmo"
	"distributed_world_engine/protocol/mesh"
)

type liveGatewayBots struct {
	cluster    *cluster
	management *v1.Client
	random     *random.Rand
	bots       []*liveGatewayBot
	byID       map[foundation.EntityID]*liveGatewayBot
	round      uint64
}

type liveGatewayBot struct {
	id       foundation.EntityID
	token    string
	ack      uint64
	sequence uint64
	known    map[foundation.EntityID]string
	frame    atomic.Pointer[mmo.PlayerObservationFrame]
}

func (c *cluster) startLiveGateway(ctx context.Context, config LiveWorldConfig, endpoints []string, onJoin func(int)) (*liveGatewayBots, error) {
	addresses, err := c.reserveAddresses(2)
	if err != nil {
		return nil, err
	}
	c.gatewayAddr = addresses[0]
	var secret [16]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return nil, err
	}
	credential := hex.EncodeToString(secret[:])
	tokenFile := filepath.Join(c.dir, "live-gateway-join")
	if err := os.WriteFile(tokenFile, []byte(credential), 0600); err != nil {
		return nil, err
	}
	c.gateway, err = c.start("gateway", gatewayBin, addresses,
		"-listen", c.gatewayAddr, "-mesh", c.configPath, "-worlds", strings.Join(endpoints, ","),
		"-join-token-file", tokenFile, "-management-listen", addresses[1],
		"-management-traces", "-max-sessions", strconv.Itoa(config.GatewayPlayers), "-max-visible", strconv.Itoa(config.AOIMaxEntities),
		"-mmo-aoi-radius", strconv.FormatFloat(config.AOIRadius, 'g', -1, 64),
		"-mmo-aoi-hysteresis", strconv.FormatFloat(config.AOIHysteresis, 'g', -1, 64),
		"-mmo-aoi-max-entities", strconv.Itoa(config.AOIMaxEntities),
	)
	if err != nil {
		return nil, err
	}
	if err := c.wait(ctx, c.gateway, func(probe context.Context) error {
		return c.checkStatus(probe, "http://"+c.gatewayAddr+"/healthz")
	}); err != nil {
		return nil, err
	}
	management, err := v1.NewClient("http://"+addresses[1], c.http)
	if err != nil {
		return nil, err
	}
	out := &liveGatewayBots{cluster: c, management: management, random: random.New(random.NewSource(config.Seed + 1)),
		byID: make(map[foundation.EntityID]*liveGatewayBot, config.GatewayPlayers)}
	bounds := c.config.Bounds
	for i := range config.GatewayPlayers {
		join := profile.JoinRequest{Name: fmt.Sprintf("Gateway-Bot-%06d", i+1), Position: foundation.Vec2{
			X: bounds.Min.X + out.random.Float64()*(bounds.Max.X-bounds.Min.X),
			Y: bounds.Min.Y + out.random.Float64()*(bounds.Max.Y-bounds.Min.Y),
		}}
		var admitted gateway.JoinResponse
		if err := mesh.Call(ctx, c.http, "http://"+c.gatewayAddr, "/v1/join", credential, join, &admitted); err != nil {
			return nil, fmt.Errorf("join managed Gateway bot %d: %w", i+1, err)
		}
		if admitted.Entity == 0 || admitted.Token == "" || out.byID[admitted.Entity] != nil {
			return nil, errors.New("Gateway returned invalid Player admission")
		}
		bot := &liveGatewayBot{id: admitted.Entity, token: admitted.Token, known: make(map[foundation.EntityID]string)}
		out.bots = append(out.bots, bot)
		out.byID[bot.id] = bot
		onJoin(i + 1)
	}
	return out, nil
}

func (b *liveGatewayBots) input(ctx context.Context, paused bool, low, high float64) (int, error) {
	b.round++
	var firstErr error
	accepted := 0
	for _, bot := range b.bots {
		if ctx.Err() != nil {
			return accepted, ctx.Err()
		}
		var velocity foundation.Vec2
		if !paused {
			speed := low + (high-low)*b.random.Float64()
			sine, cosine := math.Sincos(2 * math.Pi * b.random.Float64())
			velocity = foundation.Vec2{X: speed * cosine, Y: speed * sine}
		}
		err := mesh.Call(ctx, b.cluster.http, "http://"+b.cluster.gatewayAddr, "/v1/input", bot.token,
			profile.InputRequest{ID: "live-gateway-" + strconv.FormatUint(b.round, 10), Velocity: velocity}, nil)
		if err == nil {
			accepted++
		} else if firstErr == nil {
			firstErr = err
		}
	}
	return accepted, firstErr
}

func (b *liveGatewayBots) runObservation(ctx context.Context) {
	defer func() {
		for _, bot := range b.bots {
			bot.frame.Store(nil)
		}
	}()
	clock := time.NewTimer(0)
	defer clock.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-clock.C:
		}
		for _, bot := range b.bots {
			if ctx.Err() != nil {
				return
			}
			if err := b.capture(ctx, bot); err != nil {
				bot.frame.Store(nil)
			}
		}
		clock.Reset(500 * time.Millisecond)
	}
}

func (b *liveGatewayBots) capture(ctx context.Context, bot *liveGatewayBot) error {
	var view gateway.ObserveResponse
	if err := mesh.Call(ctx, b.cluster.http, "http://"+b.cluster.gatewayAddr, "/v1/observe", bot.token,
		gateway.ObserveRequest{Ack: bot.ack, Resync: bot.frame.Load() == nil}, &view); err != nil {
		return err
	}
	if view.PositionSequence <= bot.sequence {
		return errors.New("Gateway observation sequence regressed")
	}
	bot.sequence = view.PositionSequence
	out := mmo.PlayerObservationFrame{Sequence: view.PositionSequence, Visible: make([]entity.View, 0, len(view.Positions))}
	if reliable := view.Reliable; reliable != nil {
		out.Reset = reliable.Reset
		if out.Reset {
			clear(bot.known)
		}
		for _, change := range reliable.Changes {
			switch change.Kind {
			case interest.Enter, interest.Update:
				if change.State == nil {
					return errors.New("Gateway reliable entity state missing")
				}
				bot.known[change.Entity] = change.State.Kind
				if change.Kind == interest.Enter {
					out.Entered = append(out.Entered, change.Entity)
				}
			case interest.Leave:
				delete(bot.known, change.Entity)
				out.Left = append(out.Left, change.Entity)
			}
		}
		bot.ack = reliable.Sequence
	}
	for _, update := range view.Positions {
		kind, ok := bot.known[update.Entity]
		if !ok {
			return errors.New("Gateway sent a position without a reliable baseline")
		}
		out.Visible = append(out.Visible, entity.View{ID: update.Entity, Kind: kind, Version: update.Version, Position: foundation.Vec2(update.Position)})
	}
	report, err := b.management.PlayerObserver(ctx, b.cluster.config.World, b.cluster.config.Space, bot.id)
	if err != nil {
		return err
	}
	sample := report.Membership
	if sample == nil || sample.Sequence != view.PositionSequence || sample.Geometry == nil || sample.Revision != report.Configuration.Revision {
		return errors.New("Gateway observer metadata did not match the received sample")
	}
	out.Configuration, out.Geometry, out.SampledAt = report.Configuration, *sample.Geometry, sample.SampledAt
	out.Duration = time.Duration(sample.DurationNS)
	bot.frame.Store(&out)
	return nil
}
