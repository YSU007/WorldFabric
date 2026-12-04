//go:build ignore

package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/coder/websocket"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/transporttls"
	v1 "distributed_world_engine/management/v1"
)

const (
	standardViewport = "standard"
	wideViewport     = "wide"
	wideMotion       = "wide-motion"
	maxProbeDuration = time.Hour
	maxLagSamples    = 64 << 10
)

type studioSocketTraffic struct {
	received atomic.Uint64
	sent     atomic.Uint64
}

type meteredStudioSocket struct {
	net.Conn
	traffic *studioSocketTraffic
}

func (c meteredStudioSocket) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.traffic.received.Add(uint64(n))
	return n, err
}

func (c meteredStudioSocket) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	c.traffic.sent.Add(uint64(n))
	return n, err
}

type consumerReport struct {
	Snapshots           int    `json:"snapshots"`
	Deltas              int    `json:"deltas"`
	ChangedDeltas       int    `json:"changedDeltas"`
	PartialFrames       int    `json:"partialFrames"`
	PeakVisible         int    `json:"peakVisible"`
	PayloadBytes        int64  `json:"payloadBytes"`
	SocketReceivedBytes uint64 `json:"socketReceivedBytes"`
	SocketSentBytes     uint64 `json:"socketSentBytes"`
	CompactMoves        int    `json:"compactMoves"`
	P50SampleLagNS      int64  `json:"p50SampleLagNs"`
	P95SampleLagNS      int64  `json:"p95SampleLagNs"`
	P99SampleLagNS      int64  `json:"p99SampleLagNs"`
	Failure             string `json:"failure,omitempty"`
	TLSVersion          string `json:"tlsVersion,omitempty"`
	TLSCipher           string `json:"tlsCipher,omitempty"`
	UpgradeLatencyNS    int64  `json:"upgradeLatencyNs"`
}

func main() {
	origin := flag.String("origin", "", "isolated Studio loopback origin")
	connection := flag.String("connection", "", "Production Studio connection ID")
	var security transporttls.Client
	flag.StringVar(&security.CAFile, "ca-file", "", "PEM Studio CA")
	flag.StringVar(&security.CertFile, "client-cert-file", "", "PEM benchmark observation certificate")
	flag.StringVar(&security.KeyFile, "client-key-file", "", "benchmark observation key")
	marker := flag.String("start-file", "", "live Bot workload start marker")
	fraction := flag.Float64("viewport-fraction", 0.5, "viewport side length as a fraction of the Space")
	consumers := flag.Int("consumers", 1, "concurrent Studio consumers")
	mode := flag.String("viewport", standardViewport, "viewport mode (standard, wide or wide-motion)")
	entity := flag.Uint64("center-entity", 0, "center the viewport on an actual entity at workload start")
	observationTimeout := flag.Duration("observation-timeout", 10*time.Minute, "maximum time to observe one consumer")
	flag.Parse()
	if err := run(*origin, *connection, security, *marker, *fraction, *consumers, foundation.EntityID(*entity), *mode, *observationTimeout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(origin, connection string, security transporttls.Client, marker string, fraction float64, consumers int, centerEntity foundation.EntityID,
	mode string, observationTimeout time.Duration,
) error {
	if observationTimeout <= 0 || observationTimeout > maxProbeDuration {
		return errors.New("invalid Studio benchmark observation timeout")
	}
	endpoint, err := url.Parse(origin)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.User != nil || endpoint.Port() == "" ||
		endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return errors.New("a literal Studio loopback origin is required")
	}
	secure := endpoint.Scheme == "https"
	if secure && (security.CAFile == "" || security.CertFile == "" || security.KeyFile == "" || connection == "") ||
		!secure && (security.Configured() || connection != "") {
		return errors.New("secure Studio observations require a CA, client credential and connection ID")
	}
	address, err := netip.ParseAddr(endpoint.Hostname())
	if err != nil || !address.IsLoopback() || address.Zone() != "" || marker == "" ||
		!(fraction > 0 && fraction <= 1) || consumers < 1 || consumers > 4 {
		return errors.New("invalid Studio benchmark scope")
	}
	if mode != standardViewport && mode != wideViewport && mode != wideMotion {
		return errors.New("invalid Studio benchmark viewport mode")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	wait := time.NewTicker(20 * time.Millisecond)
	defer wait.Stop()
	var workloadStart int64
	for workloadStart == 0 {
		payload, err := os.ReadFile(marker)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if ns, err := strconv.ParseInt(strings.TrimSpace(string(payload)), 10, 64); err == nil && ns > 0 {
			workloadStart = ns
			break
		}
		select {
		case <-ctx.Done():
			return errors.New("Bot ended before the workload started")
		case <-wait.C:
		}
	}

	client, err := studioProbeHTTP(nil, security)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	var caps struct {
		v1.Capabilities
		WideMotionDelta bool `json:"wideMotionDelta"`
	}
	capabilities := origin + "/studio/v1/capabilities"
	if secure {
		capabilities += "?" + (url.Values{"connection": {connection}}).Encode()
	}
	if err := getStudio(ctx, client, capabilities, &caps); err != nil {
		return err
	}
	if caps.APIVersion != v1.Version || caps.InstanceID == "" || caps.WorldID == "" ||
		len(caps.Spaces) != 1 || !caps.Spaces[0].Bounds.Valid() {
		return errors.New("invalid Studio benchmark capabilities")
	}
	space := caps.Spaces[0]
	values := url.Values{"instance": {caps.InstanceID}, "world": {string(caps.WorldID)}, "space": {string(space.ID)}}
	if secure {
		values.Set("connection", connection)
	}
	extent := space.Bounds
	width, height := (extent.Max.X-extent.Min.X)*fraction, (extent.Max.Y-extent.Min.Y)*fraction
	center := foundation.Vec2{X: (extent.Min.X + extent.Max.X) / 2, Y: (extent.Min.Y + extent.Max.Y) / 2}
	if centerEntity != 0 {
		url := origin + "/studio/v1/entity/" + strconv.FormatUint(uint64(centerEntity), 10) + "?" + values.Encode()
		var detail v1.Detail
		if err := getStudio(ctx, client, url, &detail); err != nil {
			return err
		}
		if detail.ID != centerEntity || !extent.Contains(detail.Position) {
			return errors.New("viewport center did not match a visible Runtime entity")
		}
		center = detail.Position
	}
	left := max(extent.Min.X, min(extent.Max.X-width, center.X-width/2))
	bottom := max(extent.Min.Y, min(extent.Max.Y-height, center.Y-height/2))
	bounds := foundation.Bounds{Min: foundation.Vec2{X: left, Y: bottom}, Max: foundation.Vec2{X: left + width, Y: bottom + height}}
	values.Set("bounds", fmt.Sprintf("%g,%g,%g,%g", bounds.Min.X, bounds.Min.Y, bounds.Max.X, bounds.Max.Y))
	if mode != standardViewport {
		if !slices.Contains(caps.Queries, v1.WideViewportQuery) {
			return errors.New("Studio did not advertise the requested wide viewport")
		}
		values.Set("wide", "1")
	}
	if mode == wideMotion {
		if !caps.WideMotionDelta {
			return errors.New("Studio did not advertise compact motion Deltas")
		}
		values.Set("motion", "1")
	}
	socketURL := origin + "/studio/v1/stream?" + values.Encode()
	started := time.Now()
	results := make(chan consumerReport, consumers)
	for range consumers {
		go func() {
			results <- observe(ctx, origin, socketURL, caps.Capabilities, bounds, mode, observationTimeout, security)
		}()
	}
	reports := make([]consumerReport, 0, consumers)
	var failure error
	for range consumers {
		result := <-results
		if result.Failure != "" {
			failure = errors.New("Studio did not deliver the expected viewport workload")
		}
		reports = append(reports, result)
	}
	err = json.NewEncoder(os.Stdout).Encode(struct {
		Version         string            `json:"version"`
		Viewport        string            `json:"viewport"`
		WorkloadStartNS int64             `json:"workloadStartNs"`
		WindowStartNS   int64             `json:"windowStartNs"`
		ElapsedNS       int64             `json:"elapsedNs"`
		Bounds          foundation.Bounds `json:"bounds"`
		Consumers       []consumerReport  `json:"consumers"`
	}{"v1", mode, workloadStart, started.UnixNano(), time.Since(started).Nanoseconds(), bounds, reports})
	return errors.Join(err, failure)
}

func studioProbeHTTP(traffic *studioSocketTraffic, security transporttls.Client) (*http.Client, error) {
	dialer := &net.Dialer{Timeout: time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, address)
			if err != nil || traffic == nil {
				return conn, err
			}
			return meteredStudioSocket{Conn: conn, traffic: traffic}, nil
		},
		MaxConnsPerHost: 1, MaxResponseHeaderBytes: 8 << 10, TLSHandshakeTimeout: 3 * time.Second,
	}
	return security.HTTP(&http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}})
}

func getStudio(ctx context.Context, client *http.Client, endpoint string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	reply, err := client.Do(req)
	if err != nil {
		return err
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		return fmt.Errorf("Studio returned HTTP %d", reply.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(reply.Body, v1.MaxPayload)).Decode(out)
}

func observe(ctx context.Context, origin, socketURL string, caps v1.Capabilities, bounds foundation.Bounds,
	mode string, observationTimeout time.Duration, security transporttls.Client,
) (out consumerReport) {
	ctx, end := context.WithTimeout(ctx, observationTimeout)
	defer end()
	traffic := &studioSocketTraffic{}
	client, err := studioProbeHTTP(traffic, security)
	if err != nil {
		out.Failure = err.Error()
		return
	}
	defer client.CloseIdleConnections()
	defer func() {
		out.SocketReceivedBytes, out.SocketSentBytes = traffic.received.Load(), traffic.sent.Load()
	}()
	startUpgrade := time.Now()
	socket, upgraded, err := websocket.Dial(ctx, socketURL, &websocket.DialOptions{
		HTTPClient: client, HTTPHeader: http.Header{"Origin": {origin}}, CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		out.Failure = err.Error()
		return
	}
	defer socket.CloseNow()
	out.UpgradeLatencyNS = time.Since(startUpgrade).Nanoseconds()
	if security.Configured() {
		if upgraded == nil || upgraded.TLS == nil || upgraded.TLS.Version != tls.VersionTLS13 || len(upgraded.TLS.VerifiedChains) == 0 {
			out.Failure = "Studio did not use verified TLS 1.3"
			return
		}
		out.TLSVersion = tls.VersionName(upgraded.TLS.Version)
		out.TLSCipher = tls.CipherSuiteName(upgraded.TLS.CipherSuite)
	}
	rowLimit, payloadLimit := v1.MaxPage, v1.MaxPayload
	if mode != standardViewport {
		rowLimit, payloadLimit = v1.MaxWideViewport, v1.MaxWidePayload
	}
	socket.SetReadLimit(int64(payloadLimit))
	var sequence uint64
	var streamID string
	visible := make(map[foundation.EntityID]v1.Entity)
	lags := make([]int64, 0, 2048)
	for {
		kind, payload, err := socket.Read(ctx)
		if err != nil {
			switch ctx.Err() {
			case nil:
				out.Failure = err.Error()
			case context.DeadlineExceeded:
				out.Failure = "viewport observation deadline expired before the workload ended"
			}
			break
		}
		var frame v1.Frame
		if kind != websocket.MessageText || json.Unmarshal(payload, &frame) != nil {
			out.Failure = "invalid Studio frame encoding"
			break
		}
		if frame.Failure != nil {
			out.Failure = frame.Failure.Code + ": " + frame.Failure.Message
			break
		}
		if frame.StreamID == "" || frame.Sequence != sequence+1 || streamID != "" && frame.StreamID != streamID {
			out.Failure = "invalid Studio stream ID or sequence"
			break
		}

		var sampled time.Time
		var updates []v1.Entity
		var changed map[foundation.EntityID]struct{}
		switch {
		case frame.Type == "snapshot" && frame.Snapshot != nil && sequence == 0:
			snapshot := frame.Snapshot
			if snapshot.InstanceID != caps.InstanceID || snapshot.WorldID != caps.WorldID || snapshot.SpaceID != caps.Spaces[0].ID {
				out.Failure = "viewport changed scope"
				return
			}
			sampled, updates = snapshot.SampledAt, snapshot.Entities
			changed = make(map[foundation.EntityID]struct{}, len(updates))
			out.Snapshots++
			if snapshot.Next != 0 {
				out.PartialFrames++
			}
		case frame.Type == "delta" && frame.Delta != nil && sequence != 0 && frame.Base == sequence:
			delta := frame.Delta
			sampled, updates = delta.SampledAt, delta.Upsert
			out.Deltas++
			if delta.Partial {
				out.PartialFrames++
			}
			if mode != wideMotion && len(delta.Moves) != 0 {
				out.Failure = "compact motion arrived without negotiation"
				return
			}
			count := len(updates) + len(delta.Remove) + len(delta.Moves)
			changed = make(map[foundation.EntityID]struct{}, count)
			if count != 0 {
				out.ChangedDeltas++
			}
			for _, removed := range delta.Remove {
				id, err := strconv.ParseUint(removed, 10, 64)
				entity := foundation.EntityID(id)
				if _, exists := visible[entity]; err != nil || !exists {
					out.Failure = "invalid removed entity ID"
					return
				}
				changed[entity] = struct{}{}
				delete(visible, entity)
			}
			for _, move := range delta.Moves {
				entity, exists := visible[move.ID]
				_, duplicate := changed[move.ID]
				if !exists || duplicate || !bounds.Contains(move.Position) || move.Position == entity.Position ||
					move.Version < entity.Version || move.ViewVersion < entity.ViewVersion {
					out.Failure = "compact motion did not update one visible entity with valid versions"
					return
				}
				entity.Position, entity.Version, entity.ViewVersion = move.Position, move.Version, move.ViewVersion
				visible[move.ID] = entity
				changed[move.ID] = struct{}{}
				out.CompactMoves++
			}
		default:
			out.Failure = "unexpected viewport frame type or Delta base"
			return
		}
		for _, entity := range updates {
			_, duplicate := changed[entity.ID]
			if duplicate || entity.ID == 0 || entity.Epoch == 0 || entity.AuthorityCell == "" || !bounds.Contains(entity.Position) {
				out.Failure = "viewport entity outside the authorized sample"
				return
			}
			visible[entity.ID] = entity
			changed[entity.ID] = struct{}{}
		}
		lag := time.Since(sampled)
		if len(visible) > rowLimit || sampled.IsZero() || lag < 0 {
			out.Failure = "viewport had invalid bounds or timing"
			return
		}
		if len(lags) == maxLagSamples {
			out.Failure = "viewport exceeded the exact lag sample budget"
			return
		}
		lags = append(lags, lag.Nanoseconds())
		out.PeakVisible = max(out.PeakVisible, len(visible))
		out.PayloadBytes += int64(len(payload))
		streamID, sequence = frame.StreamID, frame.Sequence
	}
	if len(lags) > 0 {
		slices.Sort(lags)
		at := func(percent int) int64 { return lags[(len(lags)*percent+99)/100-1] }
		out.P50SampleLagNS, out.P95SampleLagNS, out.P99SampleLagNS = at(50), at(95), at(99)
	}
	if out.Failure == "" && (out.Snapshots != 1 || out.Deltas == 0 || out.PeakVisible == 0) {
		out.Failure = "sample did not include a populated viewport and its subsequent Deltas"
	}
	return
}
