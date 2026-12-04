package studio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/coder/websocket"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/localhttp"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/load"
)

// RunLoadBenchmark adds the Studio HTTP and WebSocket phases using a
// separately bound Studio server and the standard upstream Management client.
func RunLoadBenchmark(ctx context.Context, config load.Config) (load.Report, error) {
	return load.RunWithStream(ctx, config, startLoadStream)
}

type loadStreamClient struct {
	origin string
	client *http.Client
}

func startLoadStream(ctx context.Context, upstream v1.Backend, interval time.Duration) (load.StreamClient, func(), error) {
	listener, err := localhttp.Listen("127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	root, cancel := context.WithCancel(ctx)
	probe := New(root, upstream, nil, interval)
	transport := &http.Transport{MaxConnsPerHost: 6, MaxResponseHeaderBytes: 8 << 10}
	server := http.Server{Handler: probe.Handler(http.NotFoundHandler()), ReadHeaderTimeout: time.Second,
		WriteTimeout: 2 * time.Second, MaxHeaderBytes: 8 << 10}
	done := make(chan struct{})
	go func() {
		_ = server.Serve(listener)
		close(done)
	}()
	result := &loadStreamClient{origin: "http://" + listener.Addr().String(), client: &http.Client{Transport: transport}}
	return result, func() {
		cancel()
		_ = server.Close()
		transport.CloseIdleConnections()
		<-done
	}, nil
}

func (c *loadStreamClient) Capabilities(ctx context.Context) (v1.Capabilities, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.origin+Prefix+"/capabilities", nil)
	if err != nil {
		return v1.Capabilities{}, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return v1.Capabilities{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return v1.Capabilities{}, fmt.Errorf("Studio capabilities returned HTTP %d", resp.StatusCode)
	}
	var out v1.Capabilities
	reader := json.NewDecoder(io.LimitReader(resp.Body, v1.MaxPayload))
	if err := reader.Decode(&out); err != nil {
		return v1.Capabilities{}, err
	}
	if out.APIVersion != v1.Version || out.InstanceID == "" {
		return v1.Capabilities{}, errors.New("Studio returned incompatible capabilities")
	}
	return out, nil
}

func (c *loadStreamClient) Stream(ctx context.Context, caps v1.Capabilities, bounds foundation.Bounds, visible int, consume func(v1.Frame, int) error) error {
	params := url.Values{"instance": {caps.InstanceID}, "world": {string(caps.WorldID)}, "space": {string(caps.Spaces[0].ID)},
		"bounds": {fmt.Sprintf("%g,%g,%g,%g", bounds.Min.X, bounds.Min.Y, bounds.Max.X, bounds.Max.Y)}}
	maxPayload := v1.MaxPayload
	switch {
	case visible > v1.MaxViewport:
		if !slices.Contains(caps.Queries, v1.WideViewportQuery) {
			return v1.ErrUnsupported
		}
		params.Set("wide", "1")
		params.Set("motion", "1")
		maxPayload = v1.MaxWidePayload
	case visible > v1.MaxPage:
		if !slices.Contains(caps.Queries, v1.ViewportQuery) {
			return v1.ErrUnsupported
		}
		params.Set("expanded", "1")
	}
	headers := http.Header{"Origin": {c.origin}}
	socket, _, err := websocket.Dial(ctx, c.origin+Prefix+"/stream?"+params.Encode(), &websocket.DialOptions{
		HTTPClient: c.client, HTTPHeader: headers,
	})
	if err != nil {
		return err
	}
	defer socket.CloseNow()
	socket.SetReadLimit(int64(maxPayload))
	for {
		kind, payload, err := socket.Read(ctx)
		if err != nil {
			return err
		}
		var frame v1.Frame
		if kind != websocket.MessageText || json.Unmarshal(payload, &frame) != nil {
			return errors.New("received an invalid Studio WebSocket frame")
		}
		if frame.Failure != nil {
			return fmt.Errorf("Studio WebSocket error: %s", frame.Failure.Code)
		}
		if err := consume(frame, len(payload)); err != nil {
			return err
		}
	}
}
