package v1

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"distributed_world_engine/engine/foundation"
)

// Client implements Backend using one configured management origin.
type Client struct {
	http   *http.Client
	origin string
}

func NewClient(origin string, transport *http.Client) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") ||
		u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("management endpoint must be an HTTP(S) origin")
	}
	if transport == nil {
		transport = http.DefaultClient
	}
	httpClient := *transport
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{http: &httpClient, origin: strings.TrimSuffix(u.String(), "/")}, nil
}

func (c *Client) get(ctx context.Context, path string, query url.Values, out any) error {
	endpoint := c.origin + Prefix + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return ErrBadQuery
	}
	resp, err := c.http.Do(r)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrUnavailable
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusBadRequest:
		return ErrBadQuery
	case http.StatusNotFound:
		return ErrNotFound
	case http.StatusUnprocessableEntity:
		return ErrBudget
	case http.StatusNotImplemented:
		return ErrUnsupported
	default:
		return ErrUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxPayload+1))
	if err != nil || len(data) > MaxPayload || json.Unmarshal(data, out) != nil {
		return ErrUnavailable
	}
	return nil
}

func (c *Client) Capabilities(ctx context.Context) (Capabilities, error) {
	var result Capabilities
	err := c.get(ctx, "/capabilities", nil, &result)
	if err == nil && result.APIVersion != Version {
		return Capabilities{}, fmt.Errorf("%w: incompatible management version", ErrUnsupported)
	}
	if err == nil && (result.InstanceID == "" || result.WorldID == "" || len(result.Spaces) == 0) {
		return Capabilities{}, ErrUnavailable
	}
	return result, err
}

func (c *Client) Snapshot(ctx context.Context, q Query) (Snapshot, error) {
	var result Snapshot
	values := url.Values{
		"world": {string(q.World)}, "space": {string(q.Space)}, "cell": {string(q.Cell)},
		"authorityCell": {string(q.AuthorityCell)}, "worker": {string(q.Worker)}, "kind": {q.Kind},
		"after": {strconv.FormatUint(uint64(q.After), 10)}, "limit": {strconv.Itoa(q.Limit)},
		"bounds": {fmt.Sprintf("%g,%g,%g,%g", q.Bounds.Min.X, q.Bounds.Min.Y, q.Bounds.Max.X, q.Bounds.Max.Y)},
	}
	err := c.get(ctx, "/snapshot", values, &result)
	if err == nil && (result.InstanceID == "" || result.WorldID != q.World || result.SpaceID != q.Space ||
		len(result.Entities) > q.Limit || result.SampledAt.IsZero()) {
		return Snapshot{}, ErrUnavailable
	}
	return result, err
}

func (c *Client) Entity(ctx context.Context, wid foundation.WorldID, sid foundation.SpaceID, id foundation.EntityID) (Detail, error) {
	var result Detail
	err := c.get(ctx, "/entity/"+strconv.FormatUint(uint64(id), 10), scope(wid, sid), &result)
	if err == nil && result.ID != id {
		return Detail{}, ErrUnavailable
	}
	return result, err
}

func (c *Client) Diagnostics(ctx context.Context, wid foundation.WorldID, sid foundation.SpaceID) ([]Metric, error) {
	var result []Metric
	err := c.get(ctx, "/diagnostics", scope(wid, sid), &result)
	return result, err
}

func scope(wid foundation.WorldID, sid foundation.SpaceID) url.Values {
	return url.Values{"world": {string(wid)}, "space": {string(sid)}}
}

func (c *Client) Receipt(ctx context.Context, wid foundation.WorldID, sid foundation.SpaceID,
	id foundation.EntityID, command string,
) (Receipt, error) {
	var out Receipt
	query := scope(wid, sid)
	query.Set("command", command)
	err := c.get(ctx, "/entity/"+strconv.FormatUint(uint64(id), 10)+"/receipt", query, &out)
	if err == nil && out.ID != command {
		return Receipt{}, ErrUnavailable
	}
	return out, err
}
