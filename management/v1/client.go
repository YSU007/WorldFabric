package v1

import (
	"context"
	"encoding/hex"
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
	http     *http.Client
	origin   string
	instance string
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

// WithInstance returns a client that pins scoped reads to a discovered instance.
func (c *Client) WithInstance(instance string) *Client {
	scoped := *c
	scoped.instance = instance
	return &scoped
}

func (c *Client) endpoint(path string, query url.Values) string {
	endpoint := c.origin + Prefix + path
	if query == nil {
		return endpoint
	}
	if c.instance != "" {
		query.Set("instance", c.instance)
	}
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	return endpoint
}

func (c *Client) get(ctx context.Context, path string, query url.Values, out any) error {
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint(path, query), nil)
	if err != nil {
		return ErrBadQuery
	}
	return c.readJSON(r, out)
}

func (c *Client) readJSON(r *http.Request, out any) error {
	resp, err := c.http.Do(r)
	if err != nil {
		if r.Context().Err() != nil {
			return r.Context().Err()
		}
		return ErrUnavailable
	}
	defer resp.Body.Close()
	if err := responseError(resp); err != nil {
		return err
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxPayload+1))
	if err != nil || len(data) > MaxPayload || json.Unmarshal(data, out) != nil {
		return ErrUnavailable
	}
	return nil
}

func responseError(resp *http.Response) error {
	// Older v1 responses advertised their version through capabilities alone.
	if advertised := resp.Header.Values(VersionHeader); len(advertised) > 1 ||
		(len(advertised) == 1 && advertised[0] != Version) {
		return fmt.Errorf("%w: incompatible management version", ErrUnsupported)
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusBadRequest:
		return ErrBadQuery
	case http.StatusUnauthorized:
		return ErrUnauthenticated
	case http.StatusRequestEntityTooLarge:
		return ErrRequestTooLarge
	case http.StatusForbidden:
		return ErrForbidden
	case http.StatusTooManyRequests:
		return ErrRateLimited
	case http.StatusNotFound:
		return ErrNotFound
	case http.StatusConflict:
		return ErrConflict
	case http.StatusUnprocessableEntity:
		return ErrBudget
	case http.StatusNotImplemented:
		return ErrUnsupported
	case http.StatusGatewayTimeout:
		return context.DeadlineExceeded
	default:
		return ErrUnavailable
	}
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
	return c.snapshot(ctx, "/snapshot", q)
}

func (c *Client) Viewport(ctx context.Context, q Query) (Snapshot, error) {
	if q.After != 0 || q.Limit <= 0 || q.Limit > MaxViewport {
		return Snapshot{}, ErrBadQuery
	}
	return c.snapshot(ctx, strings.TrimPrefix(ViewportPath, Prefix), q)
}

func entityQueryValues(q Query) url.Values {
	values := url.Values{
		"world": {string(q.World)}, "space": {string(q.Space)}, "cell": {string(q.Cell)},
		"authorityCell": {string(q.AuthorityCell)}, "worker": {string(q.Worker)}, "kind": {q.Kind},
		"limit":  {strconv.Itoa(q.Limit)},
		"bounds": {fmt.Sprintf("%g,%g,%g,%g", q.Bounds.Min.X, q.Bounds.Min.Y, q.Bounds.Max.X, q.Bounds.Max.Y)},
	}
	if q.After != 0 {
		values.Set("after", strconv.FormatUint(uint64(q.After), 10))
	}
	return values
}

func (c *Client) snapshot(ctx context.Context, path string, q Query) (Snapshot, error) {
	var result Snapshot
	err := c.get(ctx, path, entityQueryValues(q), &result)
	if err == nil && (result.InstanceID == "" || (c.instance != "" && result.InstanceID != c.instance) ||
		result.WorldID != q.World || result.SpaceID != q.Space ||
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
	return c.OperationReceipt(ctx, wid, sid, id, "", command)
}

func (c *Client) OperationReceipt(ctx context.Context, wid foundation.WorldID, sid foundation.SpaceID,
	id foundation.EntityID, operation ReceiptOperation, key string,
) (Receipt, error) {
	if !operation.Valid() {
		return Receipt{}, ErrBadQuery
	}
	var out Receipt
	query := scope(wid, sid)
	query.Set("command", key)
	if operation != "" {
		query.Set("operation", string(operation))
	}
	err := c.get(ctx, "/entity/"+strconv.FormatUint(uint64(id), 10)+"/receipt", query, &out)
	if err != nil {
		return Receipt{}, err
	}
	if out.ID != key || out.Operation != operation || operation != "" && out.Found && out.Event == nil {
		return Receipt{}, ErrUnavailable
	}
	if event := out.Event; event != nil {
		encoded, prefix := strings.CutPrefix(event.ID, "receipt:")
		digest, decodeErr := hex.DecodeString(encoded)
		kind, commandID, operationID := CommandReceiptEventType, key, ""
		if operation != "" {
			kind, commandID, operationID = OperationReceiptEventType, "", key
		}
		if !prefix || decodeErr != nil || len(digest) != 32 || !out.Found || out.Revision <= 0 || event.SchemaVersion != Version || event.Type != kind ||
			event.EventOrigin != PersistentBusinessEvent || event.EventClass != EventClassBusiness ||
			event.WorldID != wid || event.SpaceID != sid || event.EntityID != id || event.CommandID != commandID ||
			event.Operation != operation || event.OperationID != operationID ||
			event.InstanceID == "" || (c.instance != "" && event.InstanceID != c.instance) {
			return Receipt{}, ErrUnavailable
		}
	}
	return out, nil
}
