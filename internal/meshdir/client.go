package meshdir

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

// Client uses the configured coordinator endpoint without following redirects.
type Client struct {
	endpoint string
	secret   string
	http     *http.Client
}

func NewClient(endpoint, secret string, httpClient *http.Client) (*Client, error) {
	if !mesh.ValidEndpoint(endpoint) || secret == "" {
		return nil, fmt.Errorf("%w: endpoint and secret are required", ErrInvalid)
	}
	if httpClient == nil {
		httpClient = mesh.NewHTTPClient()
	}
	configured := *httpClient
	configured.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{endpoint: strings.TrimRight(endpoint, "/"), secret: secret, http: &configured}, nil
}

func (c *Client) Register(ctx context.Context, member mesh.Member) error {
	return c.call(ctx, registerPath, member, nil)
}

func (c *Client) Unregister(ctx context.Context, identity mesh.Identity) error {
	return c.call(ctx, unregisterPath, identity, nil)
}

func (c *Client) Members(ctx context.Context) ([]mesh.Member, error) {
	var members []mesh.Member
	err := c.call(ctx, membersPath, nil, &members)
	return members, err
}

func (c *Client) Allocate(ctx context.Context, identity mesh.Identity) (mesh.Authority, error) {
	var authority mesh.Authority
	err := c.call(ctx, allocatePath, identity, &authority)
	return authority, err
}

func (c *Client) Resolve(ctx context.Context, id foundation.EntityID) (mesh.Authority, error) {
	var authority mesh.Authority
	err := c.call(ctx, resolvePath, resolveRequest{Entity: id}, &authority)
	return authority, err
}

// Release abandons an allocation owned by the current incarnation. Repeating
// a successful release leaves the entity ID unassigned.
func (c *Client) Release(ctx context.Context, identity mesh.Identity, id foundation.EntityID) error {
	return c.call(ctx, releasePath, releaseRequest{Identity: identity, Entity: id}, nil)
}

func (c *Client) call(ctx context.Context, path string, input, output any) error {
	err := mesh.Call(ctx, c.http, c.endpoint, path, c.secret, input, output)
	var remote *mesh.HTTPError
	if !errors.As(err, &remote) {
		return err
	}
	switch remote.Status {
	case http.StatusBadRequest:
		return errors.Join(ErrInvalid, err)
	case http.StatusNotFound:
		return errors.Join(ErrNotFound, err)
	case http.StatusServiceUnavailable:
		return errors.Join(ErrUnavailable, err)
	case http.StatusConflict:
		return errors.Join(ErrConflict, err)
	default:
		return err
	}
}
