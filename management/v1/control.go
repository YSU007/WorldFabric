package v1

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
)

const (
	ControlPath           = Prefix + "/control"
	CancelTopologyAction  = "cancel-topology"
	MaxControlRequestSize = 2048
)

func ControlRequestLimit(action string) int64 {
	if action == TopologyApplyAction {
		return MaxTopologyApplySize
	}
	return MaxControlRequestSize
}

type ControlScope struct {
	InstanceID string             `json:"instanceId"`
	WorldID    foundation.WorldID `json:"worldId"`
	SpaceID    foundation.SpaceID `json:"spaceId"`
}

type ControlRequest struct {
	Action  string `json:"action"`
	Change  string `json:"changeId"`
	Confirm string `json:"confirmChangeId"`
}

type ControlReceipt struct {
	ControlScope
	Action  string `json:"action"`
	Change  string `json:"changeId"`
	Outcome string `json:"outcome"`
}

type ControlBackend interface {
	ControlEnabled() bool
	Control(context.Context, ControlScope, ControlRequest) (ControlReceipt, error)
}

func (r ControlRequest) Validate() error {
	if r.Action != CancelTopologyAction {
		return ErrUnsupported
	}
	if r.Change == "" || len(r.Change) > 256 || !utf8.ValidString(r.Change) || strings.IndexFunc(r.Change, unicode.IsControl) >= 0 ||
		r.Change != r.Confirm {
		return ErrBadQuery
	}
	return nil
}

// ControlHandler requires an authenticated transport and a separate write
// policy. The default observation handler does not mount this handler.
func ControlHandler(backend ControlBackend) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.ControlEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		target, command, err := DecodeControlRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.Control(r.Context(), target, command)
		reply(w, result, err)
	}
}

func DecodeControlRequest(w http.ResponseWriter, r *http.Request) (ControlScope, ControlRequest, error) {
	var command ControlRequest
	target, err := decodeScopedControl(w, r, &command)
	if err != nil {
		return ControlScope{}, ControlRequest{}, err
	}
	return target, command, command.Validate()
}

func decodeScopedControl(w http.ResponseWriter, r *http.Request, command any) (ControlScope, error) {
	return decodeScopedControlLimit(w, r, command, MaxControlRequestSize)
}

func decodeScopedControlLimit(w http.ResponseWriter, r *http.Request, command any, limit int64) (ControlScope, error) {
	query := r.URL.Query()
	target, err := controlScope(r)
	mediaType, _, contentErr := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || len(query) != 3 || contentErr != nil || mediaType != "application/json" {
		return ControlScope{}, ErrBadQuery
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(command); err != nil || decoder.Decode(new(any)) != io.EOF {
		return ControlScope{}, ErrBadQuery
	}
	return target, nil
}

func controlScope(r *http.Request) (ControlScope, error) {
	query := r.URL.Query()
	wid, sid, err := ParseScope(query)
	instance := query.Get("instance")
	if err != nil || len(query["world"]) != 1 || len(query["space"]) != 1 ||
		len(query["instance"]) != 1 || instance == "" || len(instance) > 128 {
		return ControlScope{}, ErrBadQuery
	}
	return ControlScope{InstanceID: instance, WorldID: wid, SpaceID: sid}, nil
}

func (c *Client) Control(ctx context.Context, target ControlScope, command ControlRequest) (ControlReceipt, error) {
	if err := command.Validate(); err != nil {
		return ControlReceipt{}, err
	}
	var receipt ControlReceipt
	if err := c.submitControl(ctx, ControlPath, target, command, &receipt); err != nil {
		return ControlReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.Action != command.Action || receipt.Change != command.Change || receipt.Outcome != "canceled" {
		return ControlReceipt{}, ErrUnavailable
	}
	return receipt, nil
}

func (c *Client) submitControl(ctx context.Context, path string, target ControlScope, command, receipt any) error {
	if target.InstanceID == "" || (c.instance != "" && target.InstanceID != c.instance) {
		return ErrBadQuery
	}
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	query := scope(target.WorldID, target.SpaceID)
	query.Set("instance", target.InstanceID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint(strings.TrimPrefix(path, Prefix), query), bytes.NewReader(data))
	if err != nil {
		return ErrBadQuery
	}
	req.Header.Set("Content-Type", "application/json")
	return c.readJSON(req, receipt)
}
