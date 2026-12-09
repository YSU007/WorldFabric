package v1

import (
	"context"
	"net/http"
	"regexp"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
)

const (
	DebugObserverControlAction = "debug-observer"
	DebugObserverControlPath   = DebugObserversPath + "/control"
	ObserverCreate             = "create"
	ObserverConfigure          = "configure"
	ObserverReset              = "reset"
	ObserverResync             = "resync"
	ObserverRemove             = "remove"
)

var observerRequestID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

type DebugObserverCommand struct {
	Action           string                      `json:"action"`
	RequestID        string                      `json:"requestId,omitempty"`
	ID               uint64                      `json:"id,string,omitempty"`
	ExpectedRevision uint64                      `json:"expectedRevision,string,omitempty"`
	Target           foundation.EntityID         `json:"target,string,omitempty"`
	Position         *foundation.Vec2            `json:"position,omitempty"`
	Configuration    *DebugObserverConfiguration `json:"configuration,omitempty"`
}

type DebugObserverReceipt struct {
	ControlScope
	Action   string         `json:"action"`
	ID       uint64         `json:"id,string"`
	Observer *DebugObserver `json:"observer,omitempty"`
	Entered  []string       `json:"entered"`
	Left     []string       `json:"left"`
}

type DebugObserverControlBackend interface {
	DebugObserverControlEnabled() bool
	ManageDebugObserver(context.Context, ControlScope, DebugObserverCommand) (DebugObserverReceipt, error)
}

func (config DebugObserverConfiguration) ValidateCadence() error {
	interval := int64(config.UpdateIntervalMS)
	if interval != 0 && (interval < world.MinDebugObserverInterval.Milliseconds() || interval > world.MaxDebugObserverInterval.Milliseconds()) {
		return ErrBadQuery
	}
	return nil
}

func (r DebugObserverCommand) Validate() error {
	if r.Configuration != nil {
		if err := r.Configuration.ValidateCadence(); err != nil {
			return err
		}
	}
	switch r.Action {
	case ObserverCreate:
		if !observerRequestID.MatchString(r.RequestID) || r.ID != 0 || r.ExpectedRevision != 0 ||
			(r.Target == 0) == (r.Position == nil) || r.Position != nil && !r.Position.Valid() || r.Configuration == nil {
			return ErrBadQuery
		}
	case ObserverConfigure, ObserverReset, ObserverResync, ObserverRemove:
		if r.RequestID != "" || r.ID == 0 || r.Target != 0 || r.Position != nil ||
			(r.Action == ObserverResync) != (r.ExpectedRevision == 0) ||
			(r.Action == ObserverConfigure) != (r.Configuration != nil) {
			return ErrBadQuery
		}
	default:
		return ErrBadQuery
	}
	return nil
}

// DecodeDebugObserverRequest validates the scoped temporary Observer command.
func DecodeDebugObserverRequest(w http.ResponseWriter, r *http.Request) (ControlScope, DebugObserverCommand, error) {
	var command DebugObserverCommand
	scope, err := decodeScopedControl(w, r, &command)
	if err == nil {
		err = command.Validate()
	}
	return scope, command, err
}

// DebugObserverControlHandler requires an independently authorized write transport.
func DebugObserverControlHandler(resolve func(*http.Request) (DebugObserverControlBackend, error),
	audit func(context.Context, ControlScope, DebugObserverCommand, DebugObserverReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var command DebugObserverCommand
		target, err := decodeScopedControl(w, r, &command)
		if err != nil {
			WriteError(w, err)
			return
		}
		if err := command.Validate(); err != nil {
			if audit != nil {
				audit(r.Context(), target, command, DebugObserverReceipt{}, err)
			}
			WriteError(w, err)
			return
		}
		backend, err := resolve(r)
		if err == nil && !backend.DebugObserverControlEnabled() {
			err = ErrUnsupported
		}
		var result DebugObserverReceipt
		if err == nil {
			result, err = backend.ManageDebugObserver(r.Context(), target, command)
		}
		if audit != nil {
			audit(r.Context(), target, command, result, err)
		}
		reply(w, result, err)
	}
}

func (c *Client) ManageDebugObserver(ctx context.Context, target ControlScope, command DebugObserverCommand) (DebugObserverReceipt, error) {
	if err := command.Validate(); err != nil {
		return DebugObserverReceipt{}, err
	}
	var receipt DebugObserverReceipt
	if err := c.submitControl(ctx, DebugObserverControlPath, target, command, &receipt); err != nil {
		return DebugObserverReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.Action != command.Action || receipt.ID == 0 ||
		command.ID != 0 && receipt.ID != command.ID ||
		(receipt.Observer == nil) != (command.Action == ObserverRemove) ||
		receipt.Observer != nil && receipt.Observer.ID != receipt.ID {
		return DebugObserverReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
