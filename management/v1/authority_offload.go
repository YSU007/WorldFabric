package v1

import (
	"context"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
)

const (
	AuthorityOffloadAction = "offload-authority"
	AuthorityOffloadPath   = ControlPath + "/authority-offload"
)

type AuthorityOffloadTarget struct {
	EntityID     foundation.EntityID `json:"entityId,string"`
	SourceEpoch  foundation.Epoch    `json:"sourceEpoch,string"`
	TargetWorker foundation.NodeID   `json:"targetWorker"`
	TargetCell   foundation.CellID   `json:"targetCell"`
}

type AuthorityOffloadRequest struct {
	AuthorityOffloadTarget
	MigrationID string                 `json:"migrationId"`
	Confirm     AuthorityOffloadTarget `json:"confirm"`
}

type AuthorityOffloadReceipt struct {
	ControlScope
	AuthorityOffloadTarget
	MigrationID        string            `json:"migrationId"`
	RuntimeMigrationID string            `json:"runtimeMigrationId"`
	Outcome            string            `json:"outcome"`
	SourceWorker       foundation.NodeID `json:"sourceWorker"`
	SourceCell         foundation.CellID `json:"sourceCell"`
	TargetEpoch        foundation.Epoch  `json:"targetEpoch,string,omitempty"`
	GeometryVersion    uint64            `json:"geometryVersion,string"`
	Revision           int64             `json:"revision,string"`
}

type AuthorityOffloadBackend interface {
	AuthorityOffloadEnabled() bool
	AuthorityOffload(context.Context, ControlScope, AuthorityOffloadRequest) (AuthorityOffloadReceipt, error)
}

func (r AuthorityOffloadRequest) Validate() error {
	if r.EntityID == 0 || r.SourceEpoch == 0 || !validOffloadField(r.MigrationID, 96) ||
		!validOffloadField(string(r.TargetWorker), 128) || !validOffloadField(string(r.TargetCell), 128) ||
		r.AuthorityOffloadTarget != r.Confirm {
		return ErrBadQuery
	}
	return nil
}

func validOffloadField(value string, limit int) bool {
	return value != "" && len(value) <= limit && utf8.ValidString(value) && strings.TrimSpace(value) == value &&
		strings.IndexFunc(value, unicode.IsControl) == -1
}

func AuthorityOffloadHandler(backend AuthorityOffloadBackend,
	audit func(context.Context, AuthorityOffloadRequest, AuthorityOffloadReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.AuthorityOffloadEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		target, command, err := DecodeAuthorityOffloadRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.AuthorityOffload(r.Context(), target, command)
		if audit != nil {
			audit(r.Context(), command, result, err)
		}
		reply(w, result, err)
	}
}

func DecodeAuthorityOffloadRequest(w http.ResponseWriter, r *http.Request) (ControlScope, AuthorityOffloadRequest, error) {
	var command AuthorityOffloadRequest
	target, err := decodeScopedControl(w, r, &command)
	if err != nil {
		return ControlScope{}, AuthorityOffloadRequest{}, err
	}
	return target, command, command.Validate()
}

func (c *Client) AuthorityOffload(ctx context.Context, target ControlScope, command AuthorityOffloadRequest) (AuthorityOffloadReceipt, error) {
	if err := command.Validate(); err != nil {
		return AuthorityOffloadReceipt{}, err
	}
	var receipt AuthorityOffloadReceipt
	if err := c.submitControl(ctx, AuthorityOffloadPath, target, command, &receipt); err != nil {
		return AuthorityOffloadReceipt{}, err
	}
	if receipt.ControlScope != target || receipt.AuthorityOffloadTarget != command.AuthorityOffloadTarget ||
		receipt.MigrationID != command.MigrationID || receipt.RuntimeMigrationID == "" || receipt.Revision <= 0 ||
		receipt.GeometryVersion == 0 || receipt.SourceWorker == "" || receipt.SourceCell == "" ||
		(receipt.Outcome != "committed" && receipt.Outcome != "aborted") ||
		(receipt.Outcome == "committed" && receipt.TargetEpoch <= command.SourceEpoch) {
		return AuthorityOffloadReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
