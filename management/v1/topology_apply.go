package v1

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"slices"

	"distributed_world_engine/engine/foundation"
)

const (
	TopologyApplyAction         = "apply-topology"
	TopologyApplyPath           = ControlPath + "/topology-apply"
	MaxTopologyApplySize        = 32 << 10
	MaxTopologyApplyAssignments = 16
)

type TopologyAssignment struct {
	Worker foundation.NodeID `json:"worker"`
	Cell   foundation.CellID `json:"cell"`
	Bounds foundation.Bounds `json:"bounds"`
	Zone   string            `json:"zone,omitempty"`
}

type TopologyApplyPlan struct {
	ChangeID        string               `json:"changeId"`
	ExpectedVersion uint64               `json:"expectedVersion,string"`
	Assignments     []TopologyAssignment `json:"assignments"`
}

func (p TopologyApplyPlan) Fingerprint() (string, error) {
	data, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

type TopologyApplyRequest struct {
	Plan    TopologyApplyPlan `json:"plan"`
	Confirm TopologyApplyPlan `json:"confirm"`
}

type TopologyApplyReceipt struct {
	ControlScope
	ChangeID        string `json:"changeId"`
	ExpectedVersion uint64 `json:"expectedVersion,string"`
	TopologyVersion uint64 `json:"topologyVersion,string"`
	Outcome         string `json:"outcome"`
}

type TopologyApplyBackend interface {
	TopologyApplyEnabled() bool
	TopologyApply(context.Context, ControlScope, TopologyApplyRequest) (TopologyApplyReceipt, error)
}

func (p TopologyApplyPlan) Validate() error {
	if !validOffloadField(p.ChangeID, 128) || p.ExpectedVersion == 0 || p.ExpectedVersion == ^uint64(0) ||
		len(p.Assignments) == 0 || len(p.Assignments) > MaxTopologyApplyAssignments {
		return ErrBadQuery
	}
	workers := make(map[foundation.NodeID]struct{}, len(p.Assignments))
	cells := make(map[foundation.CellID]struct{}, len(p.Assignments))
	for _, cell := range p.Assignments {
		if !validOffloadField(string(cell.Worker), 128) || !validOffloadField(string(cell.Cell), 128) ||
			cell.Zone != "" && !validOffloadField(cell.Zone, 128) ||
			!cell.Bounds.Valid() || cell.Bounds.Min.X == cell.Bounds.Max.X || cell.Bounds.Min.Y == cell.Bounds.Max.Y {
			return ErrBadQuery
		}
		if _, duplicate := workers[cell.Worker]; duplicate {
			return ErrBadQuery
		}
		if _, duplicate := cells[cell.Cell]; duplicate {
			return ErrBadQuery
		}
		workers[cell.Worker], cells[cell.Cell] = struct{}{}, struct{}{}
	}
	return nil
}

func ReadTopologyApplyPlan(r io.Reader) (TopologyApplyPlan, error) {
	var plan TopologyApplyPlan
	payload, err := io.ReadAll(io.LimitReader(r, MaxTopologyApplySize/2+1))
	if err != nil {
		return plan, err
	}
	if len(payload) > MaxTopologyApplySize/2 {
		return plan, ErrBadQuery
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil || decoder.Decode(new(any)) != io.EOF {
		return TopologyApplyPlan{}, ErrBadQuery
	}
	return plan, plan.Validate()
}

func (r TopologyApplyRequest) Validate() error {
	if r.Plan.ChangeID != r.Confirm.ChangeID || r.Plan.ExpectedVersion != r.Confirm.ExpectedVersion ||
		!slices.Equal(r.Plan.Assignments, r.Confirm.Assignments) {
		return ErrBadQuery
	}
	if err := r.Plan.Validate(); err != nil {
		return err
	}
	request, err := json.Marshal(r)
	if err != nil || len(request) > MaxTopologyApplySize {
		return ErrBadQuery
	}
	return nil
}

func DecodeTopologyApplyRequest(w http.ResponseWriter, r *http.Request) (ControlScope, TopologyApplyRequest, error) {
	var command TopologyApplyRequest
	scope, err := decodeScopedControlLimit(w, r, &command, MaxTopologyApplySize)
	if err != nil {
		return ControlScope{}, TopologyApplyRequest{}, err
	}
	return scope, command, command.Validate()
}

func TopologyApplyHandler(backend TopologyApplyBackend,
	audit func(context.Context, TopologyApplyRequest, TopologyApplyReceipt, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !backend.TopologyApplyEnabled() {
			WriteError(w, ErrUnsupported)
			return
		}
		scope, command, err := DecodeTopologyApplyRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		result, err := backend.TopologyApply(r.Context(), scope, command)
		if audit != nil {
			audit(r.Context(), command, result, err)
		}
		reply(w, result, err)
	}
}

func (c *Client) TopologyApply(ctx context.Context, scope ControlScope, command TopologyApplyRequest) (TopologyApplyReceipt, error) {
	if err := command.Validate(); err != nil {
		return TopologyApplyReceipt{}, err
	}
	var receipt TopologyApplyReceipt
	if err := c.submitControl(ctx, TopologyApplyPath, scope, command, &receipt); err != nil {
		return TopologyApplyReceipt{}, err
	}
	if receipt.ControlScope != scope || receipt.ChangeID != command.Plan.ChangeID ||
		receipt.ExpectedVersion != command.Plan.ExpectedVersion || receipt.TopologyVersion != command.Plan.ExpectedVersion+1 ||
		receipt.Outcome != "published" {
		return TopologyApplyReceipt{}, ErrUnavailable
	}
	return receipt, nil
}
