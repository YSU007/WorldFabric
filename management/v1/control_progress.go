package v1

import (
	"context"
	"net/http"
	"time"
)

const TopologyProgressPath = ControlPath + "/topology"
const TopologyProgressQuery = "topology-progress"

type TopologyProgress struct {
	ControlScope
	ChangeID        string    `json:"changeId"`
	ExpectedVersion uint64    `json:"expectedVersion,string"`
	Phase           string    `json:"phase"`
	Processed       uint64    `json:"processed,string"`
	StartedAt       time.Time `json:"startedAt"`
}

type TopologyProgressReader interface {
	TopologyProgress(context.Context, ControlScope) (TopologyProgress, error)
}

func TopologyProgressHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		target, err := controlScope(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		backend, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		source, ok := backend.(TopologyProgressReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		out, err := source.TopologyProgress(r.Context(), target)
		reply(w, out, err)
	}
}

func (c *Client) TopologyProgress(ctx context.Context, target ControlScope) (TopologyProgress, error) {
	query := scope(target.WorldID, target.SpaceID)
	query.Set("instance", target.InstanceID)
	var out TopologyProgress
	if err := c.get(ctx, "/control/topology", query, &out); err != nil {
		return TopologyProgress{}, err
	}
	if out.ControlScope != target || out.ChangeID == "" || out.ExpectedVersion == 0 || out.Phase == "" || out.StartedAt.IsZero() {
		return TopologyProgress{}, ErrUnavailable
	}
	return out, nil
}
