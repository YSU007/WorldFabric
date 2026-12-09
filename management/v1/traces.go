package v1

import (
	"cmp"
	"context"
	"encoding/hex"
	"net/http"
	"time"

	"distributed_world_engine/engine/foundation"
)

const (
	MaxTraceSources = 12
	MaxTraceSpans   = 128 * MaxTraceSources
	MaxTraceLinks   = 8
)

type TraceQuery struct {
	World   foundation.WorldID
	Space   foundation.SpaceID
	Worker  foundation.NodeID
	Source  foundation.NodeID
	TraceID string
}

type TraceSpan struct {
	ID             string              `json:"spanId"`
	ParentID       string              `json:"parentSpanId,omitempty"`
	Name           string              `json:"name"`
	EntityID       foundation.EntityID `json:"entityId,string,omitempty"`
	WorkerID       foundation.NodeID   `json:"workerId,omitempty"`
	SourceID       foundation.NodeID   `json:"sourceId,omitempty"`
	Kind           uint8               `json:"kind"`
	StartTimeNS    int64               `json:"startTimeNs,string"`
	EndTimeNS      int64               `json:"endTimeNs,string"`
	HTTPStatus     int                 `json:"httpStatus,omitempty"`
	TransportError string              `json:"transportError,omitempty"`
	Error          bool                `json:"error,omitempty"`
	Links          []TraceLink         `json:"links,omitempty"`
}

type TraceLink struct {
	TraceID string `json:"traceId"`
	SpanID  string `json:"spanId"`
}

type TraceSource struct {
	WorkerID         foundation.NodeID `json:"workerId,omitempty"`
	SourceID         foundation.NodeID `json:"sourceId,omitempty"`
	Role             string            `json:"role,omitempty"`
	Generation       string            `json:"generation,omitempty"`
	RetentionSeconds int64             `json:"retentionSeconds,omitempty"`
	OldestRetained   *time.Time        `json:"oldestRetained,omitempty"`
	CollectedAt      time.Time         `json:"collectedAt"`
	Overwritten      uint64            `json:"overwritten,string"`
	Dropped          uint64            `json:"dropped,string"`
	Truncated        bool              `json:"truncated"`
	Expired          bool              `json:"expired,omitempty"`
	Sampling         string            `json:"sampling,omitempty"`
	Status           string            `json:"status"`
}

type TraceReport struct {
	TraceID  string             `json:"traceId"`
	WorldID  foundation.WorldID `json:"worldId"`
	SpaceID  foundation.SpaceID `json:"spaceId"`
	Spans    []TraceSpan        `json:"spans"`
	Sources  []TraceSource      `json:"sources"`
	Analysis *TraceAnalysis     `json:"analysis,omitempty"`
}

type TraceReader interface {
	Trace(context.Context, TraceQuery) (TraceReport, error)
}

func TraceHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		world, space, err := ParseScope(r.URL.Query())
		traceID := r.PathValue("trace")
		worker, source := r.URL.Query().Get("worker"), r.URL.Query().Get("source")
		if err != nil || !validHexID(traceID) || len(worker) > 128 || len(source) > 128 || worker != "" && source != "" {
			WriteError(w, ErrBadQuery)
			return
		}
		backend, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := backend.(TraceReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		report, err := reader.Trace(r.Context(), TraceQuery{World: world, Space: space, TraceID: traceID, Worker: foundation.NodeID(worker), Source: foundation.NodeID(source)})
		if err == nil {
			analysis := AnalyzeTrace(report)
			report.Analysis = &analysis
		}
		reply(w, report, err)
	}
}

func (c *Client) Trace(ctx context.Context, q TraceQuery) (TraceReport, error) {
	var out TraceReport
	if !validHexID(q.TraceID) || q.Worker != "" && q.Source != "" {
		return out, ErrBadQuery
	}
	values := scope(q.World, q.Space)
	values.Set("worker", string(q.Worker))
	values.Set("source", string(q.Source))
	if err := c.get(ctx, "/traces/"+q.TraceID, values, &out); err != nil {
		return TraceReport{}, err
	}
	if out.TraceID != q.TraceID || out.WorldID != q.World || out.SpaceID != q.Space ||
		len(out.Spans) > MaxTraceSpans || len(out.Sources) == 0 || len(out.Sources) > MaxTraceSources {
		return TraceReport{}, ErrUnavailable
	}
	collected := make(map[foundation.NodeID]bool, len(out.Sources))
	for _, source := range out.Sources {
		id := cmp.Or(source.SourceID, source.WorkerID)
		if id == "" || source.CollectedAt.IsZero() ||
			(q.Worker != "" && source.WorkerID != q.Worker) || (q.Source != "" && id != q.Source) ||
			(source.Role != "" && source.Role != "worker" && source.WorkerID != "") || (source.WorkerID != "" && source.WorkerID != id) ||
			(source.Role != "" && source.Role != "worker" && source.Role != "gateway" && source.Role != "coordinator" && source.Role != "runtime") {
			return TraceReport{}, ErrUnavailable
		}
		if _, exists := collected[id]; exists {
			return TraceReport{}, ErrUnavailable
		}
		switch source.Status {
		case "collected":
			collected[id] = true
		case "unavailable", "unsupported":
			collected[id] = false
		default:
			return TraceReport{}, ErrUnavailable
		}
	}
	ids := make(map[string]struct{}, len(out.Spans))
	for _, span := range out.Spans {
		_, duplicate := ids[span.ID]
		if !validSpanID(span.ID) || (span.ParentID != "" && !validSpanID(span.ParentID)) ||
			span.ID == span.ParentID || duplicate || span.StartTimeNS <= 0 || span.EndTimeNS < span.StartTimeNS ||
			span.Name == "" || !collected[cmp.Or(span.SourceID, span.WorkerID)] ||
			(span.WorkerID != "" && span.SourceID != "" && span.SourceID != span.WorkerID) {
			return TraceReport{}, ErrUnavailable
		}
		switch span.TransportError {
		case "":
		case "timeout", "canceled", "transport_error":
			const clientSpanKind = 3
			if span.Kind != clientSpanKind || !span.Error || span.HTTPStatus != 0 {
				return TraceReport{}, ErrUnavailable
			}
		default:
			return TraceReport{}, ErrUnavailable
		}
		if len(span.Links) > MaxTraceLinks {
			return TraceReport{}, ErrUnavailable
		}
		for _, link := range span.Links {
			if !validHexID(link.TraceID) || link.TraceID == "00000000000000000000000000000000" ||
				!validSpanID(link.SpanID) || (link.TraceID == q.TraceID && link.SpanID == span.ID) {
				return TraceReport{}, ErrUnavailable
			}
		}
		ids[span.ID] = struct{}{}
	}
	return out, nil
}

func validSpanID(value string) bool {
	var id [8]byte
	if len(value) != hex.EncodedLen(len(id)) {
		return false
	}
	_, err := hex.Decode(id[:], []byte(value))
	return err == nil && id != [8]byte{}
}
