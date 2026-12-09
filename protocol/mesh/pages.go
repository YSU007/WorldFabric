package mesh

import (
	"context"
	"errors"
	"net/http"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

const (
	QueryPagePath        = "/v2/query/page"
	ReplicaPagePath      = "/internal/v2/replica/page"
	CandidateQueryPath   = "/internal/v3/query/candidates"
	CandidatePagePath    = "/internal/v3/query/candidates/page"
	CandidateUnsupported = "candidate_query_unsupported"

	// Snapshot budgets bound reassembly as well as server retention.
	MaxObservationBytes = 64 << 20
	MaxObservationPages = 20
)

type PageCursor struct {
	Cursor  string `json:"cursor,omitempty"`
	Index   uint32 `json:"index,omitempty"`
	Release bool   `json:"release,omitempty"`
}

type QueryPageRequest struct {
	PageCursor
	Bounds foundation.Bounds `json:"bounds"`
}

// CandidatePageRequest observes a rectangle and one globally requested kind.
// It uses the trusted profile credential because it includes unprojected views.
type CandidatePageRequest struct {
	PageCursor
	Bounds        foundation.Bounds       `json:"bounds"`
	Regions       []foundation.Bounds     `json:"regions,omitempty"`
	ChunkCoverage *interest.ChunkCoverage `json:"chunk_coverage,omitempty"`
	GlobalKind    string                  `json:"global_kind,omitempty"`
}

func (r CandidatePageRequest) Selection() ReplicaRequest {
	return ReplicaRequest{Bounds: r.Bounds, Regions: r.Regions, ChunkCoverage: r.ChunkCoverage, GlobalKind: r.GlobalKind}
}

type ReplicaPageRequest struct {
	PageCursor
	ReplicaRequest
	SupplierFence *SupplierSnapshotFence `json:"supplier_fence,omitempty"`
}

type ReplicaPageVersion struct {
	Generation string `json:"generation"`
	Base       uint64 `json:"base"`
	Sequence   uint64 `json:"sequence"`
	Reset      bool   `json:"reset"`
}

type ObservationPage[T any] struct {
	Cursor          string              `json:"cursor,omitempty"`
	Index           uint32              `json:"index"`
	Pages           uint32              `json:"pages"`
	TopologyVersion uint64              `json:"topology_version"`
	Replica         *ReplicaPageVersion `json:"replica,omitempty"`
	Items           []T                 `json:"items"`
}

func ResponseLimited(err error) bool {
	var status *HTTPError
	return errors.As(err, &status) && status.Status == http.StatusServiceUnavailable && status.Code == "response_limit"
}

func ObservationUnsupported(err error) bool {
	var status *HTTPError
	return errors.As(err, &status) && status.Status == http.StatusNotFound
}

var ErrObservationLimits = errors.New("invalid or oversized observation snapshot")

// ReadObservation reads every page from the same endpoint. It returns no
// items after a broken or revoked cursor, and releases server state when done.
func ReadObservation[T any](ctx context.Context, client *http.Client, endpoint, path, secret string,
	firstRequest any,
) (ObservationPage[T], error) {
	page, _, err := ReadMeasuredObservation[T](ctx, client, endpoint, path, secret, firstRequest)
	return page, err
}

// ReadMeasuredObservation also reports the application response bytes of the
// accepted pages. Release acknowledgements and failed transactions are excluded.
func ReadMeasuredObservation[T any](ctx context.Context, client *http.Client, endpoint, path, secret string,
	firstRequest any,
) (ObservationPage[T], int, error) {
	var first ObservationPage[T]
	bytes, err := call(ctx, client, endpoint, path, secret, firstRequest, &first)
	if err != nil {
		return ObservationPage[T]{}, 0, err
	}
	if first.Index != 0 || first.Pages == 0 || first.Pages > MaxObservationPages || first.TopologyVersion == 0 ||
		(first.Pages == 1 && first.Cursor != "") ||
		(first.Pages > 1 && (len(first.Cursor) != 32 || len(first.Items) == 0)) {
		return ObservationPage[T]{}, 0, ErrObservationLimits
	}
	if first.Cursor != "" {
		defer func() {
			release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 200*time.Millisecond)
			defer cancel()
			_ = Call(release, client, endpoint, path, secret, PageCursor{Cursor: first.Cursor, Release: true}, nil)
		}()
	}
	for index := uint32(1); index < first.Pages; index++ {
		var next ObservationPage[T]
		size, err := call(ctx, client, endpoint, path, secret, PageCursor{Cursor: first.Cursor, Index: index}, &next)
		if err != nil {
			return ObservationPage[T]{}, 0, err
		}
		bytes += size
		if bytes > MaxObservationBytes || next.Index != index || next.Cursor != first.Cursor ||
			next.Pages != first.Pages || next.TopologyVersion != first.TopologyVersion ||
			!sameReplicaVersion(next.Replica, first.Replica) || len(next.Items) == 0 {
			return ObservationPage[T]{}, 0, ErrObservationLimits
		}
		first.Items = append(first.Items, next.Items...)
	}
	if err := ctx.Err(); err != nil {
		return ObservationPage[T]{}, 0, err
	}
	return first, bytes, nil
}

func sameReplicaVersion(a, b *ReplicaPageVersion) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
