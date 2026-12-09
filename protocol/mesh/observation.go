package mesh

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

const (
	ObservedQueryPath          = "/internal/v4/observation"
	ObservedCandidateQueryPath = "/internal/v4/observation/candidates"
	ReleaseObserverPath        = "/internal/v4/observation/release"
	ObserverStaleCode          = "observer_stale"
	ObserverLimitCode          = "observer_limit"
)

// ObservationDiagnosticsHeader requests and returns per-call diagnostics on
// the trusted retained-observation routes. Legacy workers ignore the request
// header and omit the response header.
const (
	ObservationDiagnosticsHeader  = "WorldFabric-Observation-Diagnostics"
	ObservationAttributionHeader  = "WorldFabric-Observation-Attribution"
	ObservationWorkerHeader       = "WorldFabric-Observation-Worker"
	ObservationReplicaBytesHeader = "WorldFabric-Observation-Replica-Response-Bytes"
	MaxObservationBoundaryMembers = 128
)

type ObservationReadDiagnostics struct {
	// Worker served the retained query. It may have merged remote candidates.
	Worker                foundation.NodeID
	BoundaryContributions uint32
	BoundaryCandidates    uint32
	CandidatePayloadBytes uint32
	ReplicaResponseBytes  uint64
	ReplicaBytesMeasured  bool
	// BoundaryMembers reports the exact winning candidates from held boundary
	// replicas when the Worker can attribute the complete result.
	BoundaryMembers []foundation.EntityID
}

func (d ObservationReadDiagnostics) Header() string {
	var header strings.Builder
	header.WriteString(strconv.FormatUint(uint64(d.BoundaryContributions), 10))
	header.WriteByte(':')
	header.WriteString(strconv.FormatUint(uint64(d.BoundaryCandidates), 10))
	if d.BoundaryMembers != nil {
		header.WriteByte(':')
		for index, id := range d.BoundaryMembers {
			if index != 0 {
				header.WriteByte(',')
			}
			header.WriteString(strconv.FormatUint(uint64(id), 10))
		}
	}
	return header.String()
}

func ObservationWorkerHeaderValue(worker foundation.NodeID) string {
	if !validObservationWorker(string(worker)) {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(worker))
}

func parseObservationWorker(header string) foundation.NodeID {
	if len(header) > base64.RawURLEncoding.EncodedLen(256) {
		return ""
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(header)
	if err != nil || !validObservationWorker(string(raw)) {
		return ""
	}
	return foundation.NodeID(raw)
}

func validObservationWorker(value string) bool {
	return value != "" && len(value) <= 256 && utf8.ValidString(value) &&
		strings.TrimSpace(value) == value && !strings.ContainsFunc(value, unicode.IsControl)
}

func CallObservedWithDiagnostics(ctx context.Context, client *http.Client, endpoint, path, secret string, input, output any) (ObservationReadDiagnostics, error) {
	if path != ObservedQueryPath && path != ObservedCandidateQueryPath {
		return ObservationReadDiagnostics{}, errors.New("diagnostics require a retained observation route")
	}
	headers := http.Header{
		ObservationDiagnosticsHeader: []string{"1"},
		ObservationAttributionHeader: []string{"1"},
	}
	var value, worker, replicaBytes string
	bytes, err := callHTTP(ctx, client, endpoint, path, secret, input, output, headers,
		responseHeader{name: ObservationDiagnosticsHeader, destination: &value},
		responseHeader{name: ObservationWorkerHeader, destination: &worker},
		responseHeader{name: ObservationReplicaBytesHeader, destination: &replicaBytes})
	if err != nil || value == "" {
		return ObservationReadDiagnostics{}, err
	}
	left, right, ok := strings.Cut(value, ":")
	right, members, attributed := strings.Cut(right, ":")
	hits, hitErr := strconv.ParseUint(left, 10, 32)
	candidates, candidateErr := strconv.ParseUint(right, 10, 32)
	if !ok || hitErr != nil || candidateErr != nil || hits == 0 && candidates != 0 || bytes <= 0 || bytes >= MaxBody {
		// The diagnostic is optional. A missing or invalid header is not a game
		// observation failure.
		return ObservationReadDiagnostics{}, nil
	}
	var ids []foundation.EntityID
	if attributed {
		ids = parseBoundaryMembers(members, candidates)
	}
	bodyBytes, bodyErr := strconv.ParseUint(replicaBytes, 10, 64)
	measured := bodyErr == nil && strconv.FormatUint(bodyBytes, 10) == replicaBytes
	if !measured {
		bodyBytes = 0
	}
	return ObservationReadDiagnostics{Worker: parseObservationWorker(worker),
		ReplicaResponseBytes: bodyBytes, ReplicaBytesMeasured: measured,
		BoundaryContributions: uint32(hits), BoundaryCandidates: uint32(candidates),
		CandidatePayloadBytes: uint32(bytes), BoundaryMembers: ids}, nil
}

func parseBoundaryMembers(raw string, candidates uint64) []foundation.EntityID {
	if raw == "" {
		return []foundation.EntityID{}
	}
	if len(raw) > MaxObservationBoundaryMembers*21 {
		return nil
	}
	count := strings.Count(raw, ",") + 1
	if count > MaxObservationBoundaryMembers || uint64(count) > candidates {
		return nil
	}
	members := make([]foundation.EntityID, 0, count)
	var previous uint64
	for _, item := range strings.Split(raw, ",") {
		id, err := strconv.ParseUint(item, 10, 64)
		if err != nil || id <= previous || strconv.FormatUint(id, 10) != item {
			return nil
		}
		members = append(members, foundation.EntityID(id))
		previous = id
	}
	return members
}

// ObserverOperation identifies one trusted observation request. ValidUntilUnixMS
// bounds how long an already-issued request can be replayed after a release.
type ObserverOperation struct {
	World            foundation.WorldID `json:"world"`
	Space            foundation.SpaceID `json:"space"`
	ID               string             `json:"observer_id"`
	Serial           uint64             `json:"serial"`
	ValidUntilUnixMS int64              `json:"valid_until_unix_ms"`
}

func (o ObserverOperation) ValidIdentity() bool {
	if len(o.ID) != 32 || o.Serial == 0 {
		return false
	}
	_, err := hex.DecodeString(o.ID)
	return err == nil
}

type ObservedQuery struct {
	ObserverOperation
	Bounds foundation.Bounds `json:"bounds"`
}

// ObservedCandidateQuery retains the same conservative selection as the
// stateless candidate query. It never carries a caller-supplied replica cursor.
type ObservedCandidateQuery struct {
	ObserverOperation
	Bounds        foundation.Bounds       `json:"bounds"`
	Regions       []foundation.Bounds     `json:"regions,omitempty"`
	ChunkCoverage *interest.ChunkCoverage `json:"chunk_coverage,omitempty"`
	GlobalKind    string                  `json:"global_kind,omitempty"`
}

func (r ObservedCandidateQuery) Selection() ReplicaRequest {
	return ReplicaRequest{Bounds: r.Bounds, Regions: r.Regions, ChunkCoverage: r.ChunkCoverage, GlobalKind: r.GlobalKind}
}
