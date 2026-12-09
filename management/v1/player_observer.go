package v1

import (
	"context"
	"net/http"
	"slices"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
)

const (
	PlayerObserverQuery           = "player-observer"
	PlayerObserverMembershipQuery = "player-observer-membership"
	PlayerObserverControlAction   = "configure-player-observer"
	PlayerObserverPath            = Prefix + "/observers/player"
	PlayerObserverControlPath     = PlayerObserverPath + "/control"
)

type PlayerObserver struct {
	ControlScope
	Configuration profile.PlayerAOIConfiguration `json:"configuration"`
	Membership    *PlayerObserverMembership      `json:"membership,omitempty"`
	Replayed      bool                           `json:"replayed,omitempty"`
}

// PlayerObserverMembership is the latest completed sample from an explicitly bound
// projection. Its configuration revision can differ from the current configuration.
type PlayerObserverMembership struct {
	ProjectionID   string     `json:"projectionId"`
	Sequence       uint64     `json:"sequence,string"`
	Revision       uint64     `json:"configurationRevision,string"`
	SampledAt      time.Time  `json:"sampledAt"`
	DurationNS     uint64     `json:"captureDurationNs,string"`
	TransitionFrom *time.Time `json:"transitionFrom,omitempty"`
	// PayloadBytes counts the last committed response body before network
	// framing. It does not depend on delivery or client acknowledgement.
	PayloadBytes uint64                               `json:"payloadBytes,string,omitempty"`
	WorkerRead   *PlayerObserverWorkerRead            `json:"workerRead,omitempty"`
	Geometry     *profile.PlayerObservationGeometry   `json:"geometry,omitempty"`
	Exclusions   *profile.PlayerObservationExclusions `json:"exclusions,omitempty"`
	Visible      []string                             `json:"visible"`
	Entered      int                                  `json:"entered"`
	Left         int                                  `json:"left"`
	Reset        bool                                 `json:"reset"`
}

// PlayerObserverWorkerRead is the accepted Worker's pre-visibility candidate read.
type PlayerObserverWorkerRead struct {
	WorkerID              foundation.NodeID `json:"workerId,omitempty"`
	BoundaryContributions uint32            `json:"boundaryContributions"`
	BoundaryCandidates    uint32            `json:"boundaryCandidates"`
	CandidatePayloadBytes uint32            `json:"candidatePayloadBytes"`
	BoundaryMembers       *[]string         `json:"boundaryMembers,omitempty"`
	ReplicaResponseBytes  *uint64           `json:"replicaResponseBytes,string,omitempty"`
}

// PlayerObserverMembershipFromSample copies validated Runtime diagnostics into a
// v1 response without acquiring or advancing an observation cursor.
func PlayerObserverMembershipFromSample(sample profile.PlayerObserverSample) *PlayerObserverMembership {
	if sample.ProjectionID == "" || len(sample.ProjectionID) > 128 || sample.Sequence == 0 || sample.Revision == 0 ||
		sample.SampledAt.IsZero() || sample.Duration < 0 || len(sample.Visible) > profile.MaxPlayerObserverMembership ||
		(sample.Reset && (sample.Entered != 0 || sample.Left != 0)) || sample.Entered < 0 ||
		sample.Entered > len(sample.Visible) || sample.Left < 0 || sample.Left > profile.MaxPlayerObserverMembership {
		return nil
	}
	visible := make([]string, len(sample.Visible))
	var last foundation.EntityID
	for i, id := range sample.Visible {
		if id <= last {
			return nil
		}
		visible[i] = strconv.FormatUint(uint64(id), 10)
		last = id
	}
	var worker *PlayerObserverWorkerRead
	if read := sample.WorkerRead; read.CandidatePayloadBytes != 0 {
		worker = &PlayerObserverWorkerRead{WorkerID: read.Worker, BoundaryContributions: read.BoundaryContributions, BoundaryCandidates: read.BoundaryCandidates,
			CandidatePayloadBytes: read.CandidatePayloadBytes}
		if read.ReplicaBytesMeasured {
			worker.ReplicaResponseBytes = &read.ReplicaResponseBytes
		}
		if read.BoundaryMembers != nil {
			members := make([]string, 0, len(read.BoundaryMembers))
			for _, id := range read.BoundaryMembers {
				if _, visible := slices.BinarySearch(sample.Visible, id); visible {
					members = append(members, strconv.FormatUint(uint64(id), 10))
				}
			}
			worker.BoundaryMembers = &members
		}
	}
	var geometry *profile.PlayerObservationGeometry
	if sample.Geometry.Valid() {
		geometry = &sample.Geometry
	}
	var transitionFrom *time.Time
	if !sample.TransitionFrom.IsZero() {
		if sample.Reset || sample.Sequence <= 1 || !sample.TransitionFrom.Before(sample.SampledAt) {
			return nil
		}
		transitionFrom = &sample.TransitionFrom
	}
	var exclusions *profile.PlayerObservationExclusions
	if sample.Exclusions.Measured {
		exclusions = &sample.Exclusions
	}
	return &PlayerObserverMembership{WorkerRead: worker, Geometry: geometry, Exclusions: exclusions, ProjectionID: sample.ProjectionID, Sequence: sample.Sequence,
		TransitionFrom: transitionFrom,
		Revision:       sample.Revision, SampledAt: sample.SampledAt, DurationNS: uint64(sample.Duration), PayloadBytes: sample.PayloadBytes,
		Visible: visible, Entered: sample.Entered, Left: sample.Left, Reset: sample.Reset}
}

type PlayerObserverReader interface {
	PlayerObserver(context.Context, foundation.WorldID, foundation.SpaceID, foundation.EntityID) (PlayerObserver, error)
}

type PlayerObserverCommand struct {
	Action           string                     `json:"action"`
	Entity           foundation.EntityID        `json:"entityId,string"`
	ExpectedRevision uint64                     `json:"expectedRevision,string"`
	Override         *profile.PlayerAOIOverride `json:"override,omitempty"`
	RequestID        string                     `json:"requestId,omitempty"`
}

func (c PlayerObserverCommand) ConfigurationRequest() profile.PlayerObserverConfigurationRequest {
	request := profile.PlayerObserverConfigurationRequest{Entity: c.Entity, ExpectedRevision: c.ExpectedRevision, RequestID: c.RequestID}
	if c.Override != nil {
		request.Override = *c.Override
	}
	return request
}

func (c PlayerObserverCommand) Validate() error {
	if c.Entity == 0 || c.ExpectedRevision == 0 || !c.ConfigurationRequest().HasValidRequestID() {
		return ErrBadQuery
	}
	switch c.Action {
	case ObserverReset:
		if c.Override == nil {
			return nil
		}
	case ObserverConfigure:
		if c.Override != nil && (c.Override.Radius != nil || c.Override.Hysteresis != nil || c.Override.MaxEntities != nil) {
			return nil
		}
	}
	return ErrBadQuery
}

type PlayerObserverControlBackend interface {
	PlayerObserverControlEnabled() bool
	ManagePlayerObserver(context.Context, ControlScope, PlayerObserverCommand) (PlayerObserver, error)
}

func PlayerObserverHandler(resolve func(*http.Request) (Backend, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		world, space, err := ParseScope(values)
		if err != nil {
			WriteError(w, err)
			return
		}
		field := values["entity"]
		if len(field) != 1 || len(field[0]) > 20 {
			WriteError(w, ErrBadQuery)
			return
		}
		id, err := strconv.ParseUint(field[0], 10, 64)
		if err != nil || id == 0 || strconv.FormatUint(id, 10) != field[0] {
			WriteError(w, ErrBadQuery)
			return
		}
		backend, err := resolve(r)
		if err != nil {
			WriteError(w, err)
			return
		}
		reader, ok := backend.(PlayerObserverReader)
		if !ok {
			WriteError(w, ErrUnsupported)
			return
		}
		result, err := reader.PlayerObserver(r.Context(), world, space, foundation.EntityID(id))
		reply(w, result, err)
	}
}

// DecodePlayerObserverRequest reads the exact bounded Management command envelope.
func DecodePlayerObserverRequest(w http.ResponseWriter, r *http.Request) (ControlScope, PlayerObserverCommand, error) {
	var command PlayerObserverCommand
	target, err := decodeScopedControl(w, r, &command)
	return target, command, err
}

// PlayerObserverControlHandler requires independent scope and mutation authorization.
func PlayerObserverControlHandler(resolve func(*http.Request) (PlayerObserverControlBackend, error),
	audit func(context.Context, ControlScope, PlayerObserverCommand, PlayerObserver, error),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		target, command, err := DecodePlayerObserverRequest(w, r)
		if err != nil {
			WriteError(w, err)
			return
		}
		var result PlayerObserver
		if err = command.Validate(); err == nil {
			var backend PlayerObserverControlBackend
			backend, err = resolve(r)
			if err == nil && !backend.PlayerObserverControlEnabled() {
				err = ErrUnsupported
			}
			if err == nil {
				result, err = backend.ManagePlayerObserver(r.Context(), target, command)
			}
		}
		if audit != nil {
			audit(r.Context(), target, command, result, err)
		}
		reply(w, result, err)
	}
}

func (c *Client) PlayerObserver(ctx context.Context, world foundation.WorldID, space foundation.SpaceID, entity foundation.EntityID) (PlayerObserver, error) {
	if entity == 0 || world == "" || space == "" {
		return PlayerObserver{}, ErrBadQuery
	}
	q := scope(world, space)
	q.Set("entity", strconv.FormatUint(uint64(entity), 10))
	var result PlayerObserver
	if err := c.get(ctx, "/observers/player", q, &result); err != nil {
		return PlayerObserver{}, err
	}
	if result.InstanceID == "" || c.instance != "" && result.InstanceID != c.instance ||
		result.WorldID != world || result.SpaceID != space || result.Configuration.Entity != entity || result.Configuration.Revision == 0 {
		return PlayerObserver{}, ErrUnavailable
	}
	if sample := result.Membership; sample != nil {
		if sample.ProjectionID == "" || len(sample.ProjectionID) > 128 || sample.Sequence == 0 || sample.Revision == 0 ||
			sample.SampledAt.IsZero() || sample.Visible == nil || len(sample.Visible) > profile.MaxPlayerObserverMembership ||
			(sample.Reset && (sample.Entered != 0 || sample.Left != 0)) ||
			sample.Entered < 0 || sample.Entered > len(sample.Visible) || sample.Left < 0 || sample.Left > profile.MaxPlayerObserverMembership ||
			sample.Geometry != nil && !sample.Geometry.Valid() || !sample.validBoundaryMembership() ||
			(sample.TransitionFrom != nil && (sample.Reset || sample.Sequence <= 1 ||
				sample.TransitionFrom.IsZero() || !sample.TransitionFrom.Before(sample.SampledAt))) {
			return PlayerObserver{}, ErrUnavailable
		}
		var last uint64
		for _, value := range sample.Visible {
			id, err := strconv.ParseUint(value, 10, 64)
			if err != nil || id <= last || strconv.FormatUint(id, 10) != value {
				return PlayerObserver{}, ErrUnavailable
			}
			last = id
		}
	}
	return result, nil
}

func (p PlayerObserverMembership) validBoundaryMembership() bool {
	read := p.WorkerRead
	if read == nil {
		return true
	}
	if read.CandidatePayloadBytes == 0 || len(read.WorkerID) > 256 || read.BoundaryContributions == 0 && read.BoundaryCandidates != 0 {
		return false
	}
	if read.BoundaryMembers == nil {
		return true
	}
	members := *read.BoundaryMembers
	if len(members) > len(p.Visible) || uint64(len(members)) > uint64(read.BoundaryCandidates) {
		return false
	}
	var previous uint64
	for _, member := range members {
		id, err := strconv.ParseUint(member, 10, 64)
		if err != nil || id <= previous || !slices.Contains(p.Visible, member) {
			return false
		}
		previous = id
	}
	return true
}

func (c *Client) ManagePlayerObserver(ctx context.Context, target ControlScope, command PlayerObserverCommand) (PlayerObserver, error) {
	if err := command.Validate(); err != nil {
		return PlayerObserver{}, err
	}
	var result PlayerObserver
	if err := c.submitControl(ctx, PlayerObserverControlPath, target, command, &result); err != nil {
		return PlayerObserver{}, err
	}
	if result.ControlScope != target || result.Configuration.Entity != command.Entity ||
		result.Configuration.Revision < command.ExpectedRevision || result.Configuration.Revision-command.ExpectedRevision > 1 ||
		(result.Replayed && command.RequestID == "") {
		return PlayerObserver{}, ErrUnavailable
	}
	return result, nil
}
