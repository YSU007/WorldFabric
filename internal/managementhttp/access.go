package managementhttp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const (
	maxAccessFile = 64 << 10
	maxPrincipals = 32
)

type role string

const (
	viewer        role = "Viewer"
	developer     role = "Developer"
	tester        role = "Tester"
	operator      role = "Operator"
	administrator role = "Administrator"
)

type permission string

const (
	inspect     permission = "inspect"
	diagnostics permission = "diagnostics"
	trace       permission = "trace"
	control     permission = "control"
)

type accessConfig struct {
	Principals []principalConfig `json:"principals"`
}

type principalConfig struct {
	ID          string               `json:"id"`
	Role        role                 `json:"role"`
	TokenSHA256 string               `json:"tokenSha256"`
	Worlds      []foundation.WorldID `json:"worlds"`
	Control     []string             `json:"control,omitempty"`
}

type principal struct {
	id        string
	role      role
	hash      [sha256.Size]byte
	worlds    []foundation.WorldID
	controls  []string
	limiter   RequestLimiter
	slots     chan struct{}
	tileSlots chan struct{}
}

type policy struct {
	principals []*principal
	global     RequestLimiter
	slots      chan struct{}
	logger     *slog.Logger
}

func loadPolicy(path string, logger *slog.Logger) (*policy, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read Management access configuration: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("decode Management access configuration: %w", err)
	}
	if !info.Mode().IsRegular() || info.Size() > maxAccessFile {
		return nil, errors.New("Management access configuration requires a bounded regular file")
	}
	decoder := json.NewDecoder(io.LimitReader(file, maxAccessFile))
	decoder.DisallowUnknownFields()
	var config accessConfig
	if err := decoder.Decode(&config); err != nil {
		return nil, errors.New("invalid Management access configuration")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("invalid trailing Management access configuration")
	}
	return newPolicy(config, logger)
}

func newPolicy(config accessConfig, logger *slog.Logger) (*policy, error) {
	if len(config.Principals) == 0 || len(config.Principals) > maxPrincipals {
		return nil, errors.New("Management access configuration requires 1 to 32 principals")
	}
	if logger == nil {
		logger = slog.Default()
	}
	p := &policy{slots: make(chan struct{}, 32), logger: logger}
	seenIDs := make(map[string]bool)
	seenTokens := make(map[[sha256.Size]byte]bool)
	for _, item := range config.Principals {
		validRole := slices.Contains([]role{viewer, developer, tester, operator, administrator}, item.Role)
		if !identifier(item.ID) || !validRole || len(item.Worlds) == 0 || len(item.Worlds) > 16 || seenIDs[item.ID] {
			return nil, errors.New("invalid Management principal")
		}
		presented, err := hex.DecodeString(item.TokenSHA256)
		if err != nil || len(presented) != sha256.Size {
			return nil, errors.New("invalid Management token digest")
		}
		var digest [sha256.Size]byte
		copy(digest[:], presented)
		if seenTokens[digest] {
			return nil, errors.New("Management principal token digests must be distinct")
		}
		for _, world := range item.Worlds {
			if _, _, err := v1.ParseScope(url.Values{"world": {string(world)}, "space": {"scope"}}); err != nil {
				return nil, errors.New("invalid Management World scope")
			}
		}
		for i, action := range item.Control {
			if !AllowsControl(string(item.Role)) ||
				!slices.Contains([]string{v1.CancelTopologyAction, v1.TopologyApplyAction, v1.TopologyRetargetAction, v1.AuthorityOffloadAction, v1.NodeAdmissionAction, v1.NodeRetirementAction, v1.NodeDrainAction, v1.EntityDespawnAction, v1.TraceCaptureAction, v1.RecordingCaptureAction, v1.DebugObserverControlAction, v1.PlayerObserverControlAction}, action) ||
				slices.Index(item.Control, action) != i {
				return nil, errors.New("invalid Management control grants")
			}
		}
		seenIDs[item.ID] = true
		seenTokens[digest] = true
		p.principals = append(p.principals, &principal{
			id: item.ID, role: item.Role, hash: digest, worlds: slices.Clone(item.Worlds), controls: slices.Clone(item.Control),
			slots: make(chan struct{}, 4), tileSlots: make(chan struct{}, 2),
		})
	}
	return p, nil
}

func identifier(value string) bool {
	return len(value) > 0 && len(value) <= 128 && strings.IndexFunc(value, func(r rune) bool {
		return r != '-' && r != '_' && r != '.' && !(r >= '0' && r <= '9') &&
			!(r >= 'a' && r <= 'z') && !(r >= 'A' && r <= 'Z')
	}) == -1
}

func (p *policy) authenticate(headers http.Header) *principal {
	values := headers.Values("Authorization")
	if len(values) != 1 {
		return nil
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") {
		return nil
	}
	if !validToken(token) {
		return nil
	}
	hash := sha256.Sum256([]byte(token))
	var matching *principal
	for _, entry := range p.principals {
		if subtle.ConstantTimeCompare(hash[:], entry.hash[:]) == 1 {
			matching = entry
		}
	}
	return matching
}

func (p *principal) permits(required permission) bool {
	return AllowsRead(string(p.role), string(required))
}

func (p *principal) permitsControl(action string) bool {
	return AllowsControl(string(p.role)) && slices.Contains(p.controls, action)
}

func AllowsRead(identityRole, operation string) bool {
	subject := role(identityRole)
	if !slices.Contains([]role{viewer, developer, tester, operator, administrator}, subject) {
		return false
	}
	switch permission(operation) {
	case inspect:
		return true
	case diagnostics:
		return subject != viewer
	case trace:
		return subject == developer || subject == administrator
	}
	return false
}

func AllowsControl(identityRole string) bool {
	return role(identityRole) == operator || role(identityRole) == administrator
}

type RequestLimiter struct {
	mu      sync.Mutex
	expires time.Time
	used    int
}

func (b *RequestLimiter) Allow(now time.Time, limit int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !now.Before(b.expires) {
		b.expires, b.used = now.Add(time.Second), 0
	}
	if b.used >= limit {
		return false
	}
	b.used++
	return true
}

type route struct {
	operation string
	required  permission
	stream    bool
}

func managementRoute(path string) route {
	switch path {
	case v1.TopologyProgressPath:
		return route{"topology_progress", diagnostics, false}
	case v1.ControlPath:
		return route{v1.CancelTopologyAction, control, false}
	case v1.TopologyApplyPath:
		return route{v1.TopologyApplyAction, control, false}
	case v1.TopologyRetargetPath:
		return route{v1.TopologyRetargetAction, control, false}
	case v1.AuthorityOffloadPath:
		return route{v1.AuthorityOffloadAction, control, false}
	case v1.NodeAdmissionPath:
		return route{v1.NodeAdmissionAction, control, false}
	case v1.NodeRetirementPath:
		return route{v1.NodeRetirementAction, control, false}
	case v1.NodeDrainPath:
		return route{v1.NodeDrainAction, control, false}
	case v1.EntityDespawnPath:
		return route{v1.EntityDespawnAction, control, false}
	case v1.TraceCapturePath:
		return route{v1.TraceCaptureAction, control, false}
	case v1.RecordingCapturePath:
		return route{v1.RecordingCaptureAction, control, false}
	case v1.Prefix + "/capabilities":
		return route{"capabilities", inspect, false}
	case v1.Prefix + "/snapshot":
		return route{"snapshot", inspect, false}
	case v1.ViewportPath:
		return route{v1.ViewportQuery, inspect, false}
	case v1.PlayerObserverControlPath:
		return route{v1.PlayerObserverControlAction, control, false}
	case v1.PlayerObserverDensityPath:
		return route{v1.PlayerObserverDensityQuery, diagnostics, false}
	case v1.PlayerObserverPath:
		return route{v1.PlayerObserverQuery, diagnostics, false}
	case v1.DebugObserverControlPath:
		return route{v1.DebugObserverControlAction, control, false}
	case v1.WorldOverviewPath:
		return route{v1.WorldOverviewQuery, diagnostics, false}
	case v1.DebugObserversPath:
		return route{v1.DebugObserversQuery, diagnostics, false}
	case v1.BoundaryGhostRegionsPath:
		return route{v1.BoundaryGhostRegionsQuery, diagnostics, false}
	case v1.ChunkPopulationPath:
		return route{v1.ChunkPopulationQuery, diagnostics, false}
	case v1.SpatialTilesPath:
		return route{v1.SpatialTilesQuery, diagnostics, false}
	case v1.SpatialTileStreamPath:
		return route{v1.SpatialTileStreamQuery, diagnostics, true}
	case v1.WideViewportPath:
		return route{v1.WideViewportQuery, inspect, false}
	case v1.Prefix + "/entities":
		return route{"entities", inspect, false}
	case v1.Prefix + "/events":
		return route{"events", inspect, false}
	case v1.Prefix + "/events/watch":
		return route{"event_watch", inspect, true}
	case v1.Prefix + "/diagnostics":
		return route{"diagnostics", diagnostics, false}
	case v1.Prefix + "/topology":
		return route{"topology", diagnostics, false}
	case v1.Prefix + "/storage":
		return route{"storage", diagnostics, false}
	}
	if strings.HasPrefix(path, v1.ChunkPopulationPath+"/") {
		return route{v1.ChunkPopulationQuery, diagnostics, false}
	}
	if strings.HasPrefix(path, v1.ChunkPath+"/") {
		return route{v1.ChunkQuery, inspect, false}
	}
	if strings.HasPrefix(path, v1.Prefix+"/entity/") {
		return route{"entity", inspect, false}
	}
	if strings.HasPrefix(path, v1.Prefix+"/traces/") {
		return route{"trace", trace, false}
	}
	return route{operation: "unknown"}
}

type mutationAuditKey struct{}

func auditAuthorityOffload(ctx context.Context, command v1.AuthorityOffloadRequest, receipt v1.AuthorityOffloadReceipt, err error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	// An operation ID can be provided by a client. Record its digest and the
	// exact scoped target without echoing a body or any authentication values.
	digest := sha256.Sum256([]byte(command.MigrationID))
	*fields = append(*fields, "entity", command.EntityID, "source_epoch", command.SourceEpoch,
		"target_worker", command.TargetWorker, "target_cell", command.TargetCell, "migration_id_sha256", hex.EncodeToString(digest[:]))
	if err == nil {
		*fields = append(*fields, "outcome", receipt.Outcome, "revision", receipt.Revision)
	}
}

func auditTopologyApply(ctx context.Context, command v1.TopologyApplyRequest, receipt v1.TopologyApplyReceipt, err error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	digest := sha256.Sum256([]byte(command.Plan.ChangeID))
	fingerprint, _ := command.Plan.Fingerprint()
	*fields = append(*fields, "change_id_sha256", hex.EncodeToString(digest[:]),
		"plan_sha256", fingerprint, "expected_topology_version", command.Plan.ExpectedVersion, "cells", len(command.Plan.Assignments))
	if err == nil {
		*fields = append(*fields, "outcome", receipt.Outcome, "topology_version", receipt.TopologyVersion)
	}
}

func auditTopologyRetarget(ctx context.Context, command v1.TopologyRetargetRequest, receipt v1.TopologyRetargetReceipt, err error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	digest := sha256.Sum256([]byte(command.ChangeID))
	*fields = append(*fields, "change_id_sha256", hex.EncodeToString(digest[:]),
		"failed_worker", command.FailedWorker, "replacement_worker", command.ReplacementWorker)
	if err == nil {
		*fields = append(*fields, "outcome", receipt.Outcome)
	}
}

func auditNodeAdmission(ctx context.Context, command v1.NodeAdmissionRequest, receipt v1.NodeAdmissionReceipt, err error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	digest := sha256.Sum256([]byte(command.RequestID))
	*fields = append(*fields, "worker", command.WorkerID, "cell", command.CellID, "zone", command.Zone,
		"request_id_sha256", hex.EncodeToString(digest[:]))
	if err == nil {
		*fields = append(*fields, "outcome", receipt.Outcome)
	}
}

func auditNodeRetirement(ctx context.Context, command v1.NodeRetirementRequest, receipt v1.NodeRetirementReceipt, err error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	digest := sha256.Sum256([]byte(command.RequestID))
	*fields = append(*fields, "worker", command.WorkerID, "request_id_sha256", hex.EncodeToString(digest[:]))
	if err == nil {
		*fields = append(*fields, "cell", receipt.CellID, "zone", receipt.Zone, "outcome", receipt.Outcome)
	}
}

func auditNodeDrain(ctx context.Context, command v1.NodeDrainRequest, receipt v1.NodeDrainReceipt, err error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	digest := sha256.Sum256([]byte(command.RequestID))
	*fields = append(*fields, "source_worker", command.SourceWorker, "source_cell", command.SourceCell,
		"target_worker", command.TargetWorker, "target_cell", command.TargetCell,
		"expected_topology_version", command.ExpectedVersion, "request_id_sha256", hex.EncodeToString(digest[:]))
	if err == nil {
		*fields = append(*fields, "outcome", receipt.Outcome, "change_id", receipt.ChangeID, "topology_version", receipt.TopologyVersion)
	}
}

func auditEntityDespawn(ctx context.Context, command v1.EntityDespawnRequest, receipt v1.EntityDespawnReceipt, err error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	digest := sha256.Sum256([]byte(command.RequestID))
	*fields = append(*fields, "entity", command.EntityID, "worker", command.Worker, "cell", command.Cell,
		"expected_epoch", command.ExpectedEpoch, "expected_version", command.ExpectedVersion,
		"request_id_sha256", hex.EncodeToString(digest[:]))
	if err == nil {
		*fields = append(*fields, "outcome", receipt.Outcome, "revision", receipt.Revision)
	}
}

func auditTraceCapture(ctx context.Context, request v1.TraceCaptureRequest, receipt v1.TraceCaptureReceipt, err error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	digest := sha256.Sum256([]byte(request.RequestID))
	*fields = append(*fields, "worker", request.Worker, "duration_seconds", request.DurationSeconds,
		"request_id_sha256", hex.EncodeToString(digest[:]))
	if err == nil {
		*fields = append(*fields, "outcome", receipt.Outcome, "started_at", receipt.StartedAt, "ends_at", receipt.EndsAt)
	}
}

func auditDebugObserver(ctx context.Context, target v1.ControlScope, command v1.DebugObserverCommand, result v1.DebugObserverReceipt, _ error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	*fields = append(*fields, "space", target.SpaceID, "observer_operation", command.Action,
		"observer", max(command.ID, result.ID), "expected_revision", command.ExpectedRevision)
	if result.Observer != nil {
		*fields = append(*fields, "applied_revision", result.Observer.Revision)
	}
}

func auditPlayerObserver(ctx context.Context, target v1.ControlScope, command v1.PlayerObserverCommand, result v1.PlayerObserver, _ error) {
	fields, ok := ctx.Value(mutationAuditKey{}).(*[]any)
	if !ok {
		return
	}
	*fields = append(*fields, "space", target.SpaceID, "observer_operation", command.Action,
		"player_entity", command.Entity, "expected_revision", command.ExpectedRevision)
	if result.Configuration.Revision != 0 {
		*fields = append(*fields, "applied_revision", result.Configuration.Revision, "receipt_replayed", result.Replayed)
	}
}

func (p *policy) protect(backend v1.Backend, mutations map[string]http.HandlerFunc) http.Handler {
	next := v1.Handler(backend)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		route := managementRoute(request.URL.Path)
		if (route.operation == "events" || route.operation == "event_watch") && (request.URL.Query().Has("debugObserver") || request.URL.Query().Has("playerObserver")) {
			route.required = diagnostics
		}
		w := &auditedResponse{ResponseWriter: writer, status: http.StatusOK}
		var subject string
		var world foundation.WorldID
		var instance string
		var mutationDetails []any
		defer func() {
			fields := []any{"operation", route.operation, "principal", subject, "world", world, "instance", instance, "status", w.status}
			p.logger.Info("management access", append(fields, mutationDetails...)...)
		}()
		w.Header().Set(v1.VersionHeader, v1.Version)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if request.TLS == nil || !SameOrigin(request) {
			failAccess(w, http.StatusForbidden, "permission_denied")
			return
		}
		if !p.global.Allow(time.Now(), 120) || !admit(p.slots) {
			failAccess(w, http.StatusTooManyRequests, "rate_limited")
			return
		}
		defer func() { <-p.slots }()
		auth := p.authenticate(request.Header)
		if auth == nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			failAccess(w, http.StatusUnauthorized, "unauthenticated")
			return
		}
		subject = auth.id
		if !auth.limiter.Allow(time.Now(), 24) || !admit(auth.slots) {
			failAccess(w, http.StatusTooManyRequests, "rate_limited")
			return
		}
		defer func() { <-auth.slots }()
		isControl := route.required == control
		method := http.MethodGet
		permitted := auth.permits(route.required)
		if isControl {
			method = http.MethodPost
			permitted = auth.permitsControl(route.operation)
		}
		if request.Method != method || !permitted {
			failAccess(w, http.StatusForbidden, "permission_denied")
			return
		}
		if route.operation == v1.SpatialTileStreamQuery {
			if !admit(auth.tileSlots) {
				failAccess(w, http.StatusTooManyRequests, "rate_limited")
				return
			}
			defer func() { <-auth.tileSlots }()
		}
		if len(request.TransferEncoding) > 0 || len(request.URL.RawQuery) > 4096 ||
			(!isControl && request.ContentLength != 0) ||
			(isControl && (request.ContentLength <= 0 || request.ContentLength > v1.ControlRequestLimit(route.operation))) {
			v1.WriteError(w, v1.ErrRequestTooLarge)
			return
		}
		scopeCtx, finish := context.WithTimeout(request.Context(), time.Second)
		caps, err := backend.Capabilities(scopeCtx)
		finish()
		if err != nil {
			v1.WriteError(w, err)
			return
		}
		world, instance = caps.WorldID, caps.InstanceID
		if !slices.Contains(auth.worlds, world) || !validScope(request, caps, route.operation == "capabilities") ||
			(isControl && request.URL.Query().Get("instance") != instance) {
			failAccess(w, http.StatusForbidden, "permission_denied")
			return
		}
		if route.operation == "capabilities" {
			caps = v1.WithSpatialTileRegionCapability(v1.WithSpatialTileStreamCapability(v1.WithTraceAssociationCapability(caps)))
			caps.Permissions = []string{string(inspect)}
			caps.Control = []string{}
			for _, action := range auth.controls {
				if mutations[action] != nil && auth.permitsControl(action) {
					caps.Control = append(caps.Control, action)
				}
			}
			caps.PlayerObserverRequestRetries = caps.PlayerObserverRequestRetries && slices.Contains(caps.Control, v1.PlayerObserverControlAction)
			if len(caps.Control) != 0 {
				caps.Permissions = append(caps.Permissions, string(control))
			}
			if auth.permits(diagnostics) {
				caps.Permissions = append(caps.Permissions, string(diagnostics))
			} else {
				caps.Diagnostics = []string{}
				caps.Spaces = slices.Clone(caps.Spaces)
				for i := range caps.Spaces {
					caps.Spaces[i].SpatialTileDepth = 0
					caps.Spaces[i].ChunkPopulation = false
					caps.Spaces[i].SpatialTileKinds = nil
					caps.Spaces[i].SpatialTileMovers = false
					caps.Spaces[i].SpatialTilePlanMovers = false
					caps.Spaces[i].CommittedSpatialTileKinds = nil
					caps.Spaces[i].DebugObservers = false
					caps.Spaces[i].DebugObserverSources = nil
					caps.Spaces[i].PlayerObservers = false
					caps.Spaces[i].PlayerObserverEventSources = nil
					caps.Spaces[i].PlayerObserverSources = nil
				}
				caps.Queries = slices.DeleteFunc(slices.Clone(caps.Queries), func(query string) bool {
					return query == v1.ClusterTopologyQuery || query == "topology" || query == "storage-status" || query == v1.TopologyProgressQuery || query == v1.WorldOverviewQuery || query == v1.ChunkPopulationQuery || query == v1.PositionedTimerPopulationQuery || query == v1.SpatialTilesQuery || query == v1.BoundaryGhostRegionsQuery || query == v1.SpatialTileMoversQuery || query == v1.SpatialTilePlanMoversQuery || query == v1.SpatialTileKindsQuery || query == v1.SpatialTileKindCountsQuery || query == v1.CommittedSpatialTileKindsQuery || query == v1.CommittedSpatialTileKindCountsQuery || query == v1.WorkerSpatialTilesQuery || query == v1.CommittedSpatialTilesQuery || query == v1.AuthoritySpatialTilesQuery || query == v1.SpatialAuthorityCountsQuery || query == v1.SpatialRegionAuthorityCountsQuery || query == v1.SpatialRegionTimerCountsQuery || query == v1.CommittedSpatialTileMoversQuery || query == v1.CommittedSpatialTilePlanMoversQuery || query == v1.SpatialCellCountsQuery || query == v1.SpatialTileStreamQuery || query == v1.SpatialTileRegionQuery || query == v1.SpatialTileZoomQuery || query == v1.DebugObserversQuery || query == v1.DebugObserverDensityQuery || query == v1.DebugObserverPeriodicQuery || query == v1.DebugObserverTargetQuery || query == v1.DebugObserverComparisonQuery || query == v1.DebugObserverEventQuery || query == v1.PlayerObserverQuery || query == v1.PlayerObserverEventQuery || query == v1.PlayerObserverMembershipQuery || query == v1.PlayerObserverDensityQuery || query == v1.ObserverDensityRegionQuery
				})
			}
			if auth.permits(trace) {
				caps.Permissions = append(caps.Permissions, string(trace))
			} else {
				caps.Queries = slices.DeleteFunc(slices.Clone(caps.Queries), func(query string) bool { return query == "trace-query" || query == v1.TraceAssociationQuery })
			}
			v1.WriteJSON(w, caps)
			return
		}
		if route.stream {
			next.ServeHTTP(w, request)
			return
		}
		ctx, cancel := context.WithTimeout(request.Context(), 3*time.Second)
		defer cancel()
		if isControl {
			writeControl := mutations[route.operation]
			if writeControl == nil {
				v1.WriteError(w, v1.ErrUnsupported)
				return
			}
			ctx = context.WithValue(ctx, mutationAuditKey{}, &mutationDetails)
			writeControl.ServeHTTP(w, request.WithContext(ctx))
			return
		}
		next.ServeHTTP(w, request.WithContext(ctx))
	})
}

func admit(slots chan struct{}) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func validScope(request *http.Request, caps v1.Capabilities, capabilityDiscover bool) bool {
	input, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return false
	}
	if capabilityDiscover {
		return len(input) == 0
	}
	if len(input["world"]) != 1 || input.Get("world") != string(caps.WorldID) || len(input["instance"]) > 1 {
		return false
	}
	if instance := input.Get("instance"); instance != "" && instance != caps.InstanceID {
		return false
	}
	if request.URL.Path == v1.WorldOverviewPath {
		return !input.Has("space")
	}
	if len(input["space"]) != 1 {
		return false
	}
	return slices.ContainsFunc(caps.Spaces, func(space v1.Space) bool { return input.Get("space") == string(space.ID) })
}

func SameOrigin(request *http.Request) bool {
	headers := request.Header.Values("Origin")
	if len(headers) == 0 {
		return true
	}
	if len(headers) != 1 {
		return false
	}
	origin, err := url.Parse(headers[0])
	return err == nil && origin.Scheme == "https" && origin.Host == request.Host && origin.User == nil &&
		origin.Path == "" && origin.RawQuery == "" && origin.Fragment == ""
}

func failAccess(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v1.Failure{Code: code, Message: http.StatusText(status)})
}

type auditedResponse struct {
	http.ResponseWriter
	status int
}

func (w *auditedResponse) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *auditedResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }
