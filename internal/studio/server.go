// Package studio connects the workbench to the WorldFabric Management API.
package studio

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/managementhttp"
	v1 "distributed_world_engine/management/v1"
	"distributed_world_engine/scenario/sandbox"
	"distributed_world_engine/scenario/standard"
)

const Prefix = "/studio/v1"

type Server struct {
	root                             context.Context
	liveWorld                        liveWorldMonitor
	upstream                         v1.Backend
	scenarios                        *standard.Runner
	scenarioCatalog                  *standard.Catalog
	interval                         time.Duration
	streams                          chan struct{}
	wideReads                        chan struct{}
	tests                            chan struct{}
	telemetry                        telemetry
	history                          testHistory
	loadArchive                      loadArchive
	meshLoadArchive                  meshLoadArchive
	chaos                            *sandbox.Binaries
	chaosRun                         experimentMonitor
	sandboxAudit                     *SandboxAudit
	productionConnection             string
	productionSampling               *productionStreamPacer
	productionControl                *v1.Client
	productionObserverSources        *DiagnosticGroup
	productionObserverControls       map[int]studioObserverController
	productionPlayerObserverControls map[int]studioObserverController
	operationAudit                   operationAudit
	observerWrites                   managementhttp.RequestLimiter
	liveObserverActivations          managementhttp.RequestLimiter
	livePlayerInputs                 managementhttp.RequestLimiter
}

type ServerOption func(*Server)

func WithScenarioCatalog(catalog *standard.Catalog) ServerOption {
	return func(server *Server) { server.scenarioCatalog = catalog }
}

func New(root context.Context, upstream v1.Backend, runner *standard.Runner, interval time.Duration, options ...ServerOption) *Server {
	server := &Server{root: root, upstream: upstream, scenarios: runner,
		interval: max(100*time.Millisecond, interval), streams: make(chan struct{}, 8), wideReads: make(chan struct{}, 1), tests: make(chan struct{}, 1)}
	for _, apply := range options {
		apply(server)
	}
	return server
}

func (s *Server) Handler(static http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+Prefix+"/capabilities", s.getCapabilities)
	mux.HandleFunc("GET "+liveWorldPath, s.liveWorldState)
	mux.HandleFunc("POST "+liveWorldPath+"/player-view", s.manageLivePlayerView)
	mux.HandleFunc("DELETE "+liveWorldPath+"/player-view", s.manageLivePlayerView)
	mux.HandleFunc("GET "+liveWorldPath+"/player-view", s.liveWorldPlayerView)
	mux.HandleFunc("GET "+liveWorldPath+"/{id}/players", s.readLiveWorldPlayers)
	mux.HandleFunc("GET "+liveWorldPath+"/{id}/players/{entity}", s.readLiveWorldPlayers)
	mux.HandleFunc("GET "+liveWorldPath+"/player", s.findLiveWorldPlayer)
	mux.HandleFunc("POST "+liveWorldPath, s.createLiveWorld)
	mux.HandleFunc("DELETE "+liveWorldPath+"/{id}", s.stopLiveWorld)
	mux.HandleFunc("POST "+liveWorldPath+"/{id}/bots", s.pauseLiveBots)
	mux.HandleFunc("POST "+liveWorldPath+"/{id}/command", s.liveWorldCommand)
	mux.HandleFunc("POST "+liveWorldPath+"/{id}/reset", s.resetLiveWorld)
	mux.HandleFunc("DELETE "+liveWorldPath+"/{id}/record", s.removeLiveWorldRecord)
	mux.HandleFunc("POST "+liveWorldPath+"/{id}/verify", s.verifyLiveWorld)
	mux.HandleFunc("POST "+liveWorldPath+"/{id}/restart-worker", s.restartLiveWorker)
	mux.HandleFunc("GET "+Prefix+"/connections", func(w http.ResponseWriter, r *http.Request) {
		write(w, []connectionSummary{}, nil)
	})
	mux.HandleFunc("GET "+Prefix+"/entity/{id}", s.getEntity)
	chunkSource := func(r *http.Request) (v1.Backend, error) {
		source, err := s.selectedSpatialTiles(r)
		if group, ok := source.(*DiagnosticGroup); ok {
			source = group.Backend
		}
		return source, err
	}
	mux.HandleFunc("GET "+Prefix+"/spatial/chunks/{x}/{y}", v1.ChunkPopulationHandler(chunkSource))
	mux.HandleFunc("GET "+Prefix+"/spatial/chunks", v1.ChunkPopulationWindowHandler(chunkSource))
	mux.HandleFunc("GET "+Prefix+"/spatial/boundary-ghosts", v1.BoundaryGhostRegionsHandler(s.selectedSpatialTiles))
	mux.HandleFunc("GET "+worldOverviewPath, v1.WorldOverviewHandler(s.selectedWorldOverview))
	mux.HandleFunc("GET "+Prefix+"/spatial/tiles", s.instrumentTileQuery(v1.SpatialTilesHandler(s.selectedSpatialTiles)))
	mux.HandleFunc("GET "+Prefix+"/spatial/tiles/watch", s.spatialTileWatch())
	mux.HandleFunc("GET "+playerObserverPath, v1.PlayerObserverHandler(s.selectedPlayerObserver))
	mux.HandleFunc("GET "+playerObserverPath+"/density", s.playerObserverDensity())
	mux.HandleFunc("POST "+playerObserverPath+"/control", s.playerObserverControl())
	mux.HandleFunc("GET "+debugObserversPath, v1.DebugObserversHandler(s.selectedDebugObserver))
	mux.HandleFunc("POST "+debugObserversPath+"/control", s.debugObserverControl())
	mux.HandleFunc("GET "+Prefix+"/entity/{id}/receipt", v1.ReceiptHandler(s.selected))
	mux.HandleFunc("GET "+Prefix+"/entity/{id}/ghosts", v1.BoundaryGhostHandler(s.selected))
	mux.HandleFunc("GET "+Prefix+"/events", v1.EventHandler(func(r *http.Request) (v1.EventReader, error) {
		source, err := s.eventSource(r)
		if err != nil {
			return nil, err
		}
		events, ok := source.(v1.EventReader)
		if !ok {
			return nil, v1.ErrUnsupported
		}
		return events, nil
	}))
	mux.HandleFunc("GET "+Prefix+"/traces/associations", v1.TraceAssociationHandler(s.diagnosticSource))
	mux.HandleFunc("GET "+Prefix+"/traces/{trace}", v1.TraceHandler(s.traceSource))
	mux.HandleFunc("GET "+Prefix+"/topology", s.getTopology)
	mux.HandleFunc("GET "+Prefix+"/admin/topology", v1.TopologyProgressHandler(s.selected))
	mux.HandleFunc("GET "+Prefix+"/storage", s.getStorage)
	mux.HandleFunc("GET "+Prefix+"/diagnostics", s.getDiagnostics)
	mux.HandleFunc("GET "+Prefix+"/diagnostics/history", s.getDiagnostics)
	mux.HandleFunc("GET "+Prefix+"/diagnostics/report", s.getDiagnostics)
	mux.HandleFunc("GET "+Prefix+"/stream", s.stream)
	mux.HandleFunc("GET "+Prefix+"/scenarios", s.listScenarios)
	mux.HandleFunc("POST "+Prefix+"/scenario", s.loadScenario)
	mux.HandleFunc("DELETE "+Prefix+"/scenario", s.stopScenario)
	mux.HandleFunc("POST "+Prefix+"/command", s.command)
	mux.HandleFunc("POST "+Prefix+"/verify", s.verifyScenario)
	mux.HandleFunc("POST "+Prefix+"/verify/watch", s.watchTests)
	mux.HandleFunc("GET "+Prefix+"/verify/history", s.recentTests)
	mux.HandleFunc("GET "+Prefix+"/verify/history/{id}/junit", s.testJUnit)
	mux.HandleFunc("GET "+Prefix+"/verify/suites", s.listSuites)
	mux.HandleFunc("GET "+Prefix+"/verify/catalog", s.listVerificationScenarios)
	mux.HandleFunc("POST "+Prefix+"/chaos/run", s.runChaos)
	mux.HandleFunc("GET "+Prefix+"/chaos/status", s.getChaosStatus)
	mux.HandleFunc("GET "+Prefix+"/chaos/audit", s.chaosAuditHistory)
	mux.HandleFunc("POST "+Prefix+"/load/run", s.runLoad)
	mux.HandleFunc("GET "+Prefix+"/load/status", s.loadStatus)
	mux.HandleFunc("GET "+Prefix+"/load/history/{id}", s.loadHistoryItem)
	mux.HandleFunc("POST "+Prefix+"/load/mesh/run", s.runMeshLoad)
	mux.HandleFunc("GET "+Prefix+"/load/mesh/status", s.meshLoadStatus)
	mux.HandleFunc("GET "+Prefix+"/load/mesh/history/{id}", s.meshLoadHistoryItem)
	mux.HandleFunc("POST "+Prefix+"/replay/simulation/{action}", s.simulationReplay)
	mux.HandleFunc("GET "+Prefix+"/player-view", s.playerView)
	mux.HandleFunc("GET "+Prefix+"/troop", s.troop)
	mux.HandleFunc("GET "+Prefix+"/scenario-events", s.scenarioEvents)
	mux.HandleFunc("/studio/", http.NotFound)
	mux.Handle("/", static)
	eventReads := make(chan struct{}, MaxWorkerSources+MaxDiagnosticSources)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == worldOverviewPath || r.URL.Path == Prefix+"/events" || r.URL.Path == Prefix+"/diagnostics/report" || r.URL.Path == Prefix+"/spatial/tiles" || r.URL.Path == Prefix+"/spatial/boundary-ghosts" || strings.HasPrefix(r.URL.Path, debugObserversPath) || strings.HasPrefix(r.URL.Path, playerObserverPath) || r.URL.Path == Prefix+"/topology" || r.URL.Path == Prefix+"/storage" || strings.HasPrefix(r.URL.Path, Prefix+"/traces/") {
			select {
			case eventReads <- struct{}{}:
				defer func() { <-eventReads }()
			default:
				v1.WriteError(w, v1.ErrUnavailable)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			r = r.WithContext(ctx)
		}
		mux.ServeHTTP(w, r)
	})
	if s.productionConnection != "" {
		return handler
	}
	return localhttp.Guard(handler)
}

func (s *Server) active() (standard.State, v1.Backend) {
	if source := s.liveWorldSource(); source != nil {
		return standard.State{}, source
	}
	if s.scenarios != nil {
		if run, source := s.scenarios.Active(); source != nil {
			return run, source
		}
	}
	return standard.State{}, s.upstream
}

type connection struct {
	*v1.Capabilities
	StudioMode        string                  `json:"studioMode"`
	Scenario          *standard.State         `json:"scenario,omitempty"`
	Experiments       []string                `json:"experiments,omitempty"`
	ConnectionID      string                  `json:"connectionId,omitempty"`
	WideMotionDelta   bool                    `json:"wideMotionDelta,omitempty"`
	LiveSession       string                  `json:"liveSession,omitempty"`
	LiveWorld         bool                    `json:"liveWorld,omitempty"`
	MeshLoad          bool                    `json:"meshLoad,omitempty"`
	WorldSpaceSources []ProductionSpaceSource `json:"worldSpaceSources,omitempty"`
}

func (s *Server) getCapabilities(w http.ResponseWriter, r *http.Request) {
	state, source := s.active()
	result := connection{StudioMode: "development", LiveWorld: s.liveWorldEnabled(), LiveSession: s.liveSessionID(source)}
	if s.productionConnection != "" {
		result.StudioMode, result.ConnectionID = "production", s.productionConnection
	}
	if s.scenarios != nil {
		result.StudioMode = "sandbox"
		if s.chaos != nil {
			result.Experiments = s.chaos.Experiments()
			result.MeshLoad = true
		}
	}
	if state.InstanceID != "" {
		result.Scenario = &state
	}
	if source == nil {
		write(w, result, nil)
		return
	}
	caps, err := source.Capabilities(r.Context())
	if err == nil && (caps.NodeRole == "gateway" || caps.NodeRole == "coordinator") {
		err = v1.ErrUnsupported
	}
	if world := s.liveWorldForBackend(source); err == nil && world != nil && world.PlayerObserverCount() > 0 {
		caps = withLivePlayerObserverCapabilities(caps, world.ServerPlayerObserverCount() > 0, world.PlayerObserverEventSources())
	}
	caps = v1.WithSpatialTileRegionCapability(v1.WithSpatialTileStreamCapability(v1.WithTraceAssociationCapability(caps)))
	caps.Queries = slices.DeleteFunc(slices.Clone(caps.Queries), func(query string) bool { return query == "native-event-watch" })
	if len(caps.Diagnostics) > 0 {
		caps.Diagnostics = append(slices.Clone(caps.Diagnostics), detailTrafficBytes, detailActiveStreams, detailCancelledReads)
		if slices.Contains(caps.Queries, v1.SpatialTileStreamQuery) {
			caps.Diagnostics = append(caps.Diagnostics, tileQueryDuration)
			caps.Diagnostics = append(caps.Diagnostics, tileTrafficBytes, tileActiveStreams, tileCancelledReads)
		}
	}
	if s.productionConnection != "" {
		access, _ := r.Context().Value(accessRoleKey{}).(productionAccess)
		if err == nil && access.worldRoster != nil {
			for _, member := range access.worldRoster.Sources {
				if member.Connection == s.productionConnection && worldRosterSpace(caps, access.worldRoster.World, member.Space) {
					result.WorldSpaceSources = access.worldRoster.Sources
				}
			}
		}
		if err == nil && s.productionObserverSources != nil && managementhttp.AllowsRead(access.role, "diagnostics") {
			caps.Spaces = slices.Clone(caps.Spaces)
			caps.Queries = slices.Clone(caps.Queries)
			observerProbe, finish := context.WithTimeout(r.Context(), 750*time.Millisecond)
			defer finish()
			for _, source := range s.productionObserverSources.sources(r.Context(), caps.WorldID, caps.Spaces, worldNodeIDs(caps)) {
				writable := false
				if access.debugObserver && len(s.productionObserverControls) != 0 {
					_, probeErr := s.debugController(observerProbe, source)
					writable = probeErr == nil
				}
				playerWritable := false
				if access.playerObserver && len(s.productionPlayerObserverControls) != 0 {
					_, probeErr := s.playerController(observerProbe, source)
					playerWritable = probeErr == nil
				}
				addObserverSource(&caps, source.cap, writable, playerWritable)
				for _, name := range source.cap.Diagnostics {
					if isDebugObserverMetric(name) && !slices.Contains(caps.Diagnostics, name) {
						caps.Diagnostics = append(caps.Diagnostics, name)
					}
				}
				if managementhttp.AllowsRead(access.role, "trace") && slices.Contains(source.cap.Queries, "trace-query") &&
					!slices.Contains(caps.Queries, "trace-query") {
					caps.Queries = append(caps.Queries, "trace-query")
				}
			}
		}
		if !managementhttp.AllowsRead(access.role, "diagnostics") {
			caps.Diagnostics = []string{}
			caps.Queries = slices.DeleteFunc(caps.Queries, func(query string) bool {
				return query == v1.WorldOverviewQuery || query == v1.ChunkPopulationQuery || query == v1.PositionedTimerPopulationQuery || query == v1.SpatialTilesQuery || query == v1.BoundaryGhostRegionsQuery || query == v1.SpatialTileMoversQuery || query == v1.SpatialTilePlanMoversQuery || query == v1.SpatialTileKindsQuery || query == v1.SpatialTileKindCountsQuery || query == v1.CommittedSpatialTileKindsQuery || query == v1.CommittedSpatialTileKindCountsQuery || query == v1.WorkerSpatialTilesQuery || query == v1.CommittedSpatialTilesQuery || query == v1.AuthoritySpatialTilesQuery || query == v1.SpatialAuthorityCountsQuery || query == v1.SpatialRegionAuthorityCountsQuery || query == v1.SpatialRegionTimerCountsQuery || query == v1.CommittedSpatialTileMoversQuery || query == v1.CommittedSpatialTilePlanMoversQuery || query == v1.SpatialCellCountsQuery || query == v1.SpatialTileStreamQuery || query == v1.SpatialTileRegionQuery || query == v1.SpatialTileZoomQuery || query == v1.DebugObserversQuery || query == v1.DebugObserverDensityQuery || query == v1.DebugObserverPeriodicQuery || query == v1.DebugObserverTargetQuery || query == v1.DebugObserverComparisonQuery || query == v1.DebugObserverEventQuery || query == v1.PlayerObserverQuery || query == v1.PlayerObserverEventQuery || query == v1.PlayerObserverMembershipQuery || query == v1.PlayerObserverDensityQuery || query == v1.ObserverDensityRegionQuery
			})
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
		}
		caps.Control = []string{}
		caps.Permissions = slices.DeleteFunc(slices.Clone(caps.Permissions), func(p string) bool {
			return !managementhttp.AllowsRead(access.role, p)
		})
		if err == nil && (access.canAudit()) && s.productionControl != nil {
			ctx, finish := context.WithTimeout(r.Context(), time.Second)
			controlled, controlErr := s.productionControl.Capabilities(ctx)
			finish()
			if controlErr == nil && controlled.InstanceID == caps.InstanceID && controlled.WorldID == caps.WorldID {
				if access.topologyApply && slices.Contains(controlled.Control, v1.TopologyApplyAction) {
					caps.Control = append(caps.Control, v1.TopologyApplyAction)
				}
				if access.retarget && slices.Contains(controlled.Control, v1.TopologyRetargetAction) {
					caps.Control = append(caps.Control, v1.TopologyRetargetAction)
				}
				if access.cancel && slices.Contains(controlled.Control, v1.CancelTopologyAction) {
					caps.Control = append(caps.Control, v1.CancelTopologyAction)
				}
				if access.offload && slices.Contains(controlled.Control, v1.AuthorityOffloadAction) {
					caps.Control = append(caps.Control, v1.AuthorityOffloadAction)
				}
				if access.admission && slices.Contains(controlled.Control, v1.NodeAdmissionAction) {
					caps.Control = append(caps.Control, v1.NodeAdmissionAction)
				}
				if access.retirement && slices.Contains(controlled.Control, v1.NodeRetirementAction) {
					caps.Control = append(caps.Control, v1.NodeRetirementAction)
				}
				if access.drain && slices.Contains(controlled.Control, v1.NodeDrainAction) {
					caps.Control = append(caps.Control, v1.NodeDrainAction)
				}
				if access.despawn && slices.Contains(controlled.Control, v1.EntityDespawnAction) {
					caps.Control = append(caps.Control, v1.EntityDespawnAction)
				}
				if access.traceCapture && caps.WorkerID == controlled.WorkerID && controlled.WorkerID != "" &&
					slices.Contains(controlled.Control, v1.TraceCaptureAction) {
					caps.Control = append(caps.Control, v1.TraceCaptureAction)
				}
				if access.recording && caps.WorkerID == controlled.WorkerID && controlled.WorkerID != "" &&
					slices.Contains(controlled.Control, v1.RecordingCaptureAction) {
					caps.Control = append(caps.Control, v1.RecordingCaptureAction)
				}
				if len(caps.Control) != 0 {
					caps.Permissions = append(caps.Permissions, "control")
				}
			}
		}
		if err == nil && (access.canAudit() || access.debugObserver || access.playerObserver) {
			caps.Permissions = append(caps.Permissions, "audit")
		}
		caps.Queries = slices.DeleteFunc(caps.Queries, func(query string) bool {
			switch query {
			case "trace-query", v1.TraceAssociationQuery:
				return !managementhttp.AllowsRead(access.role, "trace")
			case v1.ClusterTopologyQuery, "topology", "storage-status", v1.TopologyProgressQuery:
				return !managementhttp.AllowsRead(access.role, "diagnostics")
			}
			return false
		})
	}
	result.Capabilities = &caps
	result.WideMotionDelta = slices.Contains(caps.Queries, v1.WideViewportQuery)
	write(w, result, err)
}

func (s *Server) selected(r *http.Request) (v1.Backend, error) {
	state, source := s.active()
	query := r.URL.Query()
	expected := query.Get("instance")
	if expected == "" || len(expected) > 128 {
		return nil, v1.ErrBadQuery
	}
	if source == nil {
		return nil, v1.ErrUnavailable
	}
	if state.InstanceID != "" {
		if state.InstanceID != expected {
			return nil, v1.ErrNotFound
		}
		return source, nil
	}
	caps, err := source.Capabilities(r.Context())
	if err != nil {
		return nil, err
	}
	if caps.InstanceID != expected {
		return nil, v1.ErrNotFound
	}
	if s.productionConnection != "" {
		if len(query["instance"]) != 1 {
			return nil, v1.ErrBadQuery
		}
		if r.URL.Path == worldOverviewPath {
			worldID, err := v1.ParseWorldScope(query)
			if err != nil || query.Has("space") {
				return nil, v1.ErrBadQuery
			}
			if worldID != caps.WorldID {
				return nil, v1.ErrForbidden
			}
		} else {
			worldID, spaceID, err := v1.ParseScope(query)
			if err != nil {
				return nil, v1.ErrBadQuery
			}
			if caps.WorldID != worldID || !slices.ContainsFunc(caps.Spaces, func(space v1.Space) bool { return space.ID == spaceID }) {
				return nil, v1.ErrForbidden
			}
		}
		switch scoped := source.(type) {
		case *v1.Client:
			return scoped.WithInstance(expected), nil
		case *Cluster:
			return productionClusterScope{Cluster: scoped, instance: expected}, nil
		default:
			return nil, v1.ErrUnavailable
		}
	}
	return source, nil
}

const worldOverviewPath = Prefix + "/worlds/overview"

func (s *Server) selectedWorldOverview(r *http.Request) (v1.Backend, error) {
	_, upstream := s.active()
	if cluster, ok := upstream.(*Cluster); ok {
		instances := r.URL.Query()["instance"]
		if len(instances) != 1 || instances[0] == "" || len(instances[0]) > 128 {
			return nil, v1.ErrBadQuery
		}
		return productionClusterScope{Cluster: cluster, instance: instances[0]}, nil
	}
	source, err := s.selected(r)
	if group, ok := source.(*DiagnosticGroup); ok {
		source = group.Backend
	}
	if remote, ok := source.(*v1.Client); ok {
		source = remote.WithInstance(r.URL.Query().Get("instance"))
	}
	return source, err
}

func (s *Server) getEntity(w http.ResponseWriter, r *http.Request) {
	wid, sid, err := v1.ParseScope(r.URL.Query())
	id, parseErr := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || parseErr != nil || id == 0 {
		v1.WriteError(w, v1.ErrBadQuery)
		return
	}
	source, err := s.selected(r)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	out, err := source.Entity(r.Context(), wid, sid, foundation.EntityID(id))
	write(w, out, err)
}

func (s *Server) getDiagnostics(w http.ResponseWriter, r *http.Request) {
	wid, sid, err := v1.ParseScope(r.URL.Query())
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	report := r.URL.Path == Prefix+"/diagnostics/report"
	historyMetric, historyWindow, err := diagnosticHistoryQuery(r.URL.Query(), report)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	resolve := s.selected
	if report {
		resolve = s.diagnosticSource
	}
	source, err := resolve(r)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	key := metricScope{instance: r.URL.Query().Get("instance"), world: wid, space: sid, partialReads: report}
	series, err := s.telemetry.sample(r.Context(), key, source)
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	if r.URL.Path == Prefix+"/diagnostics/history" {
		if len(series) > 32 {
			series = series[len(series)-32:]
		}
		write(w, series, nil)
		return
	}
	latest := series[len(series)-1]
	if report {
		if latest == nil {
			latest = []v1.Metric{}
		}
		var history *[]v1.Metric
		if historyMetric != "" {
			retained := retainedMetric(series, historyMetric, time.Now().Add(-historyWindow))
			history = &retained
		}
		write(w, struct {
			Metrics        []v1.Metric         `json:"metrics"`
			MissingWorkers []foundation.NodeID `json:"missingWorkers"`
			History        *[]v1.Metric        `json:"history,omitempty"`
		}{Metrics: latest, MissingWorkers: missingMetricWorkers(source, latest), History: history}, nil)
		return
	}
	write(w, latest, nil)
}

func (s *Server) listScenarios(w http.ResponseWriter, _ *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	write(w, standard.Definitions(), nil)
}

func (s *Server) canMutate(w http.ResponseWriter, r *http.Request) bool {
	if !localhttp.Trusted(r, true) {
		http.Error(w, "permission denied", http.StatusForbidden)
		return false
	}
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return false
	}
	return true
}

func (s *Server) loadScenario(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	var input struct {
		ID string `json:"id"`
	}
	if !decode(w, r, &input) {
		return
	}
	out, err := s.scenarios.Load(r.Context(), input.ID)
	write(w, out, err)
}

func (s *Server) stopScenario(w http.ResponseWriter, r *http.Request) {
	if s.canMutate(w, r) {
		s.scenarios.Stop()
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) verifyScenario(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	var input struct {
		ID string `json:"id"`
	}
	if !decode(w, r, &input) {
		return
	}
	select {
	case s.tests <- struct{}{}:
		defer func() { <-s.tests }()
	default:
		v1.WriteError(w, v1.ErrUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.scenarioCatalog.ScenarioTimeout(input.ID))
	defer cancel()
	report := s.scenarioCatalog.Verify(ctx, input.ID, nil)
	s.history.add(testRun{Scenario: &report})
	write(w, report, nil)
}

func (s *Server) command(w http.ResponseWriter, r *http.Request) {
	if !s.canMutate(w, r) {
		return
	}
	var input standard.Command
	if !decode(w, r, &input) {
		return
	}
	out, err := s.scenarios.Command(r.Context(), input)
	write(w, out, err)
}

func (s *Server) playerView(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	out, err := s.scenarios.PlayerView(r.Context(), r.URL.Query().Get("instance"))
	write(w, out, err)
}

func (s *Server) scenarioEvents(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	result, err := s.scenarios.Events(r.URL.Query().Get("instance"))
	write(w, result, err)
}

func (s *Server) troop(w http.ResponseWriter, r *http.Request) {
	if s.scenarios == nil {
		v1.WriteError(w, v1.ErrUnsupported)
		return
	}
	out, err := s.scenarios.Troop(r.Context(), r.URL.Query().Get("instance"))
	write(w, out, err)
}

func decode(w http.ResponseWriter, r *http.Request, out any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil || d.Decode(new(any)) != io.EOF {
		v1.WriteError(w, v1.ErrBadQuery)
		return false
	}
	return true
}

func write(w http.ResponseWriter, out any, err error) {
	if err != nil {
		v1.WriteError(w, err)
		return
	}
	v1.WriteJSON(w, out)
}
