package studio

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/internal/managementhttp"
	v1 "distributed_world_engine/management/v1"
)

type ProductionConfig struct {
	CertFile     string                  `json:"certFile"`
	KeyFile      string                  `json:"keyFile"`
	ClientCA     string                  `json:"clientCaFile"`
	Connections  []ProductionConnection  `json:"connections"`
	Principals   []ProductionPrincipal   `json:"principals"`
	WorldRosters []ProductionWorldRoster `json:"worldRosters,omitempty"`
}

type ProductionConnection struct {
	ID                     string                          `json:"id"`
	Label                  string                          `json:"label"`
	ControlTokenFile       string                          `json:"controlTokenFile,omitempty"`
	AuditFile              string                          `json:"auditFile,omitempty"`
	Workers                []managementhttp.ClientSettings `json:"workers,omitempty"`
	ObserverGateways       []managementhttp.ClientSettings `json:"observerGateways,omitempty"`
	ObserverControls       []ProductionObserverControl     `json:"observerControls,omitempty"`
	PlayerObserverControls []ProductionObserverControl     `json:"playerObserverControls,omitempty"`
	StorageCluster         uint64                          `json:"storageClusterId,string,omitempty"`
	managementhttp.ClientSettings
}

type ProductionPrincipal struct {
	ID                        string   `json:"id"`
	Role                      string   `json:"role"`
	CertificateSHA256         string   `json:"certificateSha256"`
	Connections               []string `json:"connections"`
	ControlConnections        []string `json:"controlConnections,omitempty"`
	TopologyApplyConnections  []string `json:"topologyApplyConnections,omitempty"`
	RetargetConnections       []string `json:"retargetConnections,omitempty"`
	OffloadConnections        []string `json:"offloadConnections,omitempty"`
	AdmissionConnections      []string `json:"admissionConnections,omitempty"`
	RetirementConnections     []string `json:"retirementConnections,omitempty"`
	DrainConnections          []string `json:"drainConnections,omitempty"`
	DespawnConnections        []string `json:"despawnConnections,omitempty"`
	TraceCaptureConnections   []string `json:"traceCaptureConnections,omitempty"`
	RecordingConnections      []string `json:"recordingConnections,omitempty"`
	DebugObserverConnections  []string `json:"debugObserverConnections,omitempty"`
	PlayerObserverConnections []string `json:"playerObserverConnections,omitempty"`
}

type Production struct {
	TLSConfig    *tls.Config
	connections  []connectionSummary
	endpoints    map[string]*Server
	principals   map[[sha256.Size]byte]*productionIdentity
	worldRosters map[string]*ProductionWorldRoster
	idle         []func()
	requests     chan struct{}
}

type connectionSummary struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

type productionIdentity struct {
	ProductionPrincipal
	limiter   managementhttp.RequestLimiter
	slots     chan struct{}
	tileSlots chan struct{}
}

func LoadProduction(path string) (ProductionConfig, error) {
	file, err := os.Open(path)
	if err != nil {
		return ProductionConfig{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 128<<10 {
		return ProductionConfig{}, errors.New("Studio production configuration requires a bounded regular file")
	}
	reader := json.NewDecoder(io.LimitReader(file, 128<<10))
	reader.DisallowUnknownFields()
	var config ProductionConfig
	if err := reader.Decode(&config); err != nil {
		return ProductionConfig{}, fmt.Errorf("load Studio production configuration: %w", err)
	}
	if err := reader.Decode(new(any)); err != io.EOF {
		return ProductionConfig{}, errors.New("invalid trailing Studio production configuration")
	}
	return config, nil
}

func NewProduction(root context.Context, config ProductionConfig, interval time.Duration) (*Production, error) {
	if config.CertFile == "" || config.KeyFile == "" || config.ClientCA == "" ||
		len(config.Connections) == 0 || len(config.Connections) > 12 || len(config.Principals) == 0 || len(config.Principals) > 32 {
		return nil, errors.New("Production Studio requires mTLS, configured connections and client principals")
	}
	security := managementhttp.Settings{CertFile: config.CertFile, KeyFile: config.KeyFile, ClientCA: config.ClientCA}
	tlsConfig, err := security.TLSConfig()
	if err != nil {
		return nil, err
	}
	production := &Production{
		TLSConfig: tlsConfig, endpoints: map[string]*Server{}, principals: map[[sha256.Size]byte]*productionIdentity{},
		requests: make(chan struct{}, 48),
	}
	failed := true
	defer func() {
		if failed {
			production.Close()
		}
	}()
	for _, connection := range config.Connections {
		if !validConnectionID(connection.ID) || connection.Label == "" || len(connection.Label) > 128 ||
			production.endpoints[connection.ID] != nil {
			return nil, errors.New("invalid authenticated Studio connection")
		}
		reader, err := production.connectReader(connection)
		if err != nil {
			return nil, fmt.Errorf("configure Studio connection %q: %w", connection.ID, err)
		}
		server := New(root, reader, nil, interval)
		server.productionConnection = connection.ID
		if len(connection.ObserverGateways) != 0 {
			gateways, err := production.connectObserverGateways(reader, connection.ObserverGateways)
			if err != nil {
				return nil, fmt.Errorf("configure Studio Observer sources for %q: %w", connection.ID, err)
			}
			server.productionObserverSources = gateways
		}
		if len(connection.ObserverControls) != 0 {
			if connection.AuditFile == "" {
				return nil, errors.New("Debug Observer control requires private operation audit storage")
			}
			controls, err := production.connectObserverControls(connection.ObserverGateways, connection.ObserverControls)
			if err != nil {
				return nil, fmt.Errorf("configure Studio Debug Observer control for %q: %w", connection.ID, err)
			}
			server.productionObserverControls = controls
		}
		if len(connection.PlayerObserverControls) != 0 {
			if connection.AuditFile == "" {
				return nil, errors.New("Player Observer control requires private operation audit storage")
			}
			for _, player := range connection.PlayerObserverControls {
				if slices.ContainsFunc(connection.ObserverControls, func(debug ProductionObserverControl) bool { return player.TokenFile == debug.TokenFile }) {
					return nil, errors.New("Player and Debug Observer control require separate credentials")
				}
			}
			controls, err := production.connectObserverControls(connection.ObserverGateways, connection.PlayerObserverControls)
			if err != nil {
				return nil, fmt.Errorf("configure Studio Player Observer control for %q: %w", connection.ID, err)
			}
			server.productionPlayerObserverControls = controls
		}
		server.productionSampling = &productionStreamPacer{gate: make(chan struct{}, 1)}
		if connection.ControlTokenFile != "" {
			if connection.ControlTokenFile == connection.TokenFile {
				return nil, errors.New("Studio control and read credentials require separate files")
			}
			secured := connection.ClientSettings
			secured.TokenFile = connection.ControlTokenFile
			controller, closeController, err := secured.Connect()
			if err != nil {
				return nil, fmt.Errorf("configure Studio control connection %q: %w", connection.ID, err)
			}
			server.productionControl = controller
			production.idle = append(production.idle, closeController)
		}
		if connection.AuditFile != "" {
			if server.productionControl == nil && len(server.productionObserverControls) == 0 && len(server.productionPlayerObserverControls) == 0 {
				return nil, errors.New("operation audit storage requires a control connection")
			}
			closeAudit, err := server.operationAudit.open(connection.AuditFile, connection.ID)
			if err != nil {
				return nil, fmt.Errorf("configure operation audit for %q: %w", connection.ID, err)
			}
			production.idle = append(production.idle, closeAudit)
		}
		production.endpoints[connection.ID] = server
		production.connections = append(production.connections, connectionSummary{ID: connection.ID, Label: connection.Label})
	}
	if err := production.configureWorldRosters(config.WorldRosters); err != nil {
		return nil, err
	}
	principalIDs := map[string]bool{}
	for _, principal := range config.Principals {
		hash, err := hex.DecodeString(principal.CertificateSHA256)
		if err != nil || len(hash) != sha256.Size || !validConnectionID(principal.ID) || principalIDs[principal.ID] ||
			!managementhttp.AllowsRead(principal.Role, "inspect") || len(principal.Connections) == 0 ||
			len(principal.Connections) > len(config.Connections) {
			return nil, errors.New("invalid Studio client principal")
		}
		allowed := map[string]bool{}
		for _, id := range principal.Connections {
			if production.endpoints[id] == nil || allowed[id] {
				return nil, errors.New("Studio principal references an unknown or repeated connection")
			}
			allowed[id] = true
		}
		for _, grants := range [][]string{principal.ControlConnections, principal.TopologyApplyConnections, principal.RetargetConnections, principal.OffloadConnections, principal.AdmissionConnections, principal.RetirementConnections, principal.DrainConnections, principal.DespawnConnections, principal.TraceCaptureConnections, principal.RecordingConnections} {
			for i, id := range grants {
				if !managementhttp.AllowsControl(principal.Role) || !allowed[id] ||
					production.endpoints[id].productionControl == nil || slices.Index(grants, id) != i {
					return nil, errors.New("invalid Studio control connection grant")
				}
			}
		}
		for i, id := range principal.DebugObserverConnections {
			if !managementhttp.AllowsControl(principal.Role) || !allowed[id] ||
				len(production.endpoints[id].productionObserverControls) == 0 || slices.Index(principal.DebugObserverConnections, id) != i {
				return nil, errors.New("invalid Studio Debug Observer control grant")
			}
		}
		for i, id := range principal.PlayerObserverConnections {
			if !managementhttp.AllowsControl(principal.Role) || !allowed[id] ||
				len(production.endpoints[id].productionPlayerObserverControls) == 0 || slices.Index(principal.PlayerObserverConnections, id) != i {
				return nil, errors.New("invalid Studio Player Observer control grant")
			}
		}
		principal.PlayerObserverConnections = slices.Clone(principal.PlayerObserverConnections)
		principal.DebugObserverConnections = slices.Clone(principal.DebugObserverConnections)
		principal.ControlConnections = slices.Clone(principal.ControlConnections)
		principal.TopologyApplyConnections = slices.Clone(principal.TopologyApplyConnections)
		principal.RetargetConnections = slices.Clone(principal.RetargetConnections)
		principal.OffloadConnections = slices.Clone(principal.OffloadConnections)
		principal.AdmissionConnections = slices.Clone(principal.AdmissionConnections)
		principal.RetirementConnections = slices.Clone(principal.RetirementConnections)
		principal.DrainConnections = slices.Clone(principal.DrainConnections)
		principal.DespawnConnections = slices.Clone(principal.DespawnConnections)
		principal.TraceCaptureConnections = slices.Clone(principal.TraceCaptureConnections)
		principal.RecordingConnections = slices.Clone(principal.RecordingConnections)
		var fingerprint [sha256.Size]byte
		copy(fingerprint[:], hash)
		if _, exists := production.principals[fingerprint]; exists {
			return nil, errors.New("Studio client certificates must be distinct")
		}
		principal.Connections = slices.Clone(principal.Connections)
		production.principals[fingerprint] = &productionIdentity{ProductionPrincipal: principal, slots: make(chan struct{}, 6), tileSlots: make(chan struct{}, 2)}
		principalIDs[principal.ID] = true
	}
	failed = false
	return production, nil
}

func (p *Production) connectReader(connection ProductionConnection) (v1.Backend, error) {
	if len(connection.Workers) == 0 {
		if connection.StorageCluster != 0 || connection.TokenFile == "" {
			return nil, errors.New("invalid authenticated Studio endpoint")
		}
		client, closeIdle, err := connection.Connect()
		if err == nil {
			p.idle = append(p.idle, closeIdle)
		}
		return client, err
	}
	if len(connection.Workers) < 2 || len(connection.Workers) > MaxWorkerSources || connection.StorageCluster == 0 ||
		connection.ClientSettings != (managementhttp.ClientSettings{}) || connection.ControlTokenFile != "" {
		return nil, errors.New("a cluster requires two to eight read-only Worker origins and a storage cluster ID")
	}
	sources := make([]v1.Backend, 0, len(connection.Workers))
	origins := make(map[string]struct{}, len(connection.Workers))
	for _, settings := range connection.Workers {
		origin := strings.TrimSuffix(settings.Origin, "/")
		if _, seen := origins[origin]; seen || settings.TokenFile == "" {
			return nil, errors.New("cluster Worker origins must be distinct and authenticated")
		}
		client, closeIdle, err := settings.Connect()
		if err != nil {
			return nil, err
		}
		p.idle = append(p.idle, closeIdle)
		origins[origin] = struct{}{}
		sources = append(sources, client)
	}
	cluster, err := NewCluster(sources)
	if err != nil {
		return nil, err
	}
	cluster.requiredStorage = connection.StorageCluster
	return cluster, nil
}

func (p *Production) connectObserverGateways(world v1.Backend, gateways []managementhttp.ClientSettings) (*DiagnosticGroup, error) {
	if len(gateways) > MaxDiagnosticSources {
		return nil, errors.New("too many Studio Observer sources")
	}
	sources := make([]DiagnosticSource, 0, len(gateways))
	seen := make(map[string]bool, len(gateways))
	for _, settings := range gateways {
		origin := strings.TrimSuffix(settings.Origin, "/")
		if seen[origin] || settings.TokenFile == "" {
			return nil, errors.New("Observer Gateway origins require distinct authenticated connections")
		}
		client, closeIdle, err := settings.Connect()
		if err != nil {
			return nil, err
		}
		p.idle = append(p.idle, closeIdle)
		seen[origin] = true
		sources = append(sources, DiagnosticSource{Backend: client, Role: "gateway"})
	}
	return NewDiagnosticGroup(world, sources)
}

func validConnectionID(input string) bool {
	return len(input) > 0 && len(input) <= 48 && strings.IndexFunc(input, func(r rune) bool {
		return r != '-' && r != '_' && !(r >= '0' && r <= '9') && !(r >= 'a' && r <= 'z')
	}) == -1
}

func (p *Production) Close() {
	for _, closeIdle := range p.idle {
		closeIdle()
	}
}

func (p *Production) Handler(static http.Handler) http.Handler {
	handlers := make(map[string]http.Handler, len(p.endpoints))
	for id, server := range p.endpoints {
		handlers[id] = server.Handler(static)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 ||
			(!managementhttp.SameOrigin(r) || r.Header.Get("Sec-Fetch-Site") == "cross-site") {
			v1.WriteError(w, v1.ErrForbidden)
			return
		}
		principal, found := p.principals[sha256.Sum256(r.TLS.PeerCertificates[0].Raw)]
		if !found {
			v1.WriteError(w, v1.ErrForbidden)
			return
		}
		if !strings.HasPrefix(r.URL.Path, Prefix+"/") {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				v1.WriteError(w, v1.ErrForbidden)
				return
			}
			static.ServeHTTP(w, r)
			return
		}
		operation, permission := studioProductionRoute(r.URL.Path)
		if !permitsProductionRequest(r, principal.Role, operation, permission) {
			slog.Info("studio production denied", "principal", principal.ID, "operation", operation)
			v1.WriteError(w, v1.ErrForbidden)
			return
		}
		select {
		case p.requests <- struct{}{}:
			defer func() { <-p.requests }()
		default:
			v1.WriteError(w, v1.ErrRateLimited)
			return
		}

		if !principal.limiter.Allow(time.Now(), 30) {
			v1.WriteError(w, v1.ErrRateLimited)
			return
		}
		select {
		case principal.slots <- struct{}{}:
			defer func() { <-principal.slots }()
		default:
			v1.WriteError(w, v1.ErrRateLimited)
			return
		}
		if operation == v1.SpatialTileStreamQuery || operation == v1.WorldOverviewQuery || operation == v1.ChunkPopulationQuery {
			select {
			case principal.tileSlots <- struct{}{}:
				defer func() { <-principal.tileSlots }()
			default:
				v1.WriteError(w, v1.ErrRateLimited)
				return
			}
		}
		if operation == "connections" {
			rows := make([]connectionSummary, 0, len(principal.Connections))
			for _, source := range p.connections {
				if slices.Contains(principal.Connections, source.ID) {
					rows = append(rows, source)
				}
			}
			write(w, rows, nil)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		target := query.Get("connection")
		if target == "" && operation == "capabilities" {
			target = principal.Connections[0]
		}
		if err != nil || len(query["connection"]) > 1 || !slices.Contains(principal.Connections, target) {
			slog.Info("studio production denied", "principal", principal.ID, "operation", operation)
			v1.WriteError(w, v1.ErrForbidden)
			return
		}
		endpoint := p.endpoints[target]
		access := productionAccess{
			role:           principal.Role,
			cancel:         slices.Contains(principal.ControlConnections, target),
			topologyApply:  slices.Contains(principal.TopologyApplyConnections, target),
			retarget:       slices.Contains(principal.RetargetConnections, target),
			offload:        slices.Contains(principal.OffloadConnections, target),
			admission:      slices.Contains(principal.AdmissionConnections, target),
			retirement:     slices.Contains(principal.RetirementConnections, target),
			drain:          slices.Contains(principal.DrainConnections, target),
			despawn:        slices.Contains(principal.DespawnConnections, target),
			traceCapture:   slices.Contains(principal.TraceCaptureConnections, target),
			recording:      slices.Contains(principal.RecordingConnections, target),
			debugObserver:  slices.Contains(principal.DebugObserverConnections, target),
			playerObserver: slices.Contains(principal.PlayerObserverConnections, target),
			worldRoster:    p.authorizedWorldRoster(target, principal),
		}
		if (operation == "control" && !access.cancel) || (operation == v1.TopologyApplyAction && !access.topologyApply) || (operation == v1.TopologyRetargetAction && !access.retarget) || (operation == v1.AuthorityOffloadAction && !access.offload) ||
			(operation == v1.NodeAdmissionAction && !access.admission) || (operation == v1.NodeRetirementAction && !access.retirement) ||
			(operation == v1.NodeDrainAction && !access.drain) || (operation == v1.EntityDespawnAction && !access.despawn) ||
			(operation == v1.TraceCaptureAction && !access.traceCapture) || (operation == v1.RecordingCaptureAction && !access.recording) ||
			(operation == v1.DebugObserverControlAction && !access.debugObserver) ||
			(operation == v1.PlayerObserverControlAction && !access.playerObserver) ||
			(permission == "audit" && !access.canAudit() && !access.debugObserver && !access.playerObserver) {
			slog.Info("studio production denied", "principal", principal.ID, "connection", target, "operation", operation)
			v1.WriteError(w, v1.ErrForbidden)
			return
		}
		audit := &productionResponse{ResponseWriter: w, status: http.StatusOK}
		switch operation {
		case "control", v1.TopologyApplyAction, v1.TopologyRetargetAction, v1.AuthorityOffloadAction, v1.NodeAdmissionAction, v1.NodeRetirementAction, v1.NodeDrainAction, v1.EntityDespawnAction, v1.TraceCaptureAction, v1.RecordingCaptureAction:
			endpoint.productionMutation(audit, r, principal.ID, operation)
		case v1.DebugObserverControlAction:
			endpoint.productionDebugObserverMutation(audit, r, principal.ID)
		case v1.PlayerObserverControlAction:
			endpoint.productionPlayerObserverMutation(audit, r, principal.ID)
		case v1.WorldOverviewQuery:
			if access.worldRoster != nil {
				p.serveWorldRoster(audit, r, target, access.worldRoster)
			} else {
				handlers[target].ServeHTTP(audit, r.WithContext(context.WithValue(r.Context(), accessRoleKey{}, access)))
			}
		case "audit":
			endpoint.productionAuditHistory(audit, r, access)
		default:
			handlers[target].ServeHTTP(audit, r.WithContext(context.WithValue(r.Context(), accessRoleKey{}, access)))
		}
		slog.Info("studio production access", "principal", principal.ID, "connection", target, "operation", operation, "status", audit.status)
	})
}

type productionResponse struct {
	http.ResponseWriter
	status int
}

func (w *productionResponse) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *productionResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *productionResponse) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

type accessRoleKey struct{}

type productionAccess struct {
	role           string
	cancel         bool
	topologyApply  bool
	retarget       bool
	offload        bool
	admission      bool
	retirement     bool
	drain          bool
	despawn        bool
	traceCapture   bool
	recording      bool
	debugObserver  bool
	playerObserver bool
	worldRoster    *ProductionWorldRoster
}

func (a productionAccess) canAudit() bool {
	return a.cancel || a.topologyApply || a.retarget || a.offload || a.admission || a.retirement || a.drain || a.despawn || a.traceCapture || a.recording
}

func permitsProductionRequest(r *http.Request, role, operation, permission string) bool {
	if len(r.TransferEncoding) != 0 || len(r.URL.RawQuery) > 4096 {
		return false
	}
	if operation == "events" && (r.URL.Query().Has("debugObserver") || r.URL.Query().Has("playerObserver")) {
		permission = "diagnostics"
	}
	switch permission {
	case "control":
		return managementhttp.AllowsControl(role) && r.Method == http.MethodPost && r.Header.Get("Origin") != "" &&
			r.ContentLength > 0 && r.ContentLength <= v1.ControlRequestLimit(operation)
	case "audit":
		return managementhttp.AllowsControl(role) && r.Method == http.MethodGet && r.ContentLength == 0
	default:
		return managementhttp.AllowsRead(role, permission) && r.Method == http.MethodGet && r.ContentLength == 0
	}
}

func studioProductionRoute(path string) (operation, permission string) {
	switch path {
	case Prefix + "/admin/control":
		return "control", "control"
	case Prefix + "/admin/topology-apply":
		return v1.TopologyApplyAction, "control"
	case Prefix + "/admin/topology-retarget":
		return v1.TopologyRetargetAction, "control"
	case Prefix + "/admin/authority-offload":
		return v1.AuthorityOffloadAction, "control"
	case Prefix + "/admin/node-admission":
		return v1.NodeAdmissionAction, "control"
	case Prefix + "/admin/node-retirement":
		return v1.NodeRetirementAction, "control"
	case Prefix + "/admin/node-drain":
		return v1.NodeDrainAction, "control"
	case Prefix + "/admin/entity-despawn":
		return v1.EntityDespawnAction, "control"
	case Prefix + "/admin/trace-capture":
		return v1.TraceCaptureAction, "control"
	case Prefix + "/admin/recording-capture":
		return v1.RecordingCaptureAction, "control"
	case Prefix + "/admin/audit":
		return "audit", "audit"
	case debugObserversPath + "/control":
		return v1.DebugObserverControlAction, "control"
	case playerObserverPath + "/control":
		return v1.PlayerObserverControlAction, "control"
	case Prefix + "/admin/topology":
		return "topology_progress", "diagnostics"
	case Prefix + "/connections":
		return "connections", "inspect"
	case Prefix + "/capabilities":
		return "capabilities", "inspect"
	case Prefix + "/stream":
		return "stream", "inspect"
	case Prefix + "/events":
		return "events", "inspect"
	case Prefix + "/spatial/tiles/watch":
		return v1.SpatialTileStreamQuery, "diagnostics"
	case worldOverviewPath:
		return v1.WorldOverviewQuery, "diagnostics"
	case Prefix + "/spatial/chunks":
		return v1.ChunkPopulationQuery, "diagnostics"
	case Prefix + "/diagnostics", Prefix + "/diagnostics/history", Prefix + "/diagnostics/report", Prefix + "/topology", Prefix + "/storage", Prefix + "/spatial/tiles", debugObserversPath, playerObserverPath, playerObserverPath + "/density":
		return "diagnostics", "diagnostics"
	}
	if strings.HasPrefix(path, Prefix+"/spatial/chunks/") {
		return v1.ChunkPopulationQuery, "diagnostics"
	}
	if strings.HasPrefix(path, Prefix+"/entity/") {
		return "entity", "inspect"
	}
	if strings.HasPrefix(path, Prefix+"/traces/") {
		return "trace", "trace"
	}
	return "unknown", ""
}
