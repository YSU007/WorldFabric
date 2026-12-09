package managementhttp

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"

	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/internal/transporttls"
	v1 "distributed_world_engine/management/v1"
)

type Settings struct {
	Mode                 string
	AccessFile           string
	CertFile             string
	KeyFile              string
	ClientCA             string
	AllowControl         bool
	AllowRecording       bool
	AllowDebugObservers  bool
	AllowPlayerObservers bool
	Logger               *slog.Logger
}

func (s *Settings) Bind(flags *flag.FlagSet) {
	flags.StringVar(&s.Mode, "management-mode", "development", "Management listener mode (development or production)")
	flags.StringVar(&s.AccessFile, "management-access-file", "", "JSON Management principals and World scopes")
	flags.StringVar(&s.CertFile, "management-cert-file", "", "PEM Management TLS certificate chain")
	flags.StringVar(&s.KeyFile, "management-key-file", "", "PEM Management TLS private key")
	flags.StringVar(&s.ClientCA, "management-client-ca-file", "", "PEM client trust roots for Management mTLS")
	flags.BoolVar(&s.AllowControl, "management-control", false, "enable explicitly authorized Runtime control actions over production mTLS")
	flags.BoolVar(&s.AllowRecording, "management-recording", false, "enable authorized bounded Worker viewport recording over production mTLS")
	flags.BoolVar(&s.AllowDebugObservers, "management-debug-observer-control", false, "enable explicitly granted temporary Debug Observer operations over production mTLS")
	flags.BoolVar(&s.AllowPlayerObservers, "management-player-observer-control", false, "enable explicitly granted Player Observer configuration over production mTLS")
}

func (s Settings) ValidateListener(address string) error {
	if s.Mode != "" && s.Mode != "development" && s.Mode != "production" {
		return errors.New("Management mode must be development or production")
	}
	if s.AllowDebugObservers && !s.AllowControl {
		return errors.New("Debug Observer control requires Management control")
	}
	if s.AllowPlayerObservers && !s.AllowControl {
		return errors.New("Player Observer configuration requires Management control")
	}
	if s.AllowRecording && !s.AllowControl {
		return errors.New("Management recording requires Management control")
	}
	if s.AllowControl && (s.Mode != "production" || s.ClientCA == "") {
		return errors.New("Management control requires production mTLS")
	}
	secured := s.AccessFile != "" || s.CertFile != "" || s.KeyFile != "" || s.ClientCA != ""
	if address == "" && (s.Mode == "production" || secured) {
		return errors.New("protected Management settings require a management listen address")
	}
	if (secured || s.Mode == "production") && (s.AccessFile == "" || s.CertFile == "" || s.KeyFile == "") {
		return errors.New("protected Management requires a certificate, key and access configuration")
	}
	if address != "" {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return errors.New("invalid Management listen address")
		}
		ip, err := netip.ParseAddr(host)
		if err != nil || ip.Zone() != "" || (s.Mode != "production" && !ip.IsLoopback()) {
			return errors.New("Management requires a literal listen IP and production mode for remote access")
		}
	}
	return nil
}

func (s Settings) Prepare(address string, backend v1.Backend) (*http.Server, net.Listener, error) {
	if err := s.ValidateListener(address); err != nil {
		return nil, nil, err
	}
	server := Server(backend)
	if s.AccessFile != "" {
		policy, err := loadPolicy(s.AccessFile, s.Logger)
		if err != nil {
			return nil, nil, err
		}
		config, err := s.TLSConfig()
		if err != nil {
			return nil, nil, err
		}
		mutations := make(map[string]http.HandlerFunc)
		if s.AllowControl {
			if cancel, ok := backend.(v1.ControlBackend); ok && cancel.ControlEnabled() {
				mutations[v1.CancelTopologyAction] = v1.ControlHandler(cancel)
			}
			if apply, ok := backend.(v1.TopologyApplyBackend); ok && apply.TopologyApplyEnabled() {
				mutations[v1.TopologyApplyAction] = v1.TopologyApplyHandler(apply, auditTopologyApply)
			}
			if retarget, ok := backend.(v1.TopologyRetargetBackend); ok && retarget.TopologyRetargetEnabled() {
				mutations[v1.TopologyRetargetAction] = v1.TopologyRetargetHandler(retarget, auditTopologyRetarget)
			}
			if offload, ok := backend.(v1.AuthorityOffloadBackend); ok && offload.AuthorityOffloadEnabled() {
				mutations[v1.AuthorityOffloadAction] = v1.AuthorityOffloadHandler(offload, auditAuthorityOffload)
			}
			if admission, ok := backend.(v1.NodeAdmissionBackend); ok && admission.NodeAdmissionEnabled() {
				mutations[v1.NodeAdmissionAction] = v1.NodeAdmissionHandler(admission, auditNodeAdmission)
			}
			if retirement, ok := backend.(v1.NodeRetirementBackend); ok && retirement.NodeRetirementEnabled() {
				mutations[v1.NodeRetirementAction] = v1.NodeRetirementHandler(retirement, auditNodeRetirement)
			}
			if drain, ok := backend.(v1.NodeDrainBackend); ok && drain.NodeDrainEnabled() {
				mutations[v1.NodeDrainAction] = v1.NodeDrainHandler(drain, auditNodeDrain)
			}
			if despawn, ok := backend.(v1.EntityDespawnBackend); ok && despawn.EntityDespawnEnabled() {
				mutations[v1.EntityDespawnAction] = v1.EntityDespawnHandler(despawn, auditEntityDespawn)
			}
			if capture, ok := backend.(v1.TraceCaptureBackend); ok && capture.TraceCaptureEnabled() {
				mutations[v1.TraceCaptureAction] = v1.TraceCaptureHandler(capture, auditTraceCapture)
			}
			if s.AllowDebugObservers {
				controller, ok := backend.(v1.DebugObserverControlBackend)
				if !ok || !controller.DebugObserverControlEnabled() {
					return nil, nil, errors.New("this Runtime does not support Debug Observer control")
				}
				mutations[v1.DebugObserverControlAction] = v1.DebugObserverControlHandler(func(*http.Request) (v1.DebugObserverControlBackend, error) {
					return controller, nil
				}, auditDebugObserver)
			}
			if s.AllowPlayerObservers {
				controller, ok := backend.(v1.PlayerObserverControlBackend)
				if !ok || !controller.PlayerObserverControlEnabled() {
					return nil, nil, errors.New("this Runtime does not support Player Observer control")
				}
				mutations[v1.PlayerObserverControlAction] = v1.PlayerObserverControlHandler(func(*http.Request) (v1.PlayerObserverControlBackend, error) {
					return controller, nil
				}, auditPlayerObserver)
			}
			if s.AllowRecording {
				if capture, ok := backend.(interface{ RecordingCaptureEnabled() bool }); !ok || !capture.RecordingCaptureEnabled() {
					return nil, nil, errors.New("this Runtime does not support Management recording")
				}
				mutations[v1.RecordingCaptureAction] = recordingCapture(backend)
			}
			if len(mutations) == 0 {
				return nil, nil, errors.New("this Runtime does not support Management control")
			}
		}
		server.TLSConfig, server.Handler = config, policy.protect(backend, mutations)
	}
	var listener net.Listener
	var err error
	if s.Mode == "production" {
		listener, err = net.Listen("tcp", address)
	} else {
		listener, err = localhttp.Listen(address)
	}
	if err != nil {
		return nil, nil, err
	}
	if s.AccessFile != "" {
		listener = LimitConnections(listener, 64)
	}
	return server, listener, nil
}

func (s Settings) TLSConfig() (*tls.Config, error) {
	config, err := (transporttls.Server{CertFile: s.CertFile, KeyFile: s.KeyFile}).Load()
	if err != nil {
		return nil, err
	}
	if config == nil {
		return nil, errors.New("provide a TLS certificate and key")
	}
	config.MinVersion = tls.VersionTLS13
	if s.ClientCA == "" {
		return config, nil
	}
	certificates, err := os.ReadFile(s.ClientCA)
	if err != nil {
		return nil, fmt.Errorf("read Management client trust roots: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(certificates) {
		return nil, errors.New("Management client trust roots contain no PEM certificate")
	}
	config.ClientCAs, config.ClientAuth = roots, tls.RequireAndVerifyClientCert
	return config, nil
}
