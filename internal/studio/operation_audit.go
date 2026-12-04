package studio

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const (
	maxStudioOperationAudit  = 64
	maxStudioAuditFile       = 256 << 10
	studioOperationEventType = "management.control.operation"
)

type operationEntry struct {
	v1.ControlScope
	ID               string                     `json:"eventId"`
	Origin           string                     `json:"eventOrigin"`
	LegacyClass      v1.EventClass              `json:"eventClass,omitempty"`
	Version          string                     `json:"schemaVersion"`
	At               time.Time                  `json:"at"`
	Principal        string                     `json:"principal"`
	Action           string                     `json:"action"`
	Change           string                     `json:"changeId"`
	Status           int                        `json:"status"`
	Target           *v1.AuthorityOffloadTarget `json:"target,omitempty"`
	Outcome          string                     `json:"outcome,omitempty"`
	Revision         int64                      `json:"revision,string,omitempty"`
	Admission        *v1.NodeAdmissionTarget    `json:"admission,omitempty"`
	RetirementWorker foundation.NodeID          `json:"retirementWorker,omitempty"`
	Drain            *v1.NodeDrainTarget        `json:"drain,omitempty"`
	ApplyTopology    *topologyApplyAudit        `json:"applyTopology,omitempty"`
	Retarget         *v1.TopologyRetargetTarget `json:"retarget,omitempty"`
	Despawn          *v1.EntityDespawnTarget    `json:"despawn,omitempty"`
	TraceCapture     *v1.TraceCaptureTarget     `json:"traceCapture,omitempty"`
	Recording        *v1.RecordingTarget        `json:"recording,omitempty"`
	CaptureStartedAt *time.Time                 `json:"captureStartedAt,omitempty"`
	CaptureEndsAt    *time.Time                 `json:"captureEndsAt,omitempty"`

	RuntimeChangeID string `json:"runtimeChangeId,omitempty"`
	TopologyVersion uint64 `json:"topologyVersion,string,omitempty"`
}

type topologyApplyAudit struct {
	ExpectedVersion uint64 `json:"expectedVersion,string"`
	PlanSHA256      string `json:"planSha256"`
	AssignmentCount int    `json:"assignmentCount"`
}

type operationAuditEvent struct {
	operationEntry
	Type      string        `json:"type"`
	Class     v1.EventClass `json:"eventClass"`
	Timestamp time.Time     `json:"timestamp"`
}

type operationAudit struct {
	mu         sync.Mutex
	entries    []operationEntry
	path       string
	connection string
	closed     bool
}

type auditFile struct {
	Version    string           `json:"schemaVersion"`
	Connection string           `json:"connection"`
	Entries    []operationEntry `json:"entries"`
}

func (a *operationAudit) open(path, connection string) (func(), error) {
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	a.path, a.connection = filepath.Join(parent, filepath.Base(path)), connection
	lock, err := lockOperationAudit(a.path + ".lock")
	if err != nil {
		return nil, err
	}
	if err := a.load(); err != nil {
		_ = lock.Close()
		return nil, err
	}
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.closed = true
		_ = lock.Close()
	}, nil
}

func (a *operationAudit) load() error {
	var saved auditFile
	found, err := readPrivateAudit(a.path, &saved)
	if err != nil || !found {
		return err
	}
	if saved.Version != v1.Version || saved.Connection != a.connection || len(saved.Entries) > maxStudioOperationAudit {
		return errors.New("operation audit belongs to a different connection or uses an incompatible format")
	}
	seen := make(map[string]bool, len(saved.Entries))
	for i := range saved.Entries {
		entry := &saved.Entries[i]
		id, err := hex.DecodeString(entry.ID)
		if err != nil || len(id) != 16 || seen[entry.ID] || entry.Origin != "management.audit" || entry.Version != v1.Version ||
			entry.At.IsZero() || !validConnectionID(entry.Principal) || entry.InstanceID == "" || entry.WorldID == "" || entry.SpaceID == "" ||
			!entry.validControl() ||
			(entry.LegacyClass != "" && entry.LegacyClass != v1.EventClassAudit) ||
			(entry.Status != 0 && (entry.Status < 100 || entry.Status > 599)) {
			return errors.New("invalid operation audit entry")
		}
		seen[entry.ID] = true
		// The HTTP representation carries its classification separately
		// from the versioned journal on disk.
		entry.LegacyClass = ""
	}
	a.entries = saved.Entries
	return nil
}

func (entry operationEntry) validControl() bool {
	if entry.ApplyTopology != nil && entry.Action != v1.TopologyApplyAction {
		return false
	}
	if entry.Retarget != nil && entry.Action != v1.TopologyRetargetAction {
		return false
	}
	if entry.Admission != nil && entry.Action != v1.NodeAdmissionAction {
		return false
	}
	if entry.RetirementWorker != "" && entry.Action != v1.NodeRetirementAction {
		return false
	}
	if entry.Despawn != nil && entry.Action != v1.EntityDespawnAction {
		return false
	}
	if entry.Recording != nil && entry.Action != v1.RecordingCaptureAction {
		return false
	}
	if entry.Action != v1.TraceCaptureAction && (entry.TraceCapture != nil || entry.CaptureStartedAt != nil || entry.CaptureEndsAt != nil) {
		return false
	}
	switch entry.Action {
	case v1.CancelTopologyAction:
		return entry.Change != "" && entry.Target == nil && entry.Outcome == "" && entry.Revision == 0 &&
			entry.Drain == nil && entry.RuntimeChangeID == "" && entry.TopologyVersion == 0
	case v1.TopologyApplyAction:
		plan := entry.ApplyTopology
		if plan == nil || entry.Change == "" || entry.Target != nil || entry.Drain != nil || entry.Revision != 0 ||
			entry.RuntimeChangeID != "" || plan.ExpectedVersion == 0 || plan.ExpectedVersion == ^uint64(0) ||
			plan.AssignmentCount < 1 || plan.AssignmentCount > v1.MaxTopologyApplyAssignments {
			return false
		}
		if digest, err := hex.DecodeString(plan.PlanSHA256); err != nil || len(digest) != sha256.Size {
			return false
		}
		if entry.Status == http.StatusOK {
			return entry.Outcome == "published" && entry.TopologyVersion == plan.ExpectedVersion+1
		}
		return entry.Outcome == "" && entry.TopologyVersion == 0
	case v1.TopologyRetargetAction:
		if entry.Retarget == nil || entry.Target != nil || entry.Drain != nil ||
			entry.RuntimeChangeID != "" || entry.TopologyVersion != 0 || entry.Revision != 0 {
			return false
		}
		command := v1.TopologyRetargetRequest{TopologyRetargetTarget: *entry.Retarget, Confirm: *entry.Retarget}
		if entry.Change != command.ChangeID || command.Validate() != nil {
			return false
		}
		if entry.Status == http.StatusOK {
			return entry.Outcome == "retargeted"
		}
		return entry.Outcome == ""
	case v1.AuthorityOffloadAction:
		if entry.Target == nil || entry.Drain != nil || entry.RuntimeChangeID != "" || entry.TopologyVersion != 0 {
			return false
		}
		command := v1.AuthorityOffloadRequest{AuthorityOffloadTarget: *entry.Target, Confirm: *entry.Target, MigrationID: entry.Change}
		if command.Validate() != nil {
			return false
		}
		if entry.Status == http.StatusOK {
			return (entry.Outcome == "committed" || entry.Outcome == "aborted") && entry.Revision > 0
		}
		return entry.Outcome == "" && entry.Revision == 0
	case v1.NodeAdmissionAction:
		if entry.Admission == nil || entry.Target != nil || entry.Drain != nil ||
			entry.RuntimeChangeID != "" || entry.TopologyVersion != 0 || entry.Revision != 0 {
			return false
		}
		command := v1.NodeAdmissionRequest{NodeAdmissionTarget: *entry.Admission, Confirm: *entry.Admission, RequestID: entry.Change}
		if command.Validate() != nil {
			return false
		}
		if entry.Status == http.StatusOK {
			return entry.Outcome == "admitted"
		}
		return entry.Outcome == ""
	case v1.NodeRetirementAction:
		if entry.Target != nil || entry.Drain != nil || entry.RuntimeChangeID != "" || entry.TopologyVersion != 0 || entry.Revision != 0 {
			return false
		}
		command := v1.NodeRetirementRequest{WorkerID: entry.RetirementWorker, Confirm: entry.RetirementWorker, RequestID: entry.Change}
		if command.Validate() != nil {
			return false
		}
		if entry.Status == http.StatusOK {
			return entry.Outcome == "retired"
		}
		return entry.Outcome == ""
	case v1.NodeDrainAction:
		if entry.Drain == nil || entry.Target != nil || entry.Revision != 0 {
			return false
		}
		command := v1.NodeDrainRequest{NodeDrainTarget: *entry.Drain, Confirm: *entry.Drain, RequestID: entry.Change}
		if command.Validate() != nil {
			return false
		}
		if entry.Status == http.StatusOK {
			return entry.Outcome == "drained" && entry.RuntimeChangeID != "" && entry.TopologyVersion == command.ExpectedVersion+1
		}
		return entry.Outcome == "" && entry.RuntimeChangeID == "" && entry.TopologyVersion == 0
	case v1.EntityDespawnAction:
		if entry.Despawn == nil || entry.Target != nil || entry.Drain != nil || entry.RuntimeChangeID != "" || entry.TopologyVersion != 0 {
			return false
		}
		command := v1.EntityDespawnRequest{EntityDespawnTarget: *entry.Despawn, Confirm: *entry.Despawn, RequestID: entry.Change}
		if command.Validate() != nil {
			return false
		}
		if entry.Status == http.StatusOK {
			return entry.Outcome == "despawned" && entry.Revision > 0
		}
		return entry.Outcome == "" && entry.Revision == 0
	case v1.TraceCaptureAction:
		if entry.TraceCapture == nil || entry.Target != nil || entry.Drain != nil || entry.Despawn != nil ||
			entry.RuntimeChangeID != "" || entry.TopologyVersion != 0 || entry.Revision != 0 {
			return false
		}
		command := v1.TraceCaptureRequest{TraceCaptureTarget: *entry.TraceCapture, Confirm: *entry.TraceCapture, RequestID: entry.Change}
		if command.Validate() != nil {
			return false
		}
		if entry.Status == http.StatusOK {
			return entry.Outcome == "started" && entry.CaptureStartedAt != nil && !entry.CaptureStartedAt.IsZero() &&
				entry.CaptureEndsAt != nil && entry.CaptureEndsAt.Sub(*entry.CaptureStartedAt) == time.Duration(command.DurationSeconds)*time.Second
		}
		return entry.Outcome == "" && entry.CaptureStartedAt == nil && entry.CaptureEndsAt == nil
	case v1.RecordingCaptureAction:
		if entry.Recording == nil || entry.Target != nil || entry.Drain != nil || entry.Despawn != nil ||
			entry.RuntimeChangeID != "" || entry.TopologyVersion != 0 || entry.Revision != 0 {
			return false
		}
		command := v1.RecordingCaptureRequest{RecordingTarget: *entry.Recording, Confirm: *entry.Recording, RequestID: entry.Change}
		if command.Validate() != nil {
			return false
		}
		if entry.Status == http.StatusOK {
			return entry.Outcome == "captured"
		}
		return entry.Outcome == ""
	default:
		return false
	}
}

func (a *operationAudit) save(entries []operationEntry) error {
	if a.closed {
		return errors.New("operation audit is closed")
	}
	if a.path == "" {
		a.entries = entries
		return nil
	}
	saved := auditFile{Version: v1.Version, Connection: a.connection, Entries: entries}
	replaced, err := writePrivateAudit(a.path, saved)
	if replaced {
		a.entries = entries
	}
	return err
}

func (a *operationAudit) begin(entry operationEntry) (string, error) {
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	entry.ID = hex.EncodeToString(entropy[:])
	entry.Origin, entry.Version = "management.audit", v1.Version
	a.mu.Lock()
	defer a.mu.Unlock()
	count := min(len(a.entries), maxStudioOperationAudit-1)
	entries := make([]operationEntry, 1, count+1)
	entries[0] = entry
	entries = append(entries, a.entries[:count]...)
	return entry.ID, a.save(entries)
}

func (a *operationAudit) complete(id string, status int, receipt any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	index := slices.IndexFunc(a.entries, func(entry operationEntry) bool { return entry.ID == id })
	if index < 0 {
		return fmt.Errorf("operation audit entry expired")
	}
	entries := slices.Clone(a.entries)
	entries[index].Status = status
	switch result := receipt.(type) {
	case v1.TopologyApplyReceipt:
		entries[index].Outcome, entries[index].TopologyVersion = result.Outcome, result.TopologyVersion
	case v1.TopologyRetargetReceipt:
		entries[index].Outcome = result.Outcome
	case v1.AuthorityOffloadReceipt:
		entries[index].Outcome, entries[index].Revision = result.Outcome, result.Revision
	case v1.EntityDespawnReceipt:
		entries[index].Outcome, entries[index].Revision = result.Outcome, result.Revision
	case v1.TraceCaptureReceipt:
		entries[index].Outcome = result.Outcome
		entries[index].CaptureStartedAt, entries[index].CaptureEndsAt = &result.StartedAt, &result.EndsAt
	case v1.RecordingCaptureResult:
		if status == http.StatusOK {
			entries[index].Outcome = "captured"
		}
	case v1.NodeAdmissionReceipt:
		entries[index].Outcome = result.Outcome
	case v1.NodeRetirementReceipt:
		entries[index].Outcome = result.Outcome
	case v1.NodeDrainReceipt:
		entries[index].Outcome, entries[index].RuntimeChangeID, entries[index].TopologyVersion =
			result.Outcome, result.ChangeID, result.TopologyVersion
	}
	return a.save(entries)
}

func (a *operationAudit) recent(target v1.ControlScope) []operationAuditEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]operationAuditEvent, 0, len(a.entries))
	for _, entry := range a.entries {
		if entry.ControlScope == target {
			out = append(out, operationAuditEvent{operationEntry: entry, Type: studioOperationEventType,
				Class: v1.EventClassAudit, Timestamp: entry.At})
		}
	}
	return out
}
