//go:build linux || darwin

package studio

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	v1 "distributed_world_engine/management/v1"
)

func TestOperationAuditSurvivesReopenAndPreservesUnknownOutcome(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.json")
	var prior operationAudit
	closePrior, err := prior.open(path, "mesh")
	if err != nil {
		t.Fatal(err)
	}
	target := v1.ControlScope{WorldID: "world", SpaceID: "space", InstanceID: "instance"}
	entry := operationEntry{ControlScope: target, At: time.Now().UTC(), Principal: "operator", Action: v1.CancelTopologyAction, Change: "plan"}
	first, err := prior.begin(entry)
	if err != nil {
		t.Fatal(err)
	}
	if err := prior.complete(first, http.StatusOK, nil); err != nil {
		t.Fatal(err)
	}
	second, err := prior.begin(entry)
	if err != nil {
		t.Fatal(err)
	}
	var contender operationAudit
	if unlock, err := contender.open(path, "mesh"); err == nil {
		unlock()
		t.Fatal("another process could open the same audit file")
	}
	closePrior()
	if err := prior.complete(second, http.StatusOK, nil); err == nil {
		t.Fatal("a closed audit accepted a result")
	}

	var reopened operationAudit
	closeReopened, err := reopened.open(path, "mesh")
	if err != nil {
		t.Fatal(err)
	}
	defer closeReopened()
	history := reopened.recent(target)
	if len(history) != 2 || history[0].ID != second || history[0].Status != 0 ||
		history[1].ID != first || history[1].Status != http.StatusOK || history[1].Origin != "management.audit" ||
		history[1].Class != v1.EventClassAudit || history[1].Type != studioOperationEventType || !history[1].Timestamp.Equal(entry.At) {
		t.Fatalf("reopen changed the audit records: %+v", history)
	}
	foreign := target
	foreign.InstanceID = "unrelated"
	if len(reopened.recent(foreign)) != 0 {
		t.Fatal("audit records leaked across instances")
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 || info.Size() > maxStudioAuditFile {
		t.Fatalf("audit permissions or size invalid: %v %v", info, err)
	}
}

func TestOperationAuditRetainsOnlyLatestEntriesAndRejectsWrongConnection(t *testing.T) {
	var audit operationAudit
	target := v1.ControlScope{WorldID: "world", SpaceID: "space", InstanceID: "instance"}
	entry := operationEntry{ControlScope: target, At: time.Now().UTC(), Principal: "operator", Action: v1.CancelTopologyAction, Change: "plan"}
	first, err := audit.begin(entry)
	if err != nil {
		t.Fatal(err)
	}
	var last string
	for range maxStudioOperationAudit {
		last, err = audit.begin(entry)
		if err != nil {
			t.Fatal(err)
		}
	}
	history := audit.recent(target)
	if len(history) != maxStudioOperationAudit || history[0].ID != last || history[len(history)-1].ID == first {
		t.Fatalf("audit does not preserve its bounded order")
	}
	path := filepath.Join(t.TempDir(), "audit.json")
	closeAudit, err := audit.open(path, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := audit.begin(entry); err != nil {
		t.Fatal(err)
	}
	closeAudit()
	var wrong operationAudit
	if unlock, err := wrong.open(path, "beta"); err == nil {
		unlock()
		t.Fatal("audit was reassigned to a different connection")
	}
}
