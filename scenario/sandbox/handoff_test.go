package sandbox

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestManagedHandoffMatchesNativeStagesAndDurableReceipts(t *testing.T) {
	dir := os.Getenv("WF_STUDIO_CHAOS_BINARIES")
	if dir == "" || testing.Short() {
		t.Skip("run make studio-chaos-test to provide the real isolated binaries")
	}
	binaries, err := OpenBinaries(dir)
	if err != nil {
		t.Fatal(err)
	}
	data := t.TempDir()
	t.Setenv("TMPDIR", data)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	report := binaries.Run(ctx, DurableHandoff, nil).VerificationReport()
	if !report.Passed {
		for _, step := range report.Steps {
			if !step.Passed {
				t.Logf("%s: %s", step.ID, step.Details)
			}
		}
		t.Fatal("managed durable handoff did not verify")
	}
	observed := report.Evidence
	if observed == nil || len(observed.Events) != 7 || len(observed.Traces) != 1 ||
		observed.Traces[0].TraceID != observed.Events[4].TraceID {
		t.Fatalf("missing durable handoff evidence: %+v", observed)
	}
	if report.Steps[len(report.Steps)-1].ID != "cleanup" {
		t.Fatal("managed cluster cleanup did not report")
	}
	if entries, err := os.ReadDir(data); err != nil || len(entries) != 0 {
		t.Fatalf("scenario left isolated data: %+v %v", entries, err)
	}
}
