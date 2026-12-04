package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"distributed_world_engine/scenario"
)

func TestWfctlRunsTheSameStandardScenariosAndSuites(t *testing.T) {
	invoke := func(args []string, out any, expected int) {
		t.Helper()
		buffer, stderr := new(bytes.Buffer), new(bytes.Buffer)
		if code := run(context.Background(), args, buffer, stderr); code != expected {
			t.Fatalf("wfctl %v exited %d: %s\nresult: %s", args, code, stderr.String(), buffer.String())
		}
		if out != nil {
			if err := json.NewDecoder(buffer).Decode(out); err != nil {
				t.Fatal(err)
			}
		}
	}
	var one scenario.Report
	invoke([]string{"scenarios", "run", "-id", "slg-sticky"}, &one, 0)
	if !one.Passed || one.Evidence == nil || one.Evidence.EntityID == 0 {
		t.Fatalf("wfctl did not run the real scene: %+v", one)
	}
	var suite scenario.SuiteReport
	invoke([]string{"tests", "run", "-suite", "local-regressions"}, &suite, 0)
	if !suite.Passed || len(suite.Reports) != 4 || suite.Reports[3].Scenario != "mmo-idempotent-command" {
		t.Fatalf("wfctl did not run the shared suite: %+v", suite)
	}
	invoke([]string{"capabilities", "-runtime", "http://192.0.2.1"}, nil, 2)
	invoke([]string{"entities", "inspect"}, nil, 2)
	invoke([]string{"scenarios", "run", "-id", "not-registered"}, &one, 1)
	if one.Passed {
		t.Fatalf("unknown scenario produced false success: %+v", one)
	}
}
