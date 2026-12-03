package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

type Assertion struct {
	Name    string `json:"name"`
	Passed  bool   `json:"passed"`
	Details string `json:"details,omitempty"`
}

type Report struct {
	Version    string      `json:"version"`
	Scenario   string      `json:"scenario"`
	InstanceID string      `json:"instanceId,omitempty"`
	StartedAt  time.Time   `json:"startedAt"`
	FinishedAt time.Time   `json:"finishedAt"`
	Passed     bool        `json:"passed"`
	Assertions []Assertion `json:"assertions"`
}

// Verify drives an independent sandbox with the same commands available in
// Playground. The supplied context bounds the run and all of its resources.
func Verify(ctx context.Context, scenario string) (report Report) {
	report = Report{Version: v1.Version, Scenario: scenario, StartedAt: time.Now().UTC(), Passed: true, Assertions: []Assertion{}}
	defer func() { report.FinishedAt = time.Now().UTC() }()
	check := func(name string, err error) bool {
		outcome := Assertion{Name: name, Passed: err == nil}
		if err != nil {
			outcome.Details = err.Error()
			report.Passed = false
		}
		report.Assertions = append(report.Assertions, outcome)
		return outcome.Passed
	}
	runner := New(ctx)
	defer runner.Stop()
	state, err := runner.Load(ctx, scenario)
	if !check("initialize sandbox", err) {
		return
	}
	report.InstanceID = state.InstanceID
	_, source := runner.Active()
	caps, err := source.Capabilities(ctx)
	if !check("discover runtime capabilities", err) {
		return
	}
	entity := func() (v1.Detail, error) {
		return source.Entity(ctx, caps.WorldID, caps.Spaces[0].ID, state.Actor)
	}
	before, err := entity()
	if err == nil && before.SpatialCell != "west" {
		err = fmt.Errorf("initial spatial Cell %q", before.SpatialCell)
	}
	if !check("inspect initial canonical actor", err) {
		return
	}
	cmd := Command{InstanceID: state.InstanceID, ID: "verify-crossing", Action: "march",
		Vector: foundation.Vec2{X: 6}, Speed: 10}
	if scenario == "mmo-seamless" {
		cmd.Action, cmd.Vector.X = "move", 12
	}
	result, err := runner.Command(ctx, cmd)
	if err == nil && !result.Accepted {
		err = errors.New(result.Message)
	}
	if !check("commit crossing command", err) {
		return
	}
	after, err := waitForCell(ctx, entity, "east")
	if !check("cross spatial Cell boundary", err) {
		return
	}
	if after.ID != before.ID {
		err = fmt.Errorf("entity changed from %d to %d", before.ID, after.ID)
	}
	check("preserve entity identity", err)
	err = nil
	if scenario == "slg-sticky" {
		if after.AuthorityCell != before.AuthorityCell || after.Epoch != before.Epoch {
			err = fmt.Errorf("sticky authority changed to %s at Epoch %d", after.AuthorityCell, after.Epoch)
		}
		check("retain original authority and Epoch", err)
	} else {
		if after.AuthorityCell != "east" || after.Epoch <= before.Epoch {
			err = fmt.Errorf("authority %s at Epoch %d", after.AuthorityCell, after.Epoch)
		}
		check("advance authority and Epoch", err)
	}
	if scenario == "mmo-seamless" {
		view, err := runner.PlayerView(ctx, state.InstanceID)
		if err == nil && len(view.Visible) == 0 {
			err = errors.New("the player AOI is empty")
		}
		check("read player AOI", err)
	}
	runner.Stop()
	if _, backend := runner.Active(); backend != nil {
		err = errors.New("the sandbox is still active")
	} else {
		err = nil
	}
	check("release sandbox resources", err)
	return
}

func waitForCell(ctx context.Context, entity func() (v1.Detail, error), cell foundation.CellID) (v1.Detail, error) {
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		current, err := entity()
		if err != nil || current.SpatialCell == cell {
			return current, err
		}
		select {
		case <-ctx.Done():
			return current, fmt.Errorf("last spatial Cell %q: %w", current.SpatialCell, ctx.Err())
		case <-ticker.C:
		}
	}
}
