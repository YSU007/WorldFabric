package load

import "sync/atomic"

// Progress reports a phase's completed work. View samples are counted after
// normal Management or Studio validation.
type Progress struct {
	Mode        string `json:"mode,omitempty"`
	Stage       string `json:"stage"`
	EngineTicks uint64 `json:"engineTicks"`
	ViewSamples uint64 `json:"viewSamples"`
}

// Tracker can be read concurrently while one load run updates it.
type Tracker struct {
	active atomic.Pointer[phaseProgress]
}

type phaseProgress struct {
	mode        string
	stage       atomic.Uint32
	engineTicks atomic.Uint64
	viewSamples atomic.Uint64
}

const (
	preparing uint32 = iota
	measuring
	verifying
)

func (t *Tracker) Current() Progress {
	phase := t.active.Load()
	if phase == nil {
		return Progress{Stage: "preparing"}
	}
	stages := [...]string{"preparing", "measuring", "verifying"}
	return Progress{Mode: phase.mode, Stage: stages[phase.stage.Load()],
		EngineTicks: phase.engineTicks.Load(), ViewSamples: phase.viewSamples.Load()}
}

func (t *Tracker) begin(mode string) *phaseProgress {
	if t == nil {
		return nil
	}
	phase := &phaseProgress{mode: mode}
	t.active.Store(phase)
	return phase
}

func (p *phaseProgress) advance(stage uint32) {
	if p != nil {
		p.stage.Store(stage)
	}
}

func (p *phaseProgress) tick() {
	if p != nil {
		p.engineTicks.Add(1)
	}
}

func (p *phaseProgress) sample() {
	if p != nil {
		p.viewSamples.Add(1)
	}
}
