package load

import (
	"context"

	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

// Fixture is a seeded live Runtime for end-to-end observation measurements.
type Fixture struct {
	sample sampleWorld
}

func NewFixture(ctx context.Context, config Config) (*Fixture, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	sample, err := createWorld(ctx, config)
	if err != nil {
		return nil, err
	}
	return &Fixture{sample: sample}, nil
}

func (f *Fixture) Backend() (v1.Backend, error) {
	return local.New(f.sample.kernel, "benchmark")
}

func (f *Fixture) Run(ctx context.Context) error {
	return f.sample.space.Run(ctx, nil)
}
