package local

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

const maxProfileMetrics = 16

var (
	profileMetricSegment = regexp.MustCompile("^[a-z][a-z0-9_]*$")
	profileMetricUnit    = regexp.MustCompile("^[a-z][a-z0-9_-]*$")
	metricDecimal        = regexp.MustCompile("^-?[0-9]+([.][0-9]+)?$")
)

// ProfileOptions configures a Profile's Management capabilities.
type ProfileOptions struct {
	Name           string
	Version        string
	Metrics        []ProfileMetric
	PlayerObserver PlayerObserverBinding
}

// ProfileMetric declares a gauge or counter read from the selected Space.
// Readers may run concurrently, must honor cancellation, and should use a
// bounded Runtime inspection. Unavailable reads are omitted from diagnostics.
type ProfileMetric struct {
	Name string
	Unit string
	Type string
	Read func(context.Context, foundation.SpaceID) (MetricSample, error)
}

// MetricSample contains a decimal value observed at the given wall time.
type MetricSample struct {
	Value     string
	SampledAt time.Time
}

func validateProfileMetrics(profile string, metrics []ProfileMetric) error {
	if len(metrics) == 0 {
		return nil
	}
	if len(metrics) > maxProfileMetrics || len(profile) > 32 || !profileMetricSegment.MatchString(profile) {
		return fmt.Errorf("profile diagnostics require a valid profile name and at most %d metrics", maxProfileMetrics)
	}
	registered := make(map[string]bool, len(metrics))
	for _, metric := range metrics {
		if len(metric.Name) > 32 || !profileMetricSegment.MatchString(metric.Name) || registered[metric.Name] ||
			len(metric.Unit) > 24 || !profileMetricUnit.MatchString(metric.Unit) ||
			(metric.Type != "counter" && metric.Type != "gauge") || metric.Read == nil {
			return fmt.Errorf("invalid profile diagnostic %q", metric.Name)
		}
		registered[metric.Name] = true
	}
	return nil
}

func (b *Backend) profileMetricName(name string) string {
	return "profile." + b.profile + "." + name
}

func (b *Backend) appendProfileMetrics(ctx context.Context, space foundation.SpaceID, metrics []v1.Metric) ([]v1.Metric, error) {
	for _, metric := range b.profileMetrics {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sample, err := metric.Read(ctx, space)
		if err != nil || sample.SampledAt.IsZero() || !validMetricValue(sample.Value, metric.Type) {
			continue
		}
		metrics = append(metrics, v1.Metric{
			Name: b.profileMetricName(metric.Name), Unit: metric.Unit, Type: metric.Type,
			Value: sample.Value, SampledAt: sample.SampledAt.UTC(), Scope: string(space),
			Source: "profile." + b.profile, InstanceID: b.instance,
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return metrics, nil
}

func validMetricValue(value, kind string) bool {
	return len(value) <= 48 && metricDecimal.MatchString(value) && (kind == "gauge" || value[0] != '-')
}
