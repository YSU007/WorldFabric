//go:build !darwin && !linux

package processmetrics

import v1 "distributed_world_engine/management/v1"

func osMetricNames() []string { return nil }

func appendOSMetrics(out []v1.Metric, _ string) []v1.Metric { return out }
