package processmetrics

import (
	"strconv"
	"time"

	"distributed_world_engine/internal/telemetry"
	v1 "distributed_world_engine/management/v1"
)

func NetworkNames(capture *telemetry.Telemetry) []string {
	if _, _, enabled := capture.ServiceSocketBytes(); !enabled {
		return nil
	}
	return []string{v1.MetricServiceSocketReceived, v1.MetricServiceSocketSent}
}

func AppendNetwork(out []v1.Metric, scope string, capture *telemetry.Telemetry) []v1.Metric {
	received, sent, enabled := capture.ServiceSocketBytes()
	if !enabled {
		return out
	}
	at := time.Now().UTC()
	return append(out,
		v1.Metric{Name: v1.MetricServiceSocketReceived, Scope: scope, Unit: "byte", Type: "counter",
			Value: strconv.FormatUint(received, 10), Source: v1.MetricSourceServiceSocket, SampledAt: at},
		v1.Metric{Name: v1.MetricServiceSocketSent, Scope: scope, Unit: "byte", Type: "counter",
			Value: strconv.FormatUint(sent, 10), Source: v1.MetricSourceServiceSocket, SampledAt: at})
}
