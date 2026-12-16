package com.devicemon.metric.dto;

import java.time.Instant;
import java.util.UUID;

public record MetricReading(UUID deviceId, String metricName, double value, Instant measuredAt) {
}
