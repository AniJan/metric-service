package com.devicemon.metric.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class MetricDtos {

    private MetricDtos() {
    }

    public record MetricRequest(
            @NotNull UUID deviceId,
            @NotNull @Pattern(regexp = "^[A-Za-z][A-Za-z0-9_.]{0,63}$") String metricName,
            @NotNull Double value,
            @NotNull Instant timestamp) {

        public MetricReading toReading() {
            return new MetricReading(deviceId, metricName, value, timestamp);
        }
    }

    public record MetricBatchRequest(@NotEmpty @Size(max = 1000) List<@Valid @NotNull MetricRequest> metrics) {
    }
}
