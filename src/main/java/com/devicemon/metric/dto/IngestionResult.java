package com.devicemon.metric.dto;

import java.util.List;
import java.util.UUID;

public record IngestionResult(List<Accepted> accepted, List<Rejected> rejected) {

    public record Accepted(int index, UUID metricId) {
    }

    public record Rejected(int index, String code, String reason) {
    }
}
