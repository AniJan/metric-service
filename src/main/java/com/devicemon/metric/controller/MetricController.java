package com.devicemon.metric.controller;

import com.devicemon.common.security.CurrentUser;
import com.devicemon.common.web.BusinessRuleException;
import com.devicemon.metric.dto.IngestionResult;
import com.devicemon.metric.dto.MetricDtos.MetricBatchRequest;
import com.devicemon.metric.dto.MetricDtos.MetricRequest;
import com.devicemon.metric.repository.DeviceProjectionRepository;
import com.devicemon.metric.repository.MetricStore.MetricPoint;
import com.devicemon.metric.repository.MetricStore;
import com.devicemon.metric.service.IngestionService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
public class MetricController {

    private final IngestionService ingestion;
    private final MetricStore store;
    private final DeviceProjectionRepository devices;

    /**
     * Single reading. 202: accepted into the durable log, evaluated asynchronously.
     * Callers are machines: Keycloak service accounts with the DEVICE_GATEWAY role
     * (client-credentials grant). ADMIN is allowed for manual testing.
     */
    @PostMapping("/api/v1/metrics")
    @PreAuthorize("hasAnyRole('DEVICE_GATEWAY','ADMIN')")
    public ResponseEntity<IngestionResult> ingest(@Valid @RequestBody MetricRequest request) {
        IngestionResult result = ingestion.ingest(List.of(request.toReading()));
        if (!result.rejected().isEmpty()) {
            var rejection = result.rejected().getFirst();
            throw new BusinessRuleException(rejection.code(), rejection.reason());
        }
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(result);
    }

    /** Batch of readings (gateways / edge collectors). Partial success, reported per item. */
    @PostMapping("/api/v1/metrics/batch")
    @PreAuthorize("hasAnyRole('DEVICE_GATEWAY','ADMIN')")
    public ResponseEntity<IngestionResult> ingestBatch(@Valid @RequestBody MetricBatchRequest request) {
        IngestionResult result = ingestion.ingest(request.metrics().stream().map(MetricRequest::toReading).toList());
        HttpStatus status = result.accepted().isEmpty() ? HttpStatus.UNPROCESSABLE_ENTITY
                : result.rejected().isEmpty() ? HttpStatus.ACCEPTED : HttpStatus.MULTI_STATUS;
        return ResponseEntity.status(status).body(result);
    }

    @GetMapping("/api/v1/devices/{deviceId}/metrics")
    @PreAuthorize("hasAnyRole('ADMIN','CUSTOMER','TECHNICIAN')")
    public List<MetricPoint> history(CurrentUser user,
                                     @PathVariable UUID deviceId,
                                     @RequestParam(required = false) String metricName,
                                     @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
                                     @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
                                     @RequestParam(defaultValue = "1000") @Min(1) @Max(10_000) int limit) {
        devices.checkAccess(user, deviceId); // 404 if not owned / not assigned
        Instant end = to == null ? Instant.now() : to;
        Instant start = from == null ? end.minus(Duration.ofHours(24)) : from;
        String name = metricName == null ? null : metricName.trim().toLowerCase(Locale.ROOT);
        return store.history(deviceId, name, start, end, limit);
    }
}
