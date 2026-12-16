package com.devicemon.metric.service;

import com.devicemon.common.kafka.EventJson;
import com.devicemon.events.DeviceStatus;
import com.devicemon.events.MetricReceivedEvent;
import com.devicemon.events.Topics;
import com.devicemon.metric.config.IngestionProperties;
import com.devicemon.metric.dto.IngestionResult;
import com.devicemon.metric.dto.MetricReading;
import com.devicemon.metric.exception.IngestionUnavailableException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

/**
 * Validates readings and appends them to the metrics.raw log. Kafka (acks=all, replicated) is
 * the durable system of record for a reading: once we return 202 the reading will be stored
 * AND evaluated, even if the database or the evaluator is temporarily down.
 */
@Service
public class IngestionService {

    private final DeviceStatusCache deviceStatuses;
    private final KafkaTemplate<String, String> kafka;
    private final EventJson json;
    private final IngestionProperties properties;
    private final Clock clock;
    private final Counter acceptedCounter;
    private final Counter rejectedCounter;

    public IngestionService(DeviceStatusCache deviceStatuses, KafkaTemplate<String, String> kafka, EventJson json,
                            IngestionProperties properties, MeterRegistry meterRegistry) {
        this.deviceStatuses = deviceStatuses;
        this.kafka = kafka;
        this.json = json;
        this.properties = properties;
        this.clock = Clock.systemUTC();
        this.acceptedCounter = meterRegistry.counter("metrics.ingested", "outcome", "accepted");
        this.rejectedCounter = meterRegistry.counter("metrics.ingested", "outcome", "rejected");
    }

    public IngestionResult ingest(List<MetricReading> readings) {
        Instant now = clock.instant();
        var statuses = deviceStatuses.statuses(
                readings.stream().map(MetricReading::deviceId).collect(Collectors.toSet()));

        List<IngestionResult.Accepted> accepted = new ArrayList<>();
        List<IngestionResult.Rejected> rejected = new ArrayList<>();
        List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>();

        for (int i = 0; i < readings.size(); i++) {
            MetricReading r = readings.get(i);
            Optional<DeviceStatus> status = statuses.getOrDefault(r.deviceId(), Optional.empty());
            if (status.isEmpty()) {
                rejected.add(new IngestionResult.Rejected(i, "device-unknown", "Device is not registered"));
                continue;
            }
            if (status.get() == DeviceStatus.INACTIVE) {
                rejected.add(new IngestionResult.Rejected(i, "device-inactive", "Device is inactive"));
                continue;
            }
            if (r.measuredAt().isAfter(now.plus(properties.maxClockSkew()))) {
                rejected.add(new IngestionResult.Rejected(i, "timestamp-in-future", "measuredAt is in the future"));
                continue;
            }
            if (!Double.isFinite(r.value())) {
                rejected.add(new IngestionResult.Rejected(i, "value-invalid", "value must be a finite number"));
                continue;
            }
            var event = new MetricReceivedEvent(UUID.randomUUID(), r.deviceId(),
                    r.metricName().trim().toLowerCase(Locale.ROOT), r.value(), r.measuredAt(), now);
            sends.add(kafka.send(Topics.METRICS_RAW, r.deviceId().toString(), json.write(event)));
            accepted.add(new IngestionResult.Accepted(i, event.metricId()));
        }

        awaitAcks(sends);
        acceptedCounter.increment(accepted.size());
        rejectedCounter.increment(rejected.size());
        return new IngestionResult(accepted, rejected);
    }

    private void awaitAcks(List<CompletableFuture<SendResult<String, String>>> sends) {
        try {
            CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new))
                    .get(properties.publishTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IngestionUnavailableException(e);
        } catch (Exception e) {
            // Client retries the whole request; duplicates are possible (at-least-once) and
            // harmless downstream. A client-supplied idempotency key would remove them entirely.
            throw new IngestionUnavailableException(e);
        }
    }
}
