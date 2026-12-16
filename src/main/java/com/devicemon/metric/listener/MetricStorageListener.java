package com.devicemon.metric.listener;

import com.devicemon.common.kafka.EventJson;
import com.devicemon.events.MetricReceivedEvent;
import com.devicemon.events.Topics;
import com.devicemon.metric.repository.MetricStore;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Persists raw metrics in batches. Independent consumer group from the evaluator: a slow
 * database never delays alerting, and each side scales on its own.
 */
@Component
@RequiredArgsConstructor
public class MetricStorageListener {

    private final EventJson json;
    private final MetricStore store;

    @KafkaListener(topics = Topics.METRICS_RAW, groupId = "metric-service.storage", batch = "true",
            concurrency = "${ingestion.storage-concurrency:3}")
    public void on(List<ConsumerRecord<String, String>> records) {
        List<MetricReceivedEvent> metrics = records.stream()
                .filter(r -> r.value() != null)
                .<MetricReceivedEvent>map(r -> json.read(r.value(), MetricReceivedEvent.class))
                .toList();
        store.saveAll(metrics);
    }
}
