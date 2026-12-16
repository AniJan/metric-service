package com.devicemon.metric.listener;

import com.devicemon.common.kafka.EventJson;
import com.devicemon.events.DeviceSnapshotEvent;
import com.devicemon.events.Topics;
import com.devicemon.metric.repository.DeviceProjectionRepository;
import com.devicemon.metric.service.DeviceStatusCache;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class DeviceEventsListener {

    private final EventJson json;
    private final DeviceProjectionRepository store;
    private final DeviceStatusCache cache;

    @KafkaListener(topics = Topics.DEVICE_EVENTS, groupId = "metric-service.device-projection")
    public void on(ConsumerRecord<String, String> record) {
        if (record.value() == null) {
            return;
        }
        var event = json.read(record.value(), DeviceSnapshotEvent.class);
        store.apply(event.deviceId(), event.status().name(), event.customerOrgId(), event.technicianIds(),
                event.version());
        cache.evict(event.deviceId()); // local instance only; other replicas converge within the TTL
    }
}
