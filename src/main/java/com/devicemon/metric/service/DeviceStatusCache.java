package com.devicemon.metric.service;

import com.devicemon.events.DeviceStatus;
import com.devicemon.metric.config.IngestionProperties;
import com.devicemon.metric.repository.DeviceProjectionRepository;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Component;

/**
 * Keeps the database off the ingestion hot path. Trade-off: a deactivation becomes visible to
 * ingestion within the TTL (eventual consistency, agreed acceptable). Alert-service closes the
 * device's alerts on deactivation regardless, so a late metric cannot leave a dangling alert open
 * for long.
 */
@Component
public class DeviceStatusCache {

    private final DeviceProjectionRepository store;
    private final Cache<UUID, Optional<DeviceStatus>> cache;

    public DeviceStatusCache(DeviceProjectionRepository store, IngestionProperties properties) {
        this.store = store;
        this.cache = Caffeine.newBuilder()
                .maximumSize(2_000_000)
                .expireAfterWrite(properties.deviceStatusCacheTtl())
                .build();
    }

    public Map<UUID, Optional<DeviceStatus>> statuses(Collection<UUID> deviceIds) {
        return cache.getAll(deviceIds, missing -> {
            Map<UUID, String> found = store.findStatuses(List.copyOf(missing));
            Map<UUID, Optional<DeviceStatus>> loaded = new HashMap<>();
            for (UUID id : missing) {
                loaded.put(id, Optional.ofNullable(found.get(id)).map(DeviceStatus::valueOf));
            }
            return loaded;
        });
    }

    public void evict(UUID deviceId) {
        cache.invalidate(deviceId);
    }
}
