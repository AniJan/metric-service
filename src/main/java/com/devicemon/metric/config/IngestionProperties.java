package com.devicemon.metric.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "ingestion")
public record IngestionProperties(
        @DefaultValue("1000") int maxBatchSize,
        @DefaultValue("5m") Duration maxClockSkew,
        @DefaultValue("30s") Duration deviceStatusCacheTtl,
        @DefaultValue("5s") Duration publishTimeout,
        @DefaultValue("30d") Duration retention) {
}
