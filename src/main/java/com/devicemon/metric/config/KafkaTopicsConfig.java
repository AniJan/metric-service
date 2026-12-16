package com.devicemon.metric.config;

import com.devicemon.events.Topics;
import java.time.Duration;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicsConfig {

    /**
     * Keyed by deviceId. Partition count bounds evaluator parallelism, so it is sized for
     * growth up front (re-partitioning breaks per-key ordering).
     */
    @Bean
    NewTopic metricsRawTopic() {
        return TopicBuilder.name(Topics.METRICS_RAW)
                .partitions(12)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(Duration.ofDays(3).toMillis()))
                .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "lz4")
                .build();
    }
}
