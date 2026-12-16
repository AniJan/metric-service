package com.devicemon.metric.config;

import io.micrometer.observation.ObservationRegistry;
import org.springframework.boot.autoconfigure.mongo.MongoClientSettingsBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.mongodb.observability.ContextProviderFactory;
import org.springframework.data.mongodb.observability.MongoObservationCommandListener;

/**
 * One span per MongoDB command (insert, aggregate, ...), nested under the Kafka listener or HTTP
 * span, so Jaeger shows the database call in the trace like the JDBC calls of other services.
 */
@Configuration(proxyBeanMethods = false)
public class MongoTracingConfig {

    @Bean
    MongoClientSettingsBuilderCustomizer mongoTracing(ObservationRegistry registry) {
        return builder -> builder
                .contextProvider(ContextProviderFactory.create(registry))
                .addCommandListener(new MongoObservationCommandListener(registry));
    }
}
