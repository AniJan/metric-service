package com.devicemon.metric.repository;

import static com.mongodb.client.model.Accumulators.first;
import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.gte;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Sorts.descending;

import com.devicemon.events.MetricReceivedEvent;
import com.devicemon.metric.config.IngestionProperties;
import com.mongodb.ErrorCategory;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.TimeSeriesGranularity;
import com.mongodb.client.model.TimeSeriesOptions;
import jakarta.annotation.PostConstruct;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.stereotype.Repository;

/**
 * Raw metric storage in a MongoDB <b>time-series collection</b>: documents are bucketed per
 * {@code meta} (device + metric name) and time, stored column-compressed, and expired
 * automatically after {@code ingestion.retention}.
 *
 * <p>Document: {@code {_id: metricId, measuredAt, meta: {deviceId, metricName}, value, receivedAt}}.
 *
 * <p>Idempotency: time-series collections do not enforce unique indexes, so a Kafka redelivery
 * can store a reading twice. {@code _id} is the event's {@code metricId}, and {@link #history}
 * collapses duplicates by it. Storage is at-least-once, reads are exactly-once.
 */
@Slf4j
@Repository
@RequiredArgsConstructor
public class MetricStore {

    static final String COLLECTION = "metrics";

    private final MongoTemplate mongo;
    private final IngestionProperties properties;

    /** Time-series collections must be created explicitly (an implicit insert makes a regular one). */
    @PostConstruct
    void createCollection() {
        if (!mongo.collectionExists(COLLECTION)) {
            try {
                mongo.getDb().createCollection(COLLECTION, new CreateCollectionOptions()
                        .timeSeriesOptions(new TimeSeriesOptions("measuredAt")
                                .metaField("meta")
                                .granularity(TimeSeriesGranularity.SECONDS))
                        .expireAfter(properties.retention().toSeconds(), TimeUnit.SECONDS));
                log.info("Created time-series collection '{}' (retention {})", COLLECTION, properties.retention());
            } catch (MongoCommandException e) {
                if (e.getErrorCode() != 48) { // NamespaceExists: another replica won the race
                    throw e;
                }
            }
        }
        collection().createIndex(
                Indexes.compoundIndex(Indexes.ascending("meta.deviceId", "meta.metricName"),
                        Indexes.descending("measuredAt")),
                new IndexOptions().name("device_metric_time"));
    }

    public void saveAll(List<MetricReceivedEvent> metrics) {
        if (metrics.isEmpty()) {
            return;
        }
        List<Document> docs = metrics.stream()
                .map(m -> new Document("_id", m.metricId())
                        .append("measuredAt", Date.from(m.measuredAt()))
                        .append("meta", new Document("deviceId", m.deviceId()).append("metricName", m.metricName()))
                        .append("value", m.value())
                        .append("receivedAt", Date.from(m.receivedAt())))
                .toList();
        try {
            // unordered: one bad document does not stop the rest of the batch
            collection().insertMany(docs, new InsertManyOptions().ordered(false));
        } catch (MongoBulkWriteException e) {
            boolean onlyDuplicates = e.getWriteErrors().stream()
                    .allMatch(err -> ErrorCategory.fromErrorCode(err.getCode()) == ErrorCategory.DUPLICATE_KEY);
            if (!onlyDuplicates) {
                throw e; // DefaultErrorHandler retries the batch, then parks it on the DLT
            }
        }
    }

    public List<MetricPoint> history(UUID deviceId, String metricName, Instant from, Instant to, int limit) {
        List<Bson> filters = new ArrayList<>(List.of(
                eq("meta.deviceId", deviceId),
                gte("measuredAt", Date.from(from)),
                lt("measuredAt", Date.from(to))));
        if (metricName != null) {
            filters.add(eq("meta.metricName", metricName));
        }
        List<Bson> pipeline = List.of(
                Aggregates.match(and(filters)),
                Aggregates.group("$_id",               // collapse redelivered duplicates
                        first("metricName", "$meta.metricName"),
                        first("value", "$value"),
                        first("measuredAt", "$measuredAt")),
                Aggregates.sort(descending("measuredAt")),
                Aggregates.limit(limit));
        List<MetricPoint> points = new ArrayList<>();
        collection().aggregate(pipeline).allowDiskUse(true).forEach(d -> points.add(new MetricPoint(
                d.getString("metricName"),
                d.get("value", Number.class).doubleValue(),
                d.getDate("measuredAt").toInstant())));
        return points;
    }

    private MongoCollection<Document> collection() {
        return mongo.getCollection(COLLECTION);
    }

    public record MetricPoint(String metricName, double value, Instant measuredAt) {
    }
}
