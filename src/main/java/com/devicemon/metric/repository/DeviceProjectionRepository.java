package com.devicemon.metric.repository;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Filters.or;
import static com.mongodb.client.model.Projections.include;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.set;

import com.devicemon.common.security.CurrentUser;
import com.devicemon.common.security.Roles;
import com.devicemon.common.web.NotFoundException;
import com.mongodb.ErrorCategory;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.UpdateOptions;
import jakarta.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.stereotype.Repository;

/**
 * Local read model of devices (status + access model) fed from device.events, stored in MongoDB.
 * The MongoDB counterpart of common's JDBC {@code DeviceProjectionStore}.
 *
 * <p>Document: {@code {_id: deviceId, status, customerOrgId, technicianIds: [..], version}}.
 * Technicians are embedded, so a snapshot is applied in one atomic single-document write and
 * needs no transaction (the SQL version needs two tables and one).
 */
@Repository
@RequiredArgsConstructor
public class DeviceProjectionRepository {

    static final String COLLECTION = "device_projection";

    private final MongoTemplate mongo;

    @PostConstruct
    void createIndexes() {
        collection().createIndex(Indexes.ascending("customerOrgId"));
        collection().createIndex(Indexes.ascending("technicianIds")); // multikey
    }

    /**
     * Version-guarded upsert. The filter matches only an older version; if a same-or-newer
     * document exists, the upsert tries to insert a duplicate _id and fails, meaning "stale".
     *
     * @return false for stale or duplicate events
     */
    public boolean apply(UUID deviceId, String status, UUID customerOrgId, Set<UUID> technicianIds, long version) {
        try {
            var result = collection().updateOne(
                    and(eq("_id", deviceId), lt("version", version)),
                    combine(set("status", status),
                            set("customerOrgId", customerOrgId),
                            set("technicianIds", List.copyOf(technicianIds)),
                            set("version", version)),
                    new UpdateOptions().upsert(true));
            return result.getModifiedCount() > 0 || result.getUpsertedId() != null;
        } catch (MongoWriteException e) {
            if (e.getError().getCategory() == ErrorCategory.DUPLICATE_KEY) {
                return false;
            }
            throw e;
        }
    }

    public Map<UUID, String> findStatuses(Collection<UUID> deviceIds) {
        Map<UUID, String> result = new HashMap<>();
        if (!deviceIds.isEmpty()) {
            collection().find(in("_id", deviceIds)).projection(include("status"))
                    .forEach(d -> result.put(d.get("_id", UUID.class), d.getString("status")));
        }
        return result;
    }

    /** Same rule as DeviceAccessSql: a CUSTOMER through his organization, anyone through assignment. */
    public boolean canAccess(CurrentUser user, UUID deviceId) {
        if (user.isAdmin()) {
            return true;
        }
        List<Bson> grants = new ArrayList<>();
        if (user.hasRole(Roles.CUSTOMER) && user.customerOrgId() != null) {
            grants.add(eq("customerOrgId", user.customerOrgId()));
        }
        grants.add(eq("technicianIds", user.id()));
        return collection().countDocuments(and(eq("_id", deviceId), or(grants))) > 0;
    }

    /** 404, not 403: do not reveal that a device id exists to someone who has no access to it. */
    public void checkAccess(CurrentUser user, UUID deviceId) {
        if (!canAccess(user, deviceId)) {
            throw new NotFoundException("Device", deviceId);
        }
    }

    private MongoCollection<Document> collection() {
        return mongo.getCollection(COLLECTION);
    }
}
