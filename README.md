# metric-service

Metric ingestion (`DEVICE_GATEWAY` service accounts) into `metrics.raw.v1`, raw storage, and scoped history queries.

Storage is **MongoDB** (database `metric_db`):

* `metrics`: time-series collection (`timeField: measuredAt`, `metaField: meta{deviceId, metricName}`), created on startup, expires readings after `ingestion.retention` (default 30 days). `_id` = `metricId`; history queries collapse Kafka redeliveries by it.
* `device_projection`: device status and access model from `device.events`, technicians embedded, version-guarded upsert.

* Port: `8083` · OpenAPI: `http://localhost:8083/swagger-ui.html`
* Depends on released libraries `com.devicemon:event-contracts` and `com.devicemon:common` (GitHub Packages; for local work run `mvn install` in those repos, or `infra/scripts/build-all.sh`).
* Run the platform locally: see the `infra` repository.

```bash
mvn verify                      # unit + Testcontainers tests (Docker required)
mvn spring-boot:run             # needs MongoDB, Kafka, Keycloak from infra/docker-compose.yml
```
