# Citi Bike — Batch & Near-Real-Time Data Lakehouse

A four-member data engineering project that combines NYC Citi Bike trip history and live station feeds into a reproducible lakehouse. The system supports historical demand analysis and near-real-time station monitoring, with a focus on data quality, replay safety and recoverability.

**Current status (22 December 2026):** Batch ingestion, Bronze/Silver trip processing, GBFS ingestion, streaming history, latest-state serving and recovery tests are implemented on `main`. A manual Airflow DAG for the monthly Batch pipeline is implemented and tested on isolated stacks; it is not enabled on the default stack yet. Gold analytics models, Grafana dashboards and the remaining Airflow DAGs are still integration milestones.

## Problem and scope

Bike-share operators need two distinct views of their network:

- **Historical demand:** When and where do trips start and end? Which stations experience the highest demand?
- **Current station state:** How many bikes and docks are available? Which stations are empty, unavailable or reporting stale information?

Historical trips are monthly archives, not real-time trip events. Station observations are a separate continuously collected feed. The project handles the two sources independently while providing a shared storage and query layer.

| Source | Project scope | Ingestion |
| --- | --- | --- |
| NYC Citi Bike Trip History | Jan–Oct 2026 ZIP/CSV archives, 13 source fields | Batch |
| GBFS 2.3 `station_status` | Bike/dock counts and operational flags | Poll every 60 seconds |
| GBFS 2.3 `station_information` | Station identity, location and capacity | Poll every 24 hours |

Jersey City trips, demand prediction with ML, fleet redistribution and bike-booking applications are outside the project scope.

## Architecture

```mermaid
flowchart LR
    A["Monthly trip ZIP / CSV"] --> B["Download, validate, manifest"]
    B --> C["MinIO raw / staged CSV"]
    C --> D["Spark Batch"]
    D --> E["Iceberg Bronze trips"]
    E --> F["Iceberg Silver trips + conflict audit"]
    G["GBFS status / information"] --> H["Python poller"]
    H --> C2["MinIO raw JSON"]
    H --> I["Kafka"]
    I --> J["Spark Structured Streaming"]
    J --> K["Iceberg Bronze observations"]
    K --> L["Iceberg Silver observations"]
    I --> M["Latest-state consumer"]
    M --> N["PostgreSQL state and alerts"]
    F --> O["Trino"]
    L --> O
    O -.-> P["Planned Gold / dbt analytics"]
    P -.-> Q["Planned Grafana dashboards"]
    N -.-> Q
    R["MinIO checkpoints"] --- J
```

Solid paths represent implemented data flows; dashed paths indicate pending analytics and visualization integration. Iceberg tables use a shared REST catalog and MinIO-backed storage. Airflow is available under an optional Compose profile with one manual Batch DAG, which currently runs only on isolated test stacks (see [AIR-02 operations](docs/air02-operations.md)).

See the original [project scope](docs/scope.md), [architecture diagram](docs/architechture.png) and [data/infrastructure contracts](docs/contracts.md).

## What is implemented

### Batch pipeline

- Download and validate all eligible CSV members in each NYC monthly ZIP; record checksums, source identity, headers, logical record counts and staging readiness in a versioned manifest.
- Load source records into `bronze.citibike_trips`, replacing a source month with one Iceberg commit so reruns do not accumulate duplicate rows.
- Transform a pinned Bronze snapshot into `silver.trips`; collapse identical records by ride ID and record conflicting observations in `silver.trips_conflict_audit` instead of silently choosing a value.
- Preserve source record provenance, handle New York local timestamps and DST explicitly, and retain validity flags for downstream filtering.

### Streaming and serving

- Poll GBFS feeds with bounded retries, strict Pydantic schemas, Kafka delivery checks and raw JSON archiving.
- Use Spark Structured Streaming for two Bronze and two Silver queries, with independent persistent checkpoints.
- Preserve Kafka occurrence lineage and invalid records in Bronze; validate and deduplicate Silver observations by `(station_id, poll_id)`.
- Maintain one latest observation per station in PostgreSQL using timestamp-aware UPSERTs; commit Kafka offsets only after the database transaction succeeds.
- Generate `LOW_BIKES`, `EMPTY`, `UNAVAILABLE` and `STALE` alerts. A separate stale sweep continues even when Kafka receives no new messages.

### Storage and system guarantees

| Layer | Main outputs |
| --- | --- |
| Raw | Original archives, staged CSVs, GBFS JSON, manifests |
| Bronze | `citibike_trips`, `gbfs_status`, `gbfs_station_information` |
| Silver | `trips`, `trips_conflict_audit`, `gbfs_status`, `gbfs_station_information` |
| Serving | PostgreSQL `station_status_latest`, `active_alerts` |
| Gold | Hourly demand aggregates and station-ID bridge (pending) |

The system distinguishes raw occurrences from deduplicated business observations. Replay safety is verified within the documented single-writer and retention assumptions; it is not a claim of global exactly-once delivery or cross-sink atomicity.

## Testing and engineering evidence

The project includes unit tests, Spark contract tests, real-stack integration tests and controlled failure injection. The following results are recorded in the repository's acceptance artifacts; they describe separate local test executions and should not be added together.

| Milestone | Recorded result | Evidence |
| --- | --- | --- |
| BAT-12: Silver trip data quality (10 Dec 2026) | 333 unittest cases passed, including Batch and Streaming regression suites; 49 end-to-end checks passed | [Acceptance summary](docs/evidence/bat12/2026-12-10/summary.json), [technical acceptance](docs/bat12-independent-acceptance.md) |
| STR-12: Streaming recovery (11 Dec 2026) | 205 unit tests and 2 real-stack acceptance methods passed | [Validation evidence](docs/evidence/str12/2026-12-11-remediation/README.md) |
| STR-12: Post-commit crash/replay | Four sink fault cases: checkpoint commit markers recovered and persisted row contents remained unchanged | [Recovery transition summary](docs/evidence/str12/2026-12-11-remediation/post-commit/transition-summary.json) |

The STR-12 tests also verify four-query downtime recovery, exact checkpoint/source boundaries, valid/invalid event accounting and sink contents. The acceptance run recovered 107 Bronze occurrences per feed into 103 unique valid Silver observations, with two valid duplicate and two invalid occurrences accounted for.

GitHub Actions defines [CI](.github/workflows/ci.yml), [integration tests](.github/workflows/integration.yml) and a [dedicated recovery workflow](.github/workflows/str12.yml). See [test instructions](tests/README.md) for the full reproducible commands and isolation requirements.

## Quick start

**Requirements:** Docker Engine or Docker Desktop with Compose v2, network access for dependency/image downloads and approximately 8 GB RAM for the default stack (12–16 GB with additional jobs/Airflow).

Run from the repository root using a Bash-compatible shell:

```bash
git clone https://github.com/NguyenTran2312/Citibike.git
cd Citibike
cp .env.example .env
# Edit .env to use local credentials; never commit it.
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
bash tests/smoke/infra_smoke.sh
```

### Run historical processing

Process one month first; extend the month range after confirming the output.

```bash
docker compose --profile tools run --rm \
  -e TRIP_START_MONTH=2026-01 -e TRIP_END_MONTH=2026-01 trip-downloader
docker compose --profile tools run --rm \
  -e TRIP_START_MONTH=2026-01 -e TRIP_END_MONTH=2026-01 spark-batch
docker compose --profile tools run --rm spark-batch-silver
```

### Run station streaming

```bash
docker compose --profile pipeline up -d --build gbfs-poller latest-state-consumer
docker compose --profile pipeline up -d spark-streaming
```

The default Spark trigger is five minutes; the poller and the PostgreSQL serving consumer operate separately. Inspect running services and checkpoints before restarting or replaying streaming jobs.

### Inspect outputs

```bash
docker compose exec trino trino --execute "SHOW TABLES FROM iceberg.silver"
docker compose exec postgres psql -U citibike -d citibike \
  -c "SELECT count(*) FROM station_status_latest;"
docker compose logs --tail 100 spark-streaming
```

Use the configured PostgreSQL username if changed in `.env`.

| Local service | URL |
| --- | --- |
| MinIO console | http://localhost:9001 |
| Spark UI | http://localhost:8081 |
| Trino UI | http://localhost:8080 |
| Grafana (provisioned datasources; dashboards pending) | http://localhost:3000 |

See [infrastructure setup](infra/README.md) and [test guide](tests/README.md) for troubleshooting, optional profiles and integration tests. Use `docker compose down` to stop and remove containers while retaining named volumes; do not add `-v` unless you intend to delete stored data.

## Repository guide

| Path | Responsibility |
| --- | --- |
| [`ingestion/trip_history/`](ingestion/trip_history/) | Archive download, validation and manifest staging |
| [`ingestion/gbfs/`](ingestion/gbfs/) | GBFS polling, schema validation and Kafka producer |
| [`batch/`](batch/) | Spark Bronze/Silver trip processing and data quality |
| [`streaming/`](streaming/) | Spark Structured Streaming, history, deduplication and recovery |
| [`serving/`](serving/) | PostgreSQL latest-state, alerts and reconciliation |
| [`infra/`](infra/) | Docker Compose service configuration and initialization |
| [`tests/`](tests/) | Unit, smoke, Spark and integration tests |
| [`docs/`](docs/) | Scope, contracts, design decisions and acceptance evidence |

**Technology:** Python, Pydantic, Apache Kafka, Apache Spark / PySpark, Spark Structured Streaming, Apache Iceberg, MinIO, PostgreSQL, Trino, Docker Compose and GitHub Actions. Airflow runs the manual Batch DAG on isolated test stacks. dbt and Grafana are part of the planned analytics stack; their infrastructure setup does not imply completed application workflows.

## Project progress and next steps

| Workstream | Status |
| --- | --- |
| Local infrastructure and shared storage | Implemented |
| Batch raw staging, Bronze/Silver trips and quality checks | Implemented |
| GBFS ingestion and streaming Bronze/Silver | Implemented |
| Latest-state serving, alerts and streaming recovery validation | Implemented |
| dbt Gold models, station mapping and Grafana dashboards | Pending |
| Airflow manual monthly Batch DAG | Implemented; tested on isolated stacks, not enabled on the default stack |
| Airflow scheduled runs, maintenance and reconciliation DAGs | Pending |
| Complete integrated analytics delivery | Pending |

The current deployment is single-host development infrastructure (one Kafka broker and one Iceberg REST catalog). High availability, multi-host failover and production-scale throughput have not been demonstrated. Retention and single-writer constraints must be respected during recovery.

## Team and contribution

This is a four-member academic Big Data project. [Trần Khôi Nguyên](https://github.com/NguyenTran2312) is the team lead, responsible for defining project scope and architecture, developing the Spark streaming pipeline, coordinating Airflow orchestration work and reviewing teammates' code. Batch, ingestion, infrastructure, modeling and integration work are shared across the team; the test outcomes above represent project-level achievements.

**Data sources:** Citi Bike NYC public trip-history archives and [GBFS 2.3 discovery feed](https://gbfs.lyft.com/gbfs/2.3/bkn/gbfs.json). Refer to [project scope](docs/scope.md) for data boundaries and intended analytics.
