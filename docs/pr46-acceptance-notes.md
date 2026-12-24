# PR #46 — Active Alerts acceptance preparation

PR: [#46](https://github.com/NguyenTran2312/Citibike/pull/46). Issue: [#39](https://github.com/NguyenTran2312/Citibike/issues/39).

## Technical disposition

The Technical Lead accepted the independent verification: **P2 RESOLVED**, no new
correctness findings, and GO to commit and integrate the reviewed remediation.
Technical remediation is closed. Final merge still requires explicit authorization.

The reviewed baseline is `cd26b93472fe789b5ebdf1f244212916fba8ed82`.
The independent identity manifest SHA-256 is
`52dce79218f1420aa67f92ecde27c60c1d48a7952072a23797aeb706e10f9466`.
All twelve reviewed files were verified by byte count and SHA-256 before staging;
the original identity evidence and machine-specific work logs are preserved outside
the repository. Git normalizes checkout line endings when recording file content.

The committed worker, tests and CI coverage retain the independently reviewed
implementation. Integration brings in current main, including accepted PR #45,
without changing Batch/Spark/dbt/Airflow business logic. Owner-policy updates are
documentation only.

## Owner decisions

On 2026-12-10 the Project Owner confirmed agreement from the relevant owners for
**A1–A6: ACCEPTED**. The authoritative table is in `docs/contracts.md`, section 1.7:

- A1: any false operational flag opens UNAVAILABLE.
- A2: PostgreSQL current time minus `last_reported` must strictly exceed the
  configured threshold, normally 180 seconds; exactly 180 seconds is not stale.
- A3: NULL does not open STALE and is not evidence of freshness. Valid messages
  still require non-null integer `last_reported`.
- A4: future source timestamps do not open STALE until their age exceeds the
  threshold. Source-clock skew can suppress the alert; no skew correction is added.
- A5: stock-alert timestamps use `collected_at`; STALE timestamps use sweep time.
- A6: equal `collected_at` observations preserve the stored observation.

`docs/scope.md` now uses the same PostgreSQL-time formula. These decisions document
the verified behavior; no policy implementation was changed to record acceptance.

## Accepted verification evidence

Standard runtime: Python 3.11.18, PostgreSQL 16.6, psycopg 3.2.6,
confluent-kafka 2.16.1 / librdkafka 2.16.0, and pinned project dependencies.

| Evidence | Result |
|---|---|
| Complete Python unit suite | 182 passed, no skips |
| PostgreSQL/Kafka integration suite | 10 passed, no skips |
| Real librdkafka synchronous commit failure through TCP blackhole | 45.014-second block from t=29.037 to t=74.051; successful sweeps at t=0.022, 30.016, 60.014 |
| Scripted slow successful commit with real clock/PostgreSQL | Passed; sweeps continued at approximately 0, 30, 60 seconds |
| Real Kafka idle period and fresh delivery | Passed; STALE opened while idle and closed on a subsequent sweep after fresh delivery |
| Forced PostgreSQL transaction orderings | Both passed, including lock-wait recheck of a fresh committed row |
| Reconnect, fatal worker and graceful shutdown probes | Passed |

The original single-thread implementation delayed its next sweep to t=74 when a
45-second successful commit began at t=29. The new worker owns its own PostgreSQL
session and clock, retaining explicit sweep transactions, ordered row locking and
READ COMMITTED snapshots. Status/stock changes remain atomic; PostgreSQL commits
before synchronous Kafka offset commit. Replay and `opened_at` behavior are preserved.

## CI and limits

`ci.yml` discovers the new worker and stock-alert unit regressions.
`active-alerts.yml` runs on pull requests with isolated PostgreSQL 16.6 and Kafka
3.9.1 service containers, the integration suite and both default-cadence wall-clock
scripts. Hosted results for the exact integration head are recorded in the PR.

The TCP blackhole probe uses real Kafka client timeout behavior and real PostgreSQL,
with record delivery scripted at t=29. The slow successful commit is scripted.
The idle/fresh-delivery scenario uses actual Kafka delivery and offset commit.
These are separate evidence classes; full broker-outage E2E testing is not claimed.

PostgreSQL outages, prolonged lock contention, host suspension or forced termination
can prevent timely successful evaluation. Sweep failures are logged and retried;
fatal-worker errors are logged immediately, with main-thread propagation after its
current Kafka call returns. Existing nightly Streaming incidents remain separate.
