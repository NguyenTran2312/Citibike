# Station mapping — MOD-02 / PR #63

D1–D4 are ACCEPTED by Project Owner confirmation on 2026-12-28;
[decision record](pr63-owner-decisions.md). Technical acceptance still requires
verification of the candidate and the F1 fix; source merge is not a data migration.

## Current bridge (D2)

Match Trip station IDs to GBFS station_information.short_name as text after trim.
Never cast IDs to numbers: 5000.1 differs from 5000.10. Blank short_name is NULL.
Do not infer identity from coordinates or names.

Keep MATCHED, UNMATCHED_TRIP, UNMATCHED_GBFS and AMBIGUOUS rows. A duplicate
short_name never arbitrarily resolves. Every distinct non-null Trip station ID
has one bridge row; join trips on raw trip_station_id so a join cannot multiply
trips. NULL trip IDs stay in Silver/Gold, not in the bridge.

Current labels projected onto January–October 2026 are not a verified historical
mapping as of those trips. Observed history starts with recording, not earlier.

## Complete-poll boundary — F1

No station-count ratio or waiting period proves completeness. Before dbt writes,
`python -m models.station_mapping`:

1. Pins the main Iceberg snapshot of silver.gbfs_station_information.
2. Chooses the latest poll in that immutable snapshot.
3. Reads its exact existing raw envelope from MinIO:
   gbfs/station_information/date=YYYY-MM-DD/<poll_id>/raw.json.
4. Checks raw poll ID and timezone-aware collected_at; requires a nonempty,
   unique station inventory. Checks exact station-ID set equality, uniqueness,
   count and collected_at against the pinned Silver poll.
5. Invokes dbt in-process with the internally generated proof and snapshot ID.

A missing raw archive, partial poll, mismatched identity, duplicate ID or unknown
snapshot refuses with MAPPING_REFUSED and non-zero exit **before publication**.
There is no fallback to an older poll, a percentage, or an empty station list.
After streaming has delivered the remainder, rerun. A real population decrease
is allowed when the new poll exactly matches its own raw inventory.

The current model reads only the proven snapshot/poll and rechecks its inventory
in a pre-hook. The snapshot pre-hook also verifies the current table is exactly
that projection before any invalidation. A direct dbt snapshot/run without proof
refuses. Proof variables are internal trusted-wrapper input, not a user-supplied
override or cryptographic attestation: do not forge/edit/reuse them manually.
Use the guarded command, one dbt writer at a time; arbitrary manual SQL or altered
project code is outside this operating boundary.

Raw archive is trusted source evidence already produced by the GBFS poller.
MinIO archive failure can block this analytics job while live serving continues.
No change to ingestion, Kafka or Spark contracts is required. Snapshot expiry
causes refusal; rerun to obtain a new bound proof. The 20,000-station / 32 MiB raw
limits bound this local feed check, not historical Trip processing.

## Observed history, not as-of mapping (D3)

station_mapping_snapshot records observed short_name changes and removals.
Changes open at collected_at; removals close at dbt run time. Return observations
can overlap a previous closed interval; overlap remains WARN, while multiple
open rows or non-positive closed intervals fail. This is an accepted observed-log
limitation, not an as-of guarantee. Do not join this log to historical trips as
though exactly one version must match every instant.

A partial poll must never manufacture a removal/return cycle. D3 does not waive
the F1 boundary. Genuine removal/return remains supported.

## Coverage (D4)

The 95% match-rate threshold is WARN-only and provisional. Denominator: START/END
endpoints with a station ID; publish numerator/denominator and observed period.
Keep unmatched and ambiguous. The author's January measurement was 96.5%
(3,494,591 / 3,622,649 present-ID endpoints against 25 December GBFS); it is not
independent full-workload acceptance and does not validate historical identity.

## Gold metric meaning (D1)

station_hourly_metrics grain is station x New York local date x hour x direction.
Count a START or END only for trip validity OK/UNCERTAIN and that endpoint's
timezone status OK. ENDED_BEFORE_STARTED/UNPARSABLE trips are excluded entirely;
AMBIGUOUS/NONEXISTENT endpoints are excluded. NULL station is a retained group.
trip_count is eligible endpoint count; never sum START+END as total trips.

## Run

Prerequisites: existing infrastructure ready; raw archival enabled; Batch Silver
exit 0 AND publication COMPLETE exit 0; no overlapping Silver/dbt writer.
This command does not schedule Airflow or replace its Silver publication gate.

```bash
docker compose --profile tools run --rm --no-deps -w /app --entrypoint python dbt \
  -m models.station_mapping build --profiles-dir /app/profiles \
  --select +station_id_bridge_current +station_mapping_snapshot \
  --indirect-selection cautious

# Gold only (no GBFS snapshot invalidation)
docker compose --profile tools run --rm --no-deps dbt run --select station_hourly_metrics

# Isolated fixtures: creates/removes only owned mod02_itest_* schemas and raw buckets.
docker compose --profile tools run --rm --no-deps -w /app \
  -v "$PWD/tests:/app/tests:ro" --entrypoint python dbt \
  -m unittest tests.data_quality.test_station_mapping -v
```

dbt needs the configured read access to raw MinIO (same Compose S3 environment)
and Trino. Targets still follow the dbt profile. Tests need a disposable backend;
do not point acceptance fixtures at production. They also support
PR63_EVIDENCE_DIR to retain per-invocation manifest/run_results/logs.

Do not bypass the wrapper with manually supplied station_information_poll_proof.
Do not run unguarded snapshot commands or downstream after a refusal. Stop on
non-zero exit; resolve raw delivery/ingestion and rerun the guarded command.
