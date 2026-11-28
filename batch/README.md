# Batch jobs

| Job | Entry point | Compose service |
|---|---|---|
| Bronze trips (BAT-04/05) | `batch/jobs/trips_bronze.py` | `spark-batch` |
| Silver trips (BAT-07..12) | `batch/jobs/trips_silver.py` (not implemented yet) | `spark-batch-silver` |

Staging, manifest and download behavior: `ingestion/trip_history/README.md`.

## `bronze.citibike_trips`

Spark `lakehouse.bronze.citibike_trips`, Trino `iceberg.bronze.citibike_trips`,
files under `s3://warehouse/bronze/citibike_trips/`. Iceberg format v2,
partitioned by identity `source_month`. One row per logical CSV record of the
staged month; no dedup (that is Silver, BAT-08).

| Column | Type | Content |
|---|---|---|
| 13 source fields (`ride_id` … `member_casual`, `docs/contracts.md` 1.1) | `string` | Source text verbatim: timestamps are not parsed, IDs keep leading zeros, quoted commas/quotes/newlines are kept. An empty source value is `NULL` |
| `source_month` | `string` | `YYYY-MM` of the manifest |
| `source_file` | `string` | Staged CSV file name (`csv_members[].source_file`); the ZIP path is `member_name` in the manifest |
| `ingested_at` | `string` | ISO-8601 UTC start of the Bronze run |

Each replacement commit's snapshot summary records `citibike.source-month`,
`citibike.archive-sha256` and `citibike.staging-generation`, which link the
month's rows to the archive and staged objects they came from.

## Run

```bash
docker compose --profile tools run --rm \
  -e TRIP_START_MONTH=2026-01 -e TRIP_END_MONTH=2026-10 spark-batch
```

Options: `--start-month`, `--end-month`, `--catalog`, `--table`, `--raw-root`
(default `s3a://$RAW_BUCKET`).

## Behavior per month

1. Reads `trip_history/nyc/year=YYYY/month=MM/manifest.json`; requires
   `manifest_version` 2, `status` `ready`, the supported CSV dialect, the
   13-field header for every member and at least one record. Otherwise the
   month fails.
2. Checks that each staged CSV the manifest lists exists with its recorded size.
3. Reads exactly those files (no wildcard; leftovers in the prefix are never
   read) with the explicit 13-field string schema, `header`, `enforceSchema=false`
   (each file's header is compared with the schema by name), `multiLine`,
   `quote`/`escape` `"`, `FAILFAST`, CSV column pruning disabled.
4. Counts records per file and requires the manifest's `row_count` for each.
5. Checks the table has the 16 string columns and a single identity
   `source_month` partition spec, then replaces the month with **one** Iceberg
   commit: `writeTo(...).overwrite(source_month = '<ym>')` (Iceberg validates
   that every new row matches the filter).
6. Checks the committed row count.

A failure in steps 1–5 (missing or unready manifest, missing/changed staged
object, header or record error, count mismatch, task failure during the write)
leaves the month's previous snapshot current; nothing is written for a month
that has no manifest. Other months' data files are never rewritten. Each month
is independent; the job exits 1 if any failed. Rerunning a month with an
unchanged manifest replaces it with identical source rows (only `ingested_at`
changes), so reruns do not duplicate.

Assumptions: one writer per table; the downloader does not restage a month
while Bronze reads it (see `ingestion/trip_history/README.md`). Readers see the
old or the new month, never an empty intermediate state. Snapshots are not
expired by this job.

## Silver handoff: source record position (F11, BAT-09)

The BAT-09 conflict audit (`docs/contracts.md` 1.1) has `row_number` = position
of the record in its source file. Bronze does **not** store it: Spark's CSV
reader has no record index, and neither `monotonically_increasing_id()` nor
Iceberg's file position (`_pos`) is the position in the CSV.

What Bronze provides to locate a record: `source_month` + `source_file`, the
snapshot property `citibike.archive-sha256`, and the month's manifest, which
names the immutable staged object (`staged_key`, `sha256`) and the raw ZIP.

Proposal, pending confirmation by the Batch (Khang) and Data Modeling (Kien)
owners:

- **A (recommended, no Bronze change).** BAT-09 computes `row_number` only for
  the conflicting `ride_id`s: for each `(source_month, source_file)` involved,
  stream the staged CSV listed in the ready manifest with the manifest dialect
  (`csv.reader`) and number the logical records after the header from 1 (the
  same count the manifest validates). Precondition, checked by the audit job:
  the Bronze snapshot's `citibike.archive-sha256` equals the manifest
  `sha256`; otherwise rerun Bronze first. Conflicts are expected to be rare, so
  this reads a few files, not the month.
- **B (contract change).** Add `source_row_number` to Bronze. Needs a
  sequential per-file pass (for example a Python reader per file in
  `mapPartitions`), a 17th column in the contract and table, and a slower Bronze
  load. Choose this only if Silver needs the position for every row.
