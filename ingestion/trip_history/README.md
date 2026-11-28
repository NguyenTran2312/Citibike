# Trip History: download, raw staging and Bronze (BAT-01..06)

`downloader.py` stages NYC Citi Bike monthly archives into MinIO; `manifest.py`
verifies each archive and builds its manifest; `batch/jobs/trips_bronze.py`
loads a verified month into `lakehouse.bronze.citibike_trips`. See
`batch/README.md` for the Bronze table and `docs/contracts.md` 2.2 for the
storage contract.

## Quickstart

```bash
docker compose up -d minio minio-init iceberg-rest catalog-init spark-master spark-worker
docker compose --profile tools run --rm trip-downloader            # TRIP_START_MONTH..TRIP_END_MONTH, default 2026-01..2026-10
docker compose --profile tools run --rm \
  -e TRIP_START_MONTH=2026-01 -e TRIP_END_MONTH=2026-01 spark-batch
```

Both commands exit 1 if any requested month failed, after processing the
others. The unit tests need only `infra/python/requirements.txt`; the Spark
tests run in the `apache/spark:3.5.6` image (see `tests/README.md`). A local
PySpark, if used, must be 3.5.6 like the Compose runtime.

## Where outputs are stored

| Layer | Location | Notes |
|---|---|---|
| Raw archive | `s3://raw/trip_history/nyc/year=YYYY/month=MM/<YYYYMM>-citibike-tripdata.zip` | Uploaded only after full verification |
| Manifest | `s3://raw/trip_history/nyc/year=YYYY/month=MM/manifest.json` | Written last; the only readiness signal |
| Staged CSVs | `s3://raw/trip_history/staging/YYYY-MM/<generation>/<file>.csv` | `<generation>` = first 16 hex of the archive SHA-256; exact ZIP member bytes |
| Bronze | `lakehouse.bronze.citibike_trips` (Trino `iceberg.bronze.citibike_trips`), files under `s3://warehouse/bronze/citibike_trips/` | Partition `source_month` |

## Supported input

- Archive: the exact NYC name `<YYYYMM>-citibike-tripdata.zip` (or `.csv.zip`).
  `JC-*` (Jersey City) archives are never used; a month without an NYC archive
  is a failure, not a warning.
- Trip CSVs: ZIP members ending in `.csv`, at any depth, except anything under a
  `__MACOSX/` component and hidden/AppleDouble files (`.*`, `._*`). Other members
  are not staged but are still CRC-checked. Staged under their file name, which
  must match `[A-Za-z0-9][A-Za-z0-9._-]*\.csv` and be unique in the archive
  (case-insensitive); two members with the same file name reject the archive.
- CSV dialect: RFC 4180, UTF-8 without BOM, `,` separator, `"` quoting, quotes
  escaped by doubling; quoted fields may contain commas and newlines. Blank
  lines are ignored. The header must be exactly the 13 source fields, in order
  (`docs/contracts.md` 1.1). Every record must have 13 fields.
- At least one trip record per month.

Anything else is rejected before upload with `ArchiveValidationError`
(deterministic, not retried). The manifest's `row_count` is the number of
logical CSV records (`csv.reader`), not physical lines; `multiline_records`
counts records with a newline inside a quoted field. Bronze parses with the
same dialect and requires the same per-file counts.

## Manifest (version 2)

`month`, `source_url`, `archive_name`, `raw_key`, `size_bytes`, `sha256`,
`raw_object_etag`, `source_etag`/`source_size`/`source_last_modified` (from the
bucket listing), `zip_members` (all members), `generation`, `staging_prefix`,
`total_records`, `csv_dialect`, `status`, `error_message`, `downloaded_at`, and
per CSV: `member_name` (path in the ZIP), `source_file`, `staged_key`,
`size_bytes`, `sha256`, `zip_crc32`, `headers`, `row_count`,
`multiline_records`, `object_etag`.

`status` is `ready` (every listed object uploaded and checked) or `staging`
(objects of this manifest's generation are being rewritten). Bronze accepts
only `ready` version-2 manifests. A PR #41 manifest (no version, status
`staged`) is rebuilt by the next downloader run.

## Publication protocol, reuse and refresh

For each month the downloader:

1. **Reuses** a ready manifest when the bucket listing still shows the same
   ETag and size for the archive and every stored object (raw ZIP and each
   staged CSV) has the size and upload ETag recorded in the manifest. Nothing
   is downloaded or written.
2. Otherwise **downloads** to a temporary directory (retries below), checks the
   body against `Content-Length`, verifies the ZIP structure and every member's
   CRC, extracts the trip CSVs and validates them. Nothing is uploaded until
   this has passed, so a failed download or invalid archive leaves the stored
   month exactly as it was.
3. If the new archive is **byte-identical** to the ready month (same SHA-256)
   and the stored objects verify, only the source metadata in the manifest is
   updated.
4. Otherwise uploads the CSVs under the archive's generation prefix, then the
   raw ZIP, checking each stored size, and **writes the ready manifest last**.
   A changed archive gets a new generation, so the current ready month stays
   intact and readable until its manifest is replaced. When the same generation
   has to be repaired (a staged object was deleted or replaced), the manifest is
   first rewritten with status `staging`, so Bronze refuses the month until the
   repair completes.
5. Deletes staged objects of the month that the new manifest does not list
   (previous generations, removed or renamed members, the PR #41 flat layout).

Interrupted runs: before step 4 nothing has changed; during step 4 the previous
ready manifest (if any) still lists intact objects of its own generation, or
the month is marked `staging` or has no manifest. Rerunning the downloader
completes the month. If a run stops after uploading a new raw ZIP but before
writing its manifest, the old manifest no longer matches the raw object's
ETag and the next run rebuilds the month.

Options (flag or environment):

| Option | Effect |
|---|---|
| `--refresh` / `TRIP_REFRESH=1` | Download every month again and compare SHA-256 with the ready manifest; restage only if it differs |
| `--verify-content` / `TRIP_VERIFY_CONTENT=1` | Read every stored object back and compare SHA-256 instead of trusting size + ETag (detects corruption that did not go through the S3 API) |
| `TRIP_HTTP_ATTEMPTS` (4), `TRIP_HTTP_BACKOFF_SECONDS` (5), `TRIP_HTTP_TIMEOUT_SECONDS` (300) | Retry policy below |
| `TRIP_LIST_URL`, `TRIP_BASE_URL` | Source bucket listing and archive base URL (tests point them at a fixture server) |

## Retries and failure behavior

- HTTP 408/425/429/500/502/503/504, connection errors, timeouts, truncated
  bodies and `Content-Length` mismatches are retried up to `TRIP_HTTP_ATTEMPTS`
  times in total per request, with exponential backoff
  (`TRIP_HTTP_BACKOFF_SECONDS` × 2ⁿ, capped at 60 s). This applies to the
  bucket listing (which follows `IsTruncated` pages) and to each archive.
- HTTP 404 and other client errors, invalid ZIPs, CRC failures and CSV/schema
  errors fail on the first attempt.
- MinIO calls use botocore standard-mode retries (5 attempts).
- A failed month is reported and the run continues with the next month; the
  process exits 1 if any month failed or the listing could not be read.
- Bronze exits 1 if any month failed; a failed month keeps its previous Bronze
  rows (see `batch/README.md`).

## Assumptions

- **Single writer.** One downloader per month at a time, and Bronze is not run
  for a month while the downloader is restaging it. Nothing enforces this; two
  concurrent downloaders, or Bronze reading while an old generation is being
  deleted (step 5), can fail and must then be rerun.
- Default reuse trusts the S3 API: an object replaced through S3 gets a new
  ETag and is detected; bytes changed on the MinIO disk without a new ETag are
  only detected with `--verify-content`.
- Bronze checks staged objects by existence, size and per-file record count, not
  by hash; generations are written once by the downloader and are not edited.
- The upstream archive is identified by listing ETag and size; an upstream
  change that keeps both is only seen with `--refresh`.
- The temporary directory needs room for one month's ZIP and extracted CSVs
  (`choose_temp_root` requires 10 GB free).
