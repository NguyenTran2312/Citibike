# Trip History: download, raw staging and Bronze (BAT-01..06)

`downloader.py` stages NYC Citi Bike monthly archives into MinIO; `manifest.py`
verifies each archive and builds its manifest; `legacy.py` converts the files of
2013 to 2019; `batch/jobs/trips_bronze.py` loads a verified month into `lakehouse.bronze.citibike_trips`. See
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
| Staged CSVs | `s3://raw/trip_history/staging/YYYY-MM/<generation>/<file>.csv` | `<generation>` = first 16 hex of the archive SHA-256; exact ZIP member bytes (2013 to 2019: converted, see below) |
| Bronze | `lakehouse.bronze.citibike_trips` (Trino `iceberg.bronze.citibike_trips`), files under `s3://warehouse/bronze/citibike_trips/` | Partition `source_month` |

## Supported input

- Archive: the exact NYC name `<YYYYMM>-citibike-tripdata.zip` (or `.csv.zip`).
  `JC-*` (Jersey City) archives are never used; a month without an NYC archive
  is a failure, not a warning.
- Yearly archives: 2020 to 2023 are published as `<YYYY>-citibike-tripdata.zip`
  holding one `<YYYYMM>-citibike-tripdata.zip` per month. When a month has no
  archive of its own, the year is downloaded once per run and the month's ZIP is
  taken out of it, then verified, stored and staged like any other month. The
  manifest's `archive_name`, `size_bytes` and `sha256` describe the month's ZIP;
  `source_url`, `source_etag` and `source_size` describe the yearly archive.
- 2013 to 2019 are yearly archives of CSVs with 15 older columns; see
  "2013 to 2019" below.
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

## 2013 to 2019

These files have no `ride_id` or `rideable_type`. `legacy.py` rewrites each CSV
with the 13 contract fields for staging, one record per original record, so
Bronze and Silver read these months like any other. The month's raw ZIP is built
from the yearly archive and holds the original CSVs unchanged, including the
columns that are not staged (`tripduration`, `bikeid`, `birth year`, `gender`).

| Staged field | From |
|---|---|
| `ride_id` | **Generated, not a Citi Bike ID:** `legacy-` + first 32 hex of the SHA-256 of all 15 original values (after the clean-up below), joined with `0x1F` |
| `rideable_type` | Empty (Bronze `NULL`): not in the source |
| `started_at`, `ended_at` | `starttime`, `stoptime`; `9/1/2014 0:05` is rewritten as `2014-09-01 00:05:00`, which Silver can parse. Other text is kept |
| Station names, IDs, coordinates | Same values; IDs written as `3162.0` become `3162` |
| `member_casual` | `usertype`: `Subscriber` → `member`, `Customer` → `casual`; other text is kept |

`NULL` and `\N` become empty. The generated ID is the same on every run. An exact
repeat of a record gets the same ID, so Silver keeps one of them. Any difference,
such as the bike number, gives another ID. To find these trips, use
`ride_id LIKE 'legacy-%'`.

2013 and 2018 hold every month twice: as a whole file
(`<YYYYMM>-citibike-tripdata.csv`) and as numbered parts with the same trips.
Only the whole file is used when there is one.

Some months of 2015 give times to the minute only, so seconds are `00` there.

The conversion is not part of the archive's SHA-256: after changing `legacy.py`,
delete the manifests of the affected months so that they are staged again.

## Manifest (version 2)

`month`, `source_url`, `archive_name`, `raw_key`, `size_bytes`, `sha256`,
`raw_object_etag`, `source_etag`/`source_size`/`source_last_modified` (from the
bucket listing), `zip_members` (all members), `generation`, `staging_prefix`,
`total_records`, `csv_dialect`, `status`, `error_message`, `downloaded_at`, and
per CSV: `member_name` (path in the ZIP), `source_file`, `staged_key`,
`size_bytes`, `sha256`, `zip_crc32`, `headers`, `row_count`,
`multiline_records`, `object_etag`, `source_headers` (original header of a
converted 2013 to 2019 CSV, otherwise `null`; `size_bytes`, `sha256` and
`headers` describe the converted file, `zip_crc32` the original).

`status` is `ready` (every listed object uploaded and checked) or `staging`
(readiness withdrawn: objects the manifest lists are about to be, or are being,
overwritten; `error_message` says why). Bronze accepts only `ready` version-2
manifests. A PR #41 manifest (no version, status
`staged`) is rebuilt by the next downloader run.

## Publication protocol, reuse and refresh

For each month the downloader:

1. **Reuses** a ready manifest when the bucket listing still shows the same
   ETag and size for the archive and every stored object (raw ZIP and each
   staged CSV) has the size and upload ETag recorded in the manifest. Nothing
   is downloaded or written.
2. Otherwise **downloads** to a temporary directory (retries below), checks the
   body against `Content-Length` and the size in the bucket listing, verifies the ZIP structure and every member's
   CRC, extracts the trip CSVs and validates them. Nothing is uploaded until
   this has passed, so a failed download or invalid archive leaves the stored
   month exactly as it was.
3. If the new archive is **byte-identical** to the ready month (same SHA-256)
   and the stored objects verify, only the source metadata in the manifest is
   updated.
4. Otherwise publishes in this order, checking each stored size:
   1. uploads the CSVs under the archive's generation prefix. A changed archive
      gets a new generation, so the current ready month stays ready and its
      listed objects untouched while this happens;
   2. **withdraws readiness**: rewrites the current ready manifest with status
      `staging`, immediately before any object it lists is overwritten. For a
      changed archive that object is the raw ZIP, whose key is fixed; for a
      same-generation repair (a staged object was deleted or replaced) it is
      done before the CSVs are rewritten. If this write fails, nothing is
      overwritten and the old month stays ready;
   3. uploads the raw ZIP to its fixed key;
   4. **writes the new ready manifest last**.
5. Deletes staged objects of the month that the new manifest does not list
   (previous generations, removed or renamed members, the PR #41 flat layout).

Interrupted runs: before step 4.2 the previous ready manifest (if any) is
unchanged and every object it lists is intact. From step 4.2 until 4.4 succeeds
the month is `staging`: Bronze refuses it and keeps the Bronze rows already
committed for it. A ready manifest therefore never lists a raw ZIP or CSV whose
bytes differ from it, for interruptions at any of these steps (single writer).
Rerunning the downloader downloads the archive again and completes the month
(a withdrawn manifest is never reused). Bronze can load the month again once
the new manifest is ready.

**No raw history.** The raw ZIP key is fixed: once step 4.3 has run, the
previous archive version is gone (only its metadata remains in the withdrawn
manifest). Old staged generations are deleted in step 5. Keeping old raw
versions would need versioned raw keys and is not part of this milestone.

Options (flag or environment):

| Option | Effect |
|---|---|
| `--refresh` / `TRIP_REFRESH=1` | Download every month again and compare SHA-256 with the ready manifest; restage only if it differs |
| `--verify-content` / `TRIP_VERIFY_CONTENT=1` | Read every stored object back and compare SHA-256 instead of trusting size + ETag (detects corruption that did not go through the S3 API) |
| `TRIP_HTTP_ATTEMPTS` (4), `TRIP_HTTP_BACKOFF_SECONDS` (5), `TRIP_HTTP_TIMEOUT_SECONDS` (300) | Retry policy below |
| `TRIP_LIST_URL`, `TRIP_BASE_URL` | Source bucket listing and archive base URL (tests point them at a fixture server) |

## Retries and failure behavior

- HTTP 408/425/429/500/502/503/504, connection errors, timeouts, truncated
  bodies and size mismatches (`Content-Length` or bucket listing) are retried up to `TRIP_HTTP_ATTEMPTS`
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
  only detected with `--verify-content`. `--refresh` alone does not change that:
  it re-downloads the source, but when the source is unchanged it checks the
  stored objects with the same size + ETag policy unless `--verify-content` is
  also given.
- Bronze validates **structure**, not content identity: manifest state, object
  existence and size, header, dialect and per-file record count. It does not
  hash objects or compare ETags, so a same-size, same-header, same-count value
  change made directly to a staged CSV is loaded. Content verification is the
  downloader's job: run it (with `--verify-content` if on-disk corruption is a
  concern) before Bronze. Generations are written once by the downloader and are
  not edited.
- The upstream archive is identified by listing ETag and size; an upstream
  change that keeps both is only seen with `--refresh`.
- The temporary directory needs room for one month's ZIP and extracted CSVs
  (`choose_temp_root` requires 10 GB free). It is chosen only when a month has
  to be downloaded; reused months need no temporary space, and without enough
  space only the months that need a download fail.
- A month is the month of the archive, not of each trip: an archive also holds
  some trips that started outside it (266 of 1,816,391 in 2026-01). Use
  `started_at`, not `source_month`, for the start month.
