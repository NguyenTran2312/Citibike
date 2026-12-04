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
   commit: `writeTo(...).overwrite(source_month = '<ym>')`; every new row has
   `source_month = '<ym>'`.
6. Checks the committed row count.

Failures are reported by where they happened relative to the commit
(`[<ym>] ...` log line, and the prefix of the failure text):

| Stage | When | What the log says about the month |
|---|---|---|
| `before-write` | Steps 1–4 or table setup failed (missing or not-ready manifest, missing/changed staged object, header or record error, count mismatch) | Nothing written; previous Bronze rows unchanged |
| `write-not-committed` | The overwrite raised and the table's current snapshot is the same as before it | Previous Bronze rows unchanged |
| `write-commit-unknown` | The overwrite raised and the current snapshot changed, or could not be read | Commit status unknown; inspect the snapshot history (Trino `iceberg.bronze."citibike_trips$snapshots"`) |
| `after-commit` | The overwrite returned, then the row-count check failed | Committed: the month holds the new rows; inspect the snapshot history |

Iceberg commits atomically, so readers see the old or the new month, never a
partial one; the stages only say which of the two is current. Other months'
data files are never rewritten. Each month is independent; the job exits 1 if
any failed. Rerunning a month with an
unchanged manifest replaces it with identical source rows (only `ingested_at`
changes), so reruns do not duplicate.

Assumptions: one writer per table (the snapshot comparison above relies on
it); the downloader does not restage a month while Bronze reads it (see
`ingestion/trip_history/README.md`). While the downloader replaces a month's
raw ZIP the manifest is `staging` and Bronze refuses the month, keeping its
committed rows. Bronze checks structure (manifest state, object size, header,
dialect, record counts), not object hashes; content verification is done by
the downloader. Snapshots are not expired by this job.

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

## Silver trips (BAT-07 .. BAT-11)

Job `batch/jobs/trips_silver.py` (service `spark-batch-silver`) đọc `lakehouse.bronze.citibike_trips` và ghi lại toàn bộ hai bảng sau mỗi lần chạy:

- `lakehouse.silver.trips`: một dòng cho mỗi `ride_id` có các bản ghi giống nhau.
- `lakehouse.silver.trips_conflict_audit`: mọi bản ghi của một `ride_id` có nội dung khác nhau, kèm `row_number`.

Chạy sau khi Bronze đã load các tháng cần thiết, và không chạy khi downloader đang staging cùng tháng.

```bash
docker compose --profile tools run --rm spark-batch-silver
```

### Module

| File | Việc |
|---|---|
| `batch/utils/trip_dedup.py` | Hash bản ghi, dedup, tách conflict (BAT-08, BAT-09) |
| `batch/utils/trip_times.py` | Giờ địa phương, trạng thái DST, UTC (BAT-10) |
| `batch/utils/trip_validation.py` | Cột `trip_validity` (BAT-11) |
| `batch/utils/csv_locator.py` | Đếm bản ghi trong CSV staging bằng cùng cách với `validate_csv` |
| `batch/utils/row_numbers.py` | Ghép từng bản ghi conflict với số bản ghi trong CSV (phương án A) |

### Quy tắc

- Hai bản ghi có cùng nội dung (cùng `record_hash`) chỉ giữ một dòng, chọn theo `source_month, source_file`.
- `ride_id` có nội dung khác nhau không vào `silver.trips`; mọi bản ghi của chúng vào audit.
- `ride_id` rỗng hoặc NULL bị loại khỏi cả hai bảng và được đếm trong log.
- Chuỗi `NULL` trong station ID được giữ nguyên.
- `NULL` và chuỗi rỗng là hai giá trị khác nhau khi so sánh nội dung.
- Dòng có `trip_validity` khác `OK` vẫn được giữ trong `silver.trips`. Không dòng nào bị xóa.

### Row number (phương án A)

- `row_number` là số bản ghi logic trong CSV staging: đánh số từ 1 sau header, bỏ dòng trống. Không phải số dòng vật lý.
- Job tính toàn bộ `row_number` trước khi ghi bất kỳ bảng nào. Nếu một bản ghi conflict không khớp đúng một bản ghi trong CSV staging, job dừng với thông báo `FAILED before writing silver tables` và cả hai bảng giữ nguyên.
- Khớp theo `(source_file, ride_id, giá trị 13 cột)`. Bản ghi có giá trị giống hệt nhau được gán số theo thứ tự tăng dần.
- Nếu tháng đã được staging lại sau khi Bronze load, nội dung CSV có thể khác Bronze. Khi đó job báo lỗi và cần chạy lại Bronze cho tháng đó.

### Giới hạn đã biết

- Chỉ các file CSV có conflict được đọc toàn bộ vào driver (`wholeTextFiles`). Với một tháng có nhiều conflict, cần kiểm tra bộ nhớ driver.
- Hai bảng được ghi bằng hai commit Iceberg riêng, nên không atomic giữa `silver.trips` và audit. Nếu job lỗi giữa hai commit, cần chạy lại toàn bộ job.
- Chưa có kiểm tra `ended_at < started_at` nào ngoài cờ `trip_validity`, và chưa có kiểm tra BAT-11 đầy đủ theo contract.
