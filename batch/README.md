# Batch jobs

| Job | Entry point | Compose service |
|---|---|---|
| Bronze trips (BAT-04/05) | `batch/jobs/trips_bronze.py` | `spark-batch` |
| Silver trips (BAT-07..12) | `batch/jobs/trips_silver.py` | `spark-batch-silver` |

Staging, manifest and download behavior: `ingestion/trip_history/README.md`.

## `bronze.citibike_trips`

Spark `lakehouse.bronze.citibike_trips`, Trino `iceberg.bronze.citibike_trips`,
files under `s3://warehouse/bronze/citibike_trips/`. Iceberg format v2,
partitioned by identity `source_month`. One row per logical CSV record of the
staged month; no dedup (that is Silver, BAT-08).

| Column | Type | Content |
|---|---|---|
| 13 source fields (`ride_id` … `member_casual`, `docs/contracts.md` 1.1) | `string` | Source text verbatim: timestamps are not parsed, IDs keep leading zeros, quoted commas/quotes/newlines are kept, except that Spark reads a CRLF inside a quoted field as LF. Months of 2013 to 2019 are converted before staging and have a generated `ride_id` (`ingestion/trip_history/README.md`). An empty source value is `NULL` |
| `source_month` | `string` | `YYYY-MM` of the manifest (the archive's month; a trip may have started outside it) |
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

The implemented approach is **A**, accepted by Khang as decision D2. The
Project Owner explicitly supplied this confirmation on 2026-12-10; see
`docs/pr45-acceptance-notes.md` for the seven accepted decisions and their source.

- **A (implemented, no Bronze change).** For each conflicting
  `(source_month, source_file)`, read the ready manifest's staged CSV with
  Bronze's Spark `source_schema()` and `CSV_READ_OPTIONS`, not Python
  `csv.reader`. Number logical records from 1 after the header, ignoring blank
  lines, as described in "Row number (phương án A)" below. The job requires one
  ordered multiLine partition and checks the manifest record count. Before
  publication, the month's latest load in the pinned Bronze snapshot ancestry
  must match the ready manifest's staging generation and archive SHA-256; each
  staged object must also match its size and SHA-256. Unverifiable provenance
  requires reloading the affected Bronze month before rerunning Silver. See
  "Nguồn của từng tháng (provenance)" below for the complete checks.
- **B (historical alternative, not implemented).** Adding `source_row_number`
  to Bronze would change its 16-column contract. It is not used by this PR;
  any future change would need a separate contract decision.

## Silver trips (BAT-07 .. BAT-11)

Job `batch/jobs/trips_silver.py` (service `spark-batch-silver`) đọc `lakehouse.bronze.citibike_trips` tại **một snapshot cố định** và ghi lại toàn bộ hai bảng sau mỗi lần chạy:

- `lakehouse.silver.trips`: một dòng cho mỗi `ride_id` có các bản ghi giống nhau.
- `lakehouse.silver.trips_conflict_audit`: mọi bản ghi của một `ride_id` có nội dung khác nhau, kèm `row_number` (9 cột, contracts mục 1.1).

Chạy sau khi Bronze đã load các tháng cần thiết, và không chạy khi downloader đang staging cùng tháng.

```bash
docker compose --profile tools run --rm spark-batch-silver
docker compose --profile tools run --rm -e SILVER_STATUS_ONLY=1 spark-batch-silver   # chỉ in trạng thái publish
```

### Module

| File | Việc |
|---|---|
| `batch/utils/trip_dedup.py` | Hash bản ghi, dedup, tách conflict (BAT-08, BAT-09) |
| `batch/utils/conflict_audit.py` | `conflict_fields` và hằng số của audit (Python thuần) |
| `batch/utils/source_provenance.py` | Tháng conflict lấy từ generation staging nào; từ chối nguồn cũ/không kiểm chứng được |
| `batch/utils/row_numbers.py` | Ghép từng bản ghi conflict với số bản ghi trong CSV (phương án A) |
| `batch/utils/timezone.py`, `trip_times.py` | Giờ địa phương, trạng thái DST, UTC (BAT-10), không phụ thuộc timezone của session |
| `batch/utils/trip_validation.py` | Cột `trip_validity` (BAT-11) |

### Quy tắc

- Hai bản ghi có cùng nội dung (cùng `record_hash`) chỉ giữ một dòng, chọn theo `source_month, source_file`.
- `ride_id` có nội dung khác nhau không vào `silver.trips`; mọi bản ghi của chúng vào audit.
- `ride_id` rỗng hoặc NULL bị loại khỏi cả hai bảng và được đếm trong log.
- Giá trị được so sánh đúng như Bronze lưu. Bronze (Spark CSV) đọc cả ô trống và `""` thành NULL; chuỗi `NULL` là một giá trị bình thường. NULL khác mọi chuỗi, kể cả chuỗi giống ký hiệu NULL: `conflict_fields` liệt kê mọi cột có giá trị khác nhau, không dùng sentinel.
- Dòng có `trip_validity` khác `OK` vẫn được giữ trong `silver.trips`. Không dòng nào bị xóa.

### Kiểu thời gian

| Cột | Kiểu Spark | Kiểu Iceberg / Trino | Ý nghĩa |
|---|---|---|---|
| `started_at_local`, `ended_at_local` | `TIMESTAMP_NTZ` | `timestamp` / `timestamp(6)` | Giờ đồng hồ New York đúng như nguồn; đọc ở timezone nào cũng thấy cùng giá trị |
| `started_at_utc`, `ended_at_utc` | `TIMESTAMP` | `timestamptz` / `timestamp(6) with time zone` | Thời điểm tuyệt đối; chỉ có khi trạng thái DST là `OK` |
| `silver_processed_at`, `detected_at` | `TIMESTAMP` | `timestamptz` | Thời điểm chạy job |

Mọi phép đổi giờ đều ghi rõ timezone (`convert_timezone`, `make_timestamp_ltz`), nên kết quả không đổi khi `spark.sql.session.timeZone` khác UTC (có test với UTC, America/New_York, Asia/Ho_Chi_Minh).

**Bảng đã có từ phiên bản trước:** bản PR #45 đầu tiên tạo `started_at_local`/`ended_at_local` kiểu `TIMESTAMP` (Iceberg `timestamptz`). Iceberg không cho đổi `timestamptz` sang `timestamp`, và job **không bao giờ** sửa hay xóa bảng. Khi gặp bảng có schema khác, job dừng trước khi ghi (`FAILED before publishing`) và cả hai bảng giữ nguyên. Cách xử lý không mất dữ liệu (cần người quyết định, không tự động):

```sql
-- Spark SQL, trên stack dev
ALTER TABLE lakehouse.silver.trips RENAME TO lakehouse.silver.trips_legacy_tstz;
ALTER TABLE lakehouse.silver.trips_conflict_audit RENAME TO lakehouse.silver.trips_conflict_audit_legacy;  -- chỉ khi schema audit cũng khác
```

Sau đó chạy lại job; bảng cũ vẫn đọc được dưới tên mới.

### Row number (phương án A)

- `row_number` là số bản ghi logic trong CSV staging: đánh số từ 1 sau header, bỏ dòng trống. Không phải số dòng vật lý.
- CSV staging được đọc **bằng chính reader của Bronze** (`source_schema()` + `CSV_READ_OPTIONS`: multiLine, quote/escape `"`, FAILFAST). Vì vậy CRLF/LF trong ô có ngoặc kép, `""` lồng nhau, ô trống và dòng trống được hiểu giống hệt Bronze. Python `csv` không dùng được ở đây: nó giữ `\r\n` trong ô có ngoặc kép, còn Spark đọc thành `\n`, và nó từ chối ký tự NUL mà Spark bỏ đi.
- File CSV multiLine không chia được, nên Spark đọc mỗi file thành một partition theo thứ tự trong file; số bản ghi là thứ hạng của `monotonically_increasing_id` trong partition đó. Job kiểm tra đúng 1 partition và tổng số bản ghi bằng `row_count` của manifest.
- Khớp theo `(source_file, ride_id, giá trị 13 cột)`. Bản ghi có giá trị giống hệt nhau được gán số theo thứ tự tăng dần. Bản ghi không khớp đúng một-một làm job dừng trước khi ghi.

### Nguồn của từng tháng (provenance)

Chỉ những tháng có conflict mới cần CSV staging. Với mỗi tháng đó, trước khi ghi:

1. Tìm trong lịch sử (ancestry) của snapshot Bronze đang đọc snapshot **mới nhất đã thay tháng đó** (`citibike.source-month`). Không so với snapshot mới nhất của bảng, vì các tháng được load vào những lúc khác nhau.
2. Snapshot đó phải có `citibike.staging-generation` và `citibike.archive-sha256` bằng manifest `ready` hiện tại; mọi `staged_key` phải nằm dưới `trip_history/staging/<YYYY-MM>/<generation>/`.
3. Object staging phải đúng size, SHA-256 và số bản ghi của manifest.

Từ chối (job exit 1, hai bảng giữ nguyên) khi: tháng đã được staging lại sau khi Bronze load (generation khác); snapshot của tháng không có các thuộc tính trên (Bronze cũ) hoặc đã bị expire; sau lần load có một snapshot không phải do Bronze job ghi và không phải `replace` (compaction), vì có thể nó đã sửa tháng đó. Cách xử lý trong mọi trường hợp: chạy lại Bronze cho tháng được nêu trong thông báo, rồi chạy lại Silver.

### Publish hai bảng (hai commit Iceberg)

1. **Chuẩn bị** (chưa ghi gì): kiểm tra schema của **cả hai** bảng đã có (tên, kiểu và nullability: mọi cột phải nullable như job tạo, vì job ghi NULL, ví dụ không có UTC trong DST gap; một cột `NOT NULL` bị từ chối trước cả commit audit), provenance, `row_number`; materialize `silver.trips` (`localCheckpoint`) và kiểm tra: `ride_id` duy nhất và khác NULL, số `ride_id` hợp lệ trong Bronze = số dòng Silver + số `ride_id` conflict, kiểu cột đúng, `row_number` có đủ và không trùng trong một file. Lỗi ở bước này: `FAILED before publishing; both Silver tables unchanged`.
2. **Commit 1/2:** overwrite audit. **Commit 2/2:** overwrite `silver.trips`. Cả hai snapshot có `citibike.silver-run-id` (cùng giá trị), `citibike.bronze-snapshot-id` và `citibike.silver-publish-step`.
3. Sau hai commit, job đọc lại trạng thái và chỉ báo `OK` khi cả hai bảng mang cùng run id.

Trạng thái (`SILVER_STATUS_ONLY=1`, exit 0 chỉ khi `COMPLETE`):

| Trạng thái | Nghĩa | Việc cần làm |
|---|---|---|
| `COMPLETE` | Hai snapshot hiện tại cùng run id | Không |
| `PARTIAL` | Run id khác nhau hoặc thiếu: một lần chạy dừng giữa hai commit. Audit là của lần chạy mới, `silver.trips` vẫn là lần publish trước, nguyên vẹn | Chạy lại job |
| `UNMARKED` | Hai bảng do phiên bản job chưa có run id ghi | Chạy lại job |
| `EMPTY` | Chưa có bảng nào | Chạy job |
| `UNKNOWN` | Không đọc được trạng thái (catalog/bảng không truy cập được) | Sửa kết nối, kiểm tra lại; nếu vẫn không rõ, chạy lại job |

Thứ tự audit trước, `silver.trips` sau là cố ý: bảng chính chỉ đổi khi mọi bước trước đã thành công. Chạy lại luôn an toàn: job tính lại cả hai bảng từ Bronze và thay cả hai. Không có giao dịch phân tán; giả định chỉ có một Silver job chạy tại một thời điểm (giống Bronze).

### Hợp đồng với bên đọc (consumer contract)

Hai bảng là hai commit Iceberg riêng, nên **không có giao dịch giữa hai bảng**. Ranh giới hiển thị được bảo đảm bằng thứ tự chạy, không bằng kỹ thuật:

1. **Một Silver writer tại một thời điểm.** Không chạy hai Silver job song song (cũng không chạy song song với job nào khác ghi vào hai bảng này).
2. **Batch phía sau không chồng lên Silver.** Job đọc `silver.trips`/audit (Gold, dbt, BAT-12…) chỉ bắt đầu sau khi Silver job đã kết thúc, và không chạy trong lúc Silver đang publish.
3. **Điều kiện để chạy phía sau:** Silver job exit 0 **và** kiểm tra trạng thái exit 0 (`COMPLETE`):
   ```bash
   docker compose --profile tools run --rm spark-batch-silver \
     && docker compose --profile tools run --rm -e SILVER_STATUS_ONLY=1 spark-batch-silver \
     && <job phía sau>
   ```
4. **`PARTIAL`, `UNMARKED`, `EMPTY` hoặc `UNKNOWN`:** kiểm tra trạng thái exit 1; chạy lại Silver cho tới khi `COMPLETE` rồi mới chạy phía sau.
5. **Bên đọc trực tiếp trong lúc Silver đang chạy** (Trino, notebook) không được bảo đảm thấy hai bảng nhất quán: giữa commit 1/2 và 2/2 audit đã mới còn `silver.trips` vẫn cũ. Ai cần một cặp nhất quán thì đọc khi trạng thái là `COMPLETE`; output trạng thái có `snapshot_id` của cả hai bảng, có thể dùng `VERSION AS OF` để đọc cố định đúng cặp đó.

Cơ chế hiện có đủ cho hợp đồng này: trạng thái đọc snapshot hiện tại của cả hai bảng, chỉ `COMPLETE` cho exit 0, lỗi khi đọc trạng thái là `UNKNOWN` (exit 1, không bao giờ coi là thành công). Đã kiểm tra bằng test (PARTIAL exit 1 sau khi dừng giữa hai commit, COMPLETE exit 0 sau khi chạy lại, UNKNOWN khi không đọc được) và e2e (SIGKILL driver thật). DAG `citibike_batch_pipeline` đã nối các bước này: các bước sau Silver chỉ chạy khi trạng thái là `COMPLETE` của đúng lần chạy đó (xem [docs/air02-operations.md](../docs/air02-operations.md), gồm giới hạn hiện tại).

### Giới hạn đã biết

- Các bản ghi conflict được collect về driver, và mỗi file CSV có conflict được đọc lại toàn bộ (2 lượt: SHA-256 và parse). Với một tháng có rất nhiều conflict, cần kiểm tra bộ nhớ driver.
- `silver.trips` được ghi lại toàn bộ mỗi lần chạy (chưa incremental theo tháng).
- Trip bất thường được giữ và gắn `trip_validity` theo contract; BAT-12 kiểm chứng các cờ, DST boundaries, duration semantics và reconciliation (xem mục dưới).

### Owner acceptance (2026-12-10)

The Project Owner explicitly supplied acceptance of D1–D5 (Khang), I1
(Kien: integration resolution for commits `2bf7f61` and `6492895`), and D6
(Nguyen and Kien: two-step publication and the sequential consumer contract).
See `docs/pr45-acceptance-notes.md` for the decision record. The legacy dev
table decision remains pending; commit/push authorization is not merge
authorization. Other pending contracts and out-of-scope work remain unchanged.

## BAT-12 — Data Quality acceptance

`tests/batch/test_silver_quality.py` bổ sung kiểm chứng độc lập cho uniqueness,
conflict occurrences, NULL/blank ride IDs, nullable station IDs, DST ở cả hai
endpoints và ba lần Bronze→Silver trên cùng input. Fixture đối soát:
`17 Bronze = 8 Silver + 1 clean duplicate + 7 conflict records + 1 rejected`.

E2E `tests/integration/bat_silver_e2e.sh` lưu business-content captures trước/sau
rerun và sau SIGKILL recovery. Checker chỉ chấp nhận fixture 17 records; không
collect dữ liệu dev/full-scale. Các snapshot và run timestamps mới không làm mất
business idempotency. Không thay schema hoặc publication interfaces.

Hướng dẫn chạy, acceptance matrix, evidence và bàn giao Gold/Airflow:
[docs/bat12-handover.md](../docs/bat12-handover.md).
