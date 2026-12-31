# Batch jobs

| Job | Entry point | Compose service |
|---|---|---|
| Bronze trips (BAT-04/05) | `batch/jobs/trips_bronze.py` | `spark-batch` |
| Silver trips (BAT-07..12) | `batch/jobs/trips_silver.py` | `spark-batch-silver` |

Staging, manifest và cách tải dữ liệu: `ingestion/trip_history/README.md`.

## `bronze.citibike_trips`

Spark `lakehouse.bronze.citibike_trips`, Trino `iceberg.bronze.citibike_trips`,
file nằm dưới `s3://warehouse/bronze/citibike_trips/`. Iceberg format v2,
partition identity theo `source_month`. Mỗi bản ghi CSV logic của tháng đã
staging là một dòng; không dedup (việc đó của Silver, BAT-08).

| Cột | Kiểu | Nội dung |
|---|---|---|
| 13 field nguồn (`ride_id` … `member_casual`, `docs/contracts.md` mục 1.1) | `string` | Giữ nguyên văn bản nguồn: không parse timestamp, giữ số 0 đầu của ID, giữ dấu phẩy/ngoặc kép/xuống dòng trong ngoặc kép, trừ việc Spark đọc CRLF trong field có ngoặc kép thành LF. Các tháng 2013–2019 được chuyển đổi trước khi staging và có `ride_id` được sinh ra (`ingestion/trip_history/README.md`). Giá trị nguồn rỗng là `NULL` |
| `source_month` | `string` | `YYYY-MM` của manifest (tháng của archive; chuyến đi có thể bắt đầu ngoài tháng đó) |
| `source_file` | `string` | Tên file CSV staging (`csv_members[].source_file`); đường dẫn trong ZIP là `member_name` trong manifest |
| `ingested_at` | `string` | Thời điểm bắt đầu lần chạy Bronze, ISO-8601 UTC |

Snapshot summary của mỗi commit thay tháng ghi `citibike.source-month`,
`citibike.archive-sha256` và `citibike.staging-generation`, để nối các dòng
của tháng với archive và các object staging đã tạo ra chúng.

## Cách chạy

```bash
docker compose --profile tools run --rm \
  -e TRIP_START_MONTH=2026-01 -e TRIP_END_MONTH=2026-10 spark-batch
```

Tùy chọn: `--start-month`, `--end-month`, `--catalog`, `--table`, `--raw-root`
(mặc định `s3a://$RAW_BUCKET`).

## Xử lý từng tháng

1. Đọc `trip_history/nyc/year=YYYY/month=MM/manifest.json`; yêu cầu
   `manifest_version` 2, `status` `ready`, dạng CSV được hỗ trợ, header
   13 field ở mọi member và ít nhất một bản ghi. Nếu không, tháng đó
   bị lỗi.
2. Kiểm tra mỗi CSV staging trong manifest có tồn tại và đúng size đã ghi.
3. Đọc đúng các file đó (không dùng wildcard; file thừa trong prefix không bao giờ
   được đọc) với schema 13 field kiểu string khai báo rõ, `header`, `enforceSchema=false`
   (header của từng file được so với schema theo tên), `multiLine`,
   `quote`/`escape` `"`, `FAILFAST`, tắt CSV column pruning.
4. Đếm số bản ghi của từng file và yêu cầu bằng `row_count` trong manifest.
5. Kiểm tra bảng có 16 cột string và một partition spec identity
   `source_month` duy nhất, rồi thay cả tháng bằng **một** commit
   Iceberg: `writeTo(...).overwrite(source_month = '<ym>')`; mọi dòng mới có
   `source_month = '<ym>'`.
6. Kiểm tra số dòng đã commit.

Lỗi được báo theo vị trí xảy ra so với commit
(dòng log `[<ym>] ...` và phần đầu của nội dung lỗi):

| Giai đoạn | Khi nào | Log nói gì về tháng đó |
|---|---|---|
| `before-write` | Bước 1–4 hoặc bước chuẩn bị bảng bị lỗi (manifest thiếu hoặc chưa `ready`, object staging thiếu/bị đổi, lỗi header hoặc bản ghi, số bản ghi không khớp) | Chưa ghi gì; các dòng Bronze trước đó không đổi |
| `write-not-committed` | Overwrite báo lỗi và snapshot hiện tại của bảng vẫn như trước đó | Các dòng Bronze trước đó không đổi |
| `write-commit-unknown` | Overwrite báo lỗi và snapshot hiện tại đã đổi, hoặc không đọc được | Không rõ đã commit hay chưa; xem lịch sử snapshot (Trino `iceberg.bronze."citibike_trips$snapshots"`) |
| `after-commit` | Overwrite đã xong, sau đó bước kiểm tra số dòng bị lỗi | Đã commit: tháng chứa các dòng mới; xem lịch sử snapshot |

Iceberg commit theo kiểu atomic, nên bên đọc thấy tháng cũ hoặc tháng mới, không bao giờ
thấy một nửa; các giai đoạn trên chỉ cho biết bản nào đang hiện hành. File dữ liệu của
tháng khác không bao giờ bị ghi lại. Các tháng độc lập với nhau; job exit 1 nếu
có tháng nào lỗi. Chạy lại một tháng có
manifest không đổi sẽ thay bằng đúng các dòng nguồn đó (chỉ `ingested_at`
thay đổi), nên chạy lại không tạo dòng trùng.

Giả định: mỗi bảng chỉ có một writer (phép so snapshot ở trên dựa vào
điều này); downloader không staging lại một tháng khi Bronze đang đọc nó (xem
`ingestion/trip_history/README.md`). Trong lúc downloader thay ZIP raw của
một tháng, manifest là `staging` và Bronze từ chối tháng đó, giữ các dòng
đã commit. Bronze kiểm tra cấu trúc (trạng thái manifest, size của object, header,
dạng CSV, số bản ghi), không kiểm tra hash của object; việc kiểm tra nội dung do
downloader làm. Job này không expire snapshot.

## Bàn giao cho Silver: vị trí bản ghi trong nguồn (F11, BAT-09)

Audit conflict của BAT-09 (`docs/contracts.md` mục 1.1) có `row_number` = vị trí
của bản ghi trong file nguồn. Bronze **không** lưu giá trị này: CSV reader của Spark
không có chỉ số bản ghi, và cả `monotonically_increasing_id()` lẫn
vị trí trong file của Iceberg (`_pos`) đều không phải là vị trí trong CSV.

Bronze cung cấp những thứ sau để tìm một bản ghi: `source_month` + `source_file`,
thuộc tính snapshot `citibike.archive-sha256`, và manifest của tháng, trong đó
có object staging bất biến (`staged_key`, `sha256`) và ZIP raw.

Cách đã hiện thực là **A**, được Khang chấp nhận ở quyết định D2.
Project Owner đã trực tiếp cung cấp xác nhận này ngày 2026-12-10; xem
`docs/pr45-acceptance-notes.md` để biết bảy quyết định đã chấp nhận và nguồn của chúng.

- **A (đã hiện thực, không đổi Bronze).** Với mỗi `(source_month, source_file)`
  có conflict, đọc CSV staging của manifest `ready` bằng
  `source_schema()` và `CSV_READ_OPTIONS` của Bronze trên Spark, không dùng
  `csv.reader` của Python. Đánh số bản ghi logic từ 1 sau header, bỏ dòng
  trống, như mô tả ở mục "Row number (phương án A)" bên dưới. Job yêu cầu đúng một
  partition multiLine có thứ tự và kiểm tra số bản ghi của manifest. Trước khi
  publish, lần load mới nhất của tháng trong ancestry của snapshot Bronze đã cố định
  phải khớp staging generation và SHA-256 archive của manifest `ready`; mỗi
  object staging cũng phải khớp size và SHA-256. Nếu không kiểm chứng được provenance,
  phải load lại tháng Bronze bị ảnh hưởng trước khi chạy lại Silver. Xem mục
  "Nguồn của từng tháng (provenance)" bên dưới để biết đầy đủ các kiểm tra.
- **B (phương án cũ, không hiện thực).** Thêm `source_row_number`
  vào Bronze sẽ làm thay đổi contract 16 cột. PR này không dùng cách đó;
  thay đổi về sau cần một quyết định contract riêng.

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

### Xác nhận của owner (2026-12-10)

Project Owner đã trực tiếp cung cấp xác nhận chấp nhận D1–D5 (Khang), I1
(Kien: cách tích hợp các commit `2bf7f61` và `6492895`) và D6
(Nguyen và Kien: publish hai bước và consumer contract chạy tuần tự).
Xem `docs/pr45-acceptance-notes.md` để biết hồ sơ quyết định. Quyết định về
bảng dev cũ vẫn đang chờ; được phép commit/push không có nghĩa là được phép
merge. Các contract đang chờ khác và phần ngoài phạm vi không thay đổi.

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
