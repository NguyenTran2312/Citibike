# BAT-12 — Data Quality và bàn giao Silver Trips

Issue: [#26](https://github.com/NguyenTran2312/Citibike/issues/26). Baseline:
`a4ab478` (main, sau PR #45 và #46). Ngày thực hiện: 2026-12-10, Asia/Saigon.

BAT-12 kiểm chứng uniqueness, conflict, DST và rerun idempotency của implementation
BAT-01…11 đã tích hợp. Reconciliation và publication được kiểm tra để chứng minh
các kết quả đó trên pipeline thực. Không mở rộng sang full-scale Batch #28,
Gold hoặc Airflow. Contract có thẩm quyền: `docs/contracts.md` 1.1–1.3 và bảy
quyết định đã chấp nhận trong `docs/pr45-acceptance-notes.md`.

## Cách chạy

Chạy từ repository root bằng bash/WSL. Lệnh Spark này giống CI; tất cả Batch
modules dùng chung một SparkSession và Hadoop catalog trong thư mục tạm:

```bash
docker run --rm -v "$PWD":/opt/project:ro -w /opt/project --entrypoint bash apache/spark:3.5.6 -c '
  export PYTHONPATH=/opt/project:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip)
  export PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3 PYTHONDONTWRITEBYTECODE=1
  python3 -W ignore::ResourceWarning -c "
import sys,unittest
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.discover(\"tests/batch\"))
print(\"run:\",r.testsRun,\"skipped:\",len(r.skipped))
sys.exit(0 if r.wasSuccessful() and r.testsRun and not r.skipped else 1)
"'
```

Để chỉ chạy BAT-12, thay `discover("tests/batch")` trong Python bằng
`loadTestsFromName("tests.batch.test_silver_quality")`. Có thể thêm
`.SilverQualityTest.<test_name>` để tái hiện một case trong bảng dưới.
Image cần tải pinned Iceberg runtime 1.9.2 từ Maven, hoặc đặt `BATCH_TEST_JARS`
theo `tests/README.md`. Test thất bại hoặc skip đều phải làm runner exit 1.

E2E cần Docker Compose 5.6.1, các image/build dependencies của repository và
Internet lần đầu. Dùng project mới và các port chưa sử dụng:

```bash
export COMPOSE_PROJECT_NAME=citibike-bat12-itest
export MINIO_API_PORT=59100 MINIO_CONSOLE_PORT=59101 ICEBERG_REST_PORT=58191
export TRINO_PORT=58090 SPARK_UI_PORT=58101 SPARK_WORKER_UI_PORT=58102
export BAT_LOG_DIR=/tmp/citibike-bat12-evidence
bash tests/integration/bat_silver_e2e.sh
```

Script chỉ nhận project kết thúc bằng `-itest`; các bảng/volumes thuộc project
đó. Không chạy trên stack dev. Script giữ dữ liệu sau test; có thể dừng bằng
`BAT_FIXTURE_DIR="$BAT_LOG_DIR/fixture" docker compose -p "$COMPOSE_PROJECT_NAME" -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools stop`.
Không cần xóa volumes. Để chạy lại từ đầu, chọn project và port mới.

## Các case BAT-12 bổ sung

Mỗi tên dưới là method của `tests.batch.test_silver_quality.SilverQualityTest`.
Actual result và log nằm trong [evidence](evidence/bat12/2026-12-10/README.md).

| Test case | Input / mục đích | Expected result |
|---|---|---|
| `test_every_source_occurrence_reconciles_including_conflict_duplicates` | 17 records, 2 tháng/3 file; exact duplicate, 3 conflict IDs, missing key, abnormal time | 8 Silver + 1 clean duplicate + 7 conflict occurrences + 1 rejected = 17; hashes, lineage, audit fields và logical positions đúng |
| `test_oracle_detects_equal_count_key_substitution_duplicate_and_lost_audit` | Làm sai output fixture trong bộ nhớ sau khi job thực publish | Oracle từ chối key thay thế, duplicate, hash sai, audit mất/thay record, và hash bị gắn sai logical position dù count không đổi |
| `test_similar_trips_nullable_station_ids_and_blank_keys` | Hai ride IDs có payload còn lại giống nhau, một exact duplicate, NULL station IDs, NULL/whitespace ride_id | Giữ 2 legitimate trips và NULL station IDs, loại đúng 2 missing keys, dedup đúng 1 record |
| `test_all_rejected_input_publishes_empty_outputs_with_explicit_counts` | Hai record không có usable ride_id | Silver/audit rỗng; rejected=2, không mất record âm thầm; cả hai empty publications được đánh dấu COMPLETE |
| `test_three_full_bronze_silver_runs_preserve_business_content` | Ba lần Bronze→Silver trên cùng staged bytes và ready manifests; UTC/New York/Ho Chi Minh sessions | Business keys, hashes, values và audit giống nhau; run IDs/snapshots mới, cùng Bronze snapshot cho cả hai bảng mỗi lần |
| `test_prepublication_gate_refuses_duplicate_null_or_lost_silver_keys` | Materialized output có duplicate, NULL key hoặc mất một clean ride | SilverError trước publication; không tạo bảng output |
| `test_dst_boundaries_at_both_endpoints_and_elapsed_duration` | 8 trips, ba session zones, gap/overlap ở start và end, microsecond boundaries, invalid end, reversed times | 24 case/zone combinations đúng status, UTC, local time, validity và elapsed microseconds |

Các tests BAT-07…11 được giữ và chạy cùng suite: `test_trips_silver.py`,
`test_trip_dedup.py`, `test_timezone.py`, `test_trip_times.py`,
`test_trip_validation.py`, `test_row_numbers.py`, `test_source_provenance.py`,
`test_conflict_audit.py`, cùng Bronze regressions.

## Giải thích reconciliation và idempotency

`tests/batch/quality_oracle.py` là test utility độc lập. Nó nhóm theo **13 source
values** đọc từ Bronze, dùng Python JSON + SHA-256 kiểm tra hash thay vì gọi
production dedup/hash helper. Nó đối chiếu toàn bộ business-key set và multiset
`(ride_id, record_hash, source_month, source_file)` của audit, nên equal row counts
không che được record bị mất hoặc thay thế.

`FULL_AUDIT_SOURCES` còn gắn mỗi logical position với source variant độc lập;
oracle đối chiếu tuple đầy đủ `(ride_id, record_hash, source_month, source_file,
row_number)`. Negative case hoán đổi hash giữa X1 records 3 và 5 đã tái hiện lỗ
hổng của bản oracle đầu tiên trước khi bổ sung kiểm tra này; red/green logs được
giữ trong evidence. Không sửa production row-number implementation.

Fixture chung có **17 source records**:

```text
17 = 8 Silver rows + 1 clean exact duplicate removed
   + 7 conflict source occurrences + 1 missing ride_id rejected
11 usable distinct ride_ids = 8 Silver ride_ids + 3 conflict ride_ids
```

Ba occurrences X1 đều vào audit, kể cả hai occurrences có cùng payload. Chúng
không được đếm lần nữa vào `clean_duplicate_records`. X1 phân biệt NULL với
literal `"NULL"`; X2 conflict qua hai tháng; X3 nằm trong multiline CSV. Position
được so với fixture literal `FULL_AUDIT`, không suy ra từ output đã quan sát.

Rerun so mọi business column, bao gồm hash và lineage. Chỉ loại `silver_processed_at`
và `detected_at` khỏi comparison vì contract ghi thời điểm lần xử lý. Snapshot IDs
và run IDs được phép thay đổi: mỗi run overwrite hai bảng, không append audit qua
các lần chạy. Đây là **business idempotency**, không phải no-op snapshot.

`tests/integration/bat12_check.py` đọc publication COMPLETE, pin đúng Silver/audit
snapshot và Bronze snapshot ghi trong publication. Nó từ chối input ngoài fixture
17 records trước khi collect. Ba captures kiểm tra first run, rerun và recovery;
comparison yêu cầu run IDs khác nhau cùng business content/reconciliation. Capture
sau source-provenance refusal phải giữ nguyên cả publication snapshot IDs so với
capture sau recovery (`compare --same-publication`).

## Duplicate, conflict, NULL và DST

- Exact duplicates: giữ một Silver row, lineage nhỏ nhất theo
  `(source_month, source_file)`; các ride IDs khác nhau luôn là trips khác nhau.
- Same ride_id/different payload: **loại toàn bộ ID khỏi Silver**, lưu mọi source
  occurrence vào audit 9 cột với `EXCLUDED_FROM_SILVER`. Không chọn winner.
- Missing/blank ride_id bị loại và đếm trong job stats. NULL station IDs giữ nguyên.
  Abnormal timestamps giữ trip, gắn cờ `trip_validity`; không coi chúng là rejected.
- Giờ New York lưu bằng `TIMESTAMP_NTZ`; UTC là instant `TIMESTAMP`/`timestamptz`.
  Spring gap `NONEXISTENT`, fall overlap `AMBIGUOUS`: giữ local, UTC=NULL.
  Unparsable timestamp: local/status/UTC=NULL, `trip_validity=UNPARSABLE`.
- Duration phải lấy UTC end trừ UTC start khi cả hai chắc chắn. Fixture spring
  01:30→03:10 là **40 phút**, fall 00:30→02:30 là **180 phút**. Endpoint uncertain
  cho duration NULL; reversed trip vẫn giữ với `ENDED_BEFORE_STARTED`.
  Tests tính biểu thức duration để kiểm chứng semantics; không thêm duration column.

## Bàn giao Gold và Airflow

Downstream dùng interfaces hiện có: `spark-batch-silver`,
`SILVER_STATUS_ONLY=1`, Silver/audit schema và snapshot marks. Chỉ chạy sau:

```bash
docker compose --profile tools run --rm spark-batch-silver &&
docker compose --profile tools run --rm -e SILVER_STATUS_ONLY=1 spark-batch-silver
# Chỉ sau cả hai exit 0 mới chạy downstream.
```

Một writer, không downstream batch reader chồng lên publication. `PARTIAL`,
`EMPTY`, `UNMARKED`, `UNKNOWN` đều đóng status gate. E2E thật SIGKILL driver sau
audit commit, quan sát PARTIAL/exit 1, rerun rồi COMPLETE/exit 0; kiểm tra business
content phục hồi. Source restaging làm Silver exit 1 trước publish dù status của
**publication cũ** vẫn COMPLETE: không dùng riêng status để bỏ qua failed run.

Gold dùng `start_date/start_hour` theo giờ New York, giữ explicit policy cho
NULL station và các validity flags. `record_hash` bao gồm source fields không
còn được xuất riêng trong Silver, hỗ trợ truy vết về Bronze; không suy diễn
timestamps uncertain thành UTC hoặc tự bỏ abnormal trips.

## Giới hạn

Đây là fixture acceptance trên Spark/Iceberg và isolated real stack, không phải
capacity test 35 triệu rows hoặc chứng minh Jan–Oct 2026 đã được nạp. Giới hạn
full-table overwrite, conflict collect về driver, retained Bronze ancestry/staged
generation và legacy dev schemas vẫn như contract; không migrate bảng dev.
Không có cross-table atomicity cho live reader trong lúc publish, distributed
lock hoặc Airflow DAG mới. Test oracle/checker thu thập fixture nhỏ về driver,
không dùng làm production DQ command. Nightly Streaming recovery ngoài phạm vi;
58 Streaming Spark regressions không thay thế full Streaming recovery E2E.


## Independent acceptance và finalization

Independent technical verdict: **GO for commit and PR integration**, không có
P0–P2 hoặc acceptance-blocking defect. Reviewer independently rerun **182 Python,
93 Spark/Iceberg Batch, 58 Streaming Spark và 49 fresh isolated E2E checks**, zero
failures/errors/skips; mười adversarial corruptions đều bị phát hiện, chín acceptance
criteria pass. 247 file fingerprints và Git state không đổi trong review.

[Independent acceptance](bat12-independent-acceptance.md) phân biệt original
implementation evidence với independent results và ghi provenance của external
review artifacts. P3 evidence hygiene được xử lý: archive nguyên vẹn 101 files ngoài
Git, xác minh integrity trước khi curate đúng 35 files theo retention plan. Evidence
index phân biệt retained/archived và portable reproduce commands.

Finalization chỉ đổi evidence metadata và documentation; executable source/tests
giữ nguyên reviewed fingerprints. Không rerun full real-stack matrix vì không có
executable delta. Commit/push/PR được Project Owner cho phép trong yêu cầu finalize;
hosted CI trên pushed SHA và Project Owner approval vẫn là gates riêng. Không merge.
