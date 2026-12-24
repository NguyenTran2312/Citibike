# Tests

| Thư mục | Loại | Cần Docker stack? |
|---|---|---|
| `smoke/` | Smoke test hạ tầng (INF-07) | Có |
| `streaming/` | Unit test cho Spark streaming job | Không (PySpark local) |
| `batch/` | Test Spark Bronze/Silver trips (BAT-04…12), Iceberg Hadoop catalog tạm | Không (image Spark) |
| `unit/` | Unit test Python (GBFS, latest state, Trip History downloader/manifest/staging) | Không |
| `integration/` | Kiểm thử tích hợp theo issue (vd. STR-07 checkpoint restart) | Có |

## Smoke test hạ tầng

Chạy sau mỗi lần `docker compose up -d --build`, sau khi đổi `docker-compose.yml`/`infra/`, hoặc khi nghi hạ tầng có vấn đề:

```bash
bash tests/smoke/infra_smoke.sh
```

Script không cần cài gì trên host ngoài Docker; mọi lệnh chạy bằng `docker compose exec`. Các bước kiểm tra:

| Bước | Kiểm tra | Issue |
|---|---|---|
| 1 | Service healthy, job init `Exited (0)`, Spark master thấy worker | INF-01 |
| 2 | 4 bucket MinIO: raw, warehouse, checkpoints, quarantine | INF-02 |
| 3 | 3 topic Kafka, 3 partition, retention 7 ngày | INF-03 |
| 4 | Namespace Iceberg bronze/silver/gold; bảng serving PostgreSQL | INF-05 |
| 5 | Spark ghi/đọc `s3a://checkpoints` và append vào `lakehouse.smoke.e2e` | INF-04 |
| 6 | Trino đọc đúng số dòng Spark vừa ghi (**Spark → Iceberg → Trino**) | milestone |

Bảng `iceberg.smoke.e2e` bị xóa sau khi chạy; đặt `KEEP_SMOKE_TABLE=1` để giữ lại xem. Exit code khác 0 nếu có bước `[FAIL]`; log Spark khi lỗi được giữ lại ở đường dẫn in ra màn hình.

## Unit test streaming

Dùng `unittest` (image Spark không có pytest); xem thêm `streaming/README.md`:

```bash
docker compose exec -T -w /opt/project spark-master bash -c \
  'export PYTHONPATH=/opt/project:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip); python3 -W ignore::ResourceWarning -m unittest discover -s tests/streaming -v'
```

## Batch Trip History (BAT-01..12)

```bash
# Downloader, manifest, ZIP, retry, staging (FakeS3 + HTTP server cục bộ), Python 3.11
docker run --rm -v "$PWD":/app:ro -w /app -e PYTHONPATH=/app citibike/python:local \
  python -m unittest tests.unit.test_trip_downloader tests.unit.test_trip_manifest tests.unit.test_trip_staging -v

# Bronze + Silver trên Spark 3.5.6 + Iceberg 1.9.2, toàn bộ tests/batch trong MỘT process như CI
# (jar lấy bằng spark.jars.packages, hoặc BATCH_TEST_JARS=<đường dẫn jar iceberg-spark-runtime>).
# Mọi module lấy SparkSession từ tests/batch/spark_support.py: JVM đầu tiên luôn có Iceberg,
# không phụ thuộc thứ tự test (test_spark_lifecycle.py kiểm tra).
docker run --rm -v "$PWD":/opt/project:ro -w /opt/project --entrypoint bash apache/spark:3.5.6 -c \
  'export PYTHONPATH=/opt/project:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip) PYSPARK_PYTHON=python3; python3 -m unittest discover -s tests/batch -v'

# End to end trên Compose project riêng (volume và cổng host riêng, stack dev vẫn chạy):
# fixture HTTP → trip-downloader → MinIO → spark-batch (master/worker thật) → Iceberg REST → Trino
COMPOSE_PROJECT_NAME=citibike-bat-itest bash tests/integration/bat_bronze_e2e.sh
BAT_FIXTURE_DIR=. docker compose -p citibike-bat-itest -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools down -v

# Silver trips end to end (cùng cách cô lập): Bronze → Silver trên master/worker thật, SIGKILL driver giữa
# hai commit rồi chạy lại, tháng staging lại bị từ chối, Trino đọc kiểu timestamp/timestamptz
COMPOSE_PROJECT_NAME=citibike-silver-itest bash tests/integration/bat_silver_e2e.sh
BAT_FIXTURE_DIR=. docker compose -p citibike-silver-itest -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools down -v
```

`bat_bronze_e2e.sh` kiểm tra: staging đúng manifest, `__MACOSX` bị loại, tháng chỉ có archive JC làm downloader exit 1, Bronze chạy lại không trùng, tháng thiếu manifest làm Bronze exit 1, object staging bị hỏng bị Bronze từ chối và downloader sửa lại, archive nguồn đổi (member đổi/đổi tên/bị xóa) được staging lại đúng, `--refresh` với archive không đổi, Trino đọc đúng số dòng và nội dung 13 field, không có snapshot `delete` riêng.

## Integration

```bash
bash tests/integration/str07_checkpoint_restart.sh
bash tests/integration/str08_bronze.sh   # Bronze: rows == Kafka end offset mỗi partition, restart không trùng
bash tests/integration/str09_silver.sh   # Silver: dedup, chạy lại / mất checkpoint không trùng, DQ gate bắt lỗi
bash tests/integration/str10_silver_information.sh   # Silver information: đủ trường, snapshot, như trên
python -m unittest tests.integration.test_spark_recovery -v   # STR-12: crash/restart Spark (COMPOSE_PROJECT_NAME *-itest, confluent-kafka trên host, ~25 phút)
```

### Streaming Core gate (trước khi merge Streaming Core vào `main`)

Chạy trong một Compose project riêng; hai script tự từ chối chạy nếu `COMPOSE_PROJECT_NAME` không kết thúc bằng `-itest`. `docker-compose.yml` đặt `name: citibike`, nên thiếu biến này thì lệnh sẽ đụng vào stack dev. Stack dev phải dừng trước (cùng port trên host), không xóa volume:

```bash
docker compose -p citibike stop
export COMPOSE_PROJECT_NAME=citibike-itest
# export POSTGRES_PORT=55432   # nếu cổng 5432 trên host đã có PostgreSQL khác

# Gate 14: Trino đọc 4 bảng Bronze/Silver mà Spark ghi từ fixture
# (số dòng khớp Spark, kiểu lồng ARRAY<ROW>/ROW, timestamp with time zone)
docker compose up -d --build
bash tests/integration/str_trino_read.sh

# Gate 2, 3, 5, 7, 10, 11, 12, 13 trên pipeline chạy thật (poller → Kafka →
# PostgreSQL và Spark → Bronze → Silver). Mặc định dùng GBFS giả lập 2519 trạm
# (gbfs_mock.py); GATE_SOURCE=real để dùng API GBFS thật. RUN_EXTRA=1 chạy thêm
# smoke test (gate 15), str_trino_read.sh (gate 14) và test_latest_state_recovery
# (gate 8, 9; cần confluent-kafka, psycopg trên host). Khoảng 15 phút.
# Gate 7 (tests/integration/latest_state_reconcile.sh) so mọi field của
# station_status_latest với observation mới nhất mỗi trạm trong Silver; truy vấn
# lỗi hoặc rỗng, trạm thiếu/thừa, giá trị khác đều làm gate fail
# (kiểm bằng tests/unit/test_latest_state_reconcile.py, không cần Docker).
# Mọi truy vấn khác của gate lỗi/rỗng làm fail "queries"; hết giờ chờ làm fail "catchup".
RUN_EXTRA=1 bash tests/integration/streaming_core_gate.sh
GATE_SOURCE=real bash tests/integration/streaming_core_gate.sh

# Dọn project itest (chỉ volume của citibike-itest), rồi bật lại stack dev
docker compose -p citibike-itest down -v
docker compose -p citibike start
```

Script không xóa gì khi kết thúc, để còn xem lại dữ liệu; log mỗi bước nằm trong thư mục in ra ở đầu. Chạy `streaming_core_gate.sh` trên một project itest **mới** (`down -v` trước): `test_latest_state_recovery` (với `RUN_EXTRA=1`) gửi message test lên `gbfs.station_status`, nên lần chạy gate sau trên cùng volume sẽ thấy các trạm `itest-*` trong Bronze/Silver mà PostgreSQL đã xóa.

### Latest State Consumer với Kafka và PostgreSQL thật (STR-05/06)

`test_latest_state_recovery.py` chạy trên một Compose project riêng nên không
đụng stack đang dùng. Cần Python trên host có `confluent-kafka`, `psycopg[binary]`
(xem `ingestion/gbfs/requirements.txt`, `infra/python/requirements.txt`).

```bash
export COMPOSE_PROJECT_NAME=citibike-itest
# export POSTGRES_PORT=55432   # nếu cổng 5432 trên host đã bị chiếm
docker compose --profile pipeline build gbfs-poller
docker compose --profile pipeline up -d --wait latest-state-consumer
python -m unittest tests.integration.test_latest_state_recovery -v
docker compose --profile pipeline down -v
```

| Test | Chứng minh |
|---|---|
| `test_1` | Message cũ hơn đến sau không ghi đè trạng thái mới hơn (out-of-order) |
| `test_2` | Gửi lại cùng message không ghi lại dòng (`xmin` không đổi) |
| `test_3` | PostgreSQL dừng 20 giây: offset không được commit, consumer bị Docker restart; PostgreSQL chạy lại thì consumer tự xử lý message đang chờ |
| `test_4` | Process consumer bị SIGKILL: Docker restart, member mới nhận lại partition, đọc tiếp từ offset đã commit, không mất message |
| `test_5` | Message không phải JSON đi sang `gbfs.invalid` (kèm header offset gốc), consumer không bị kẹt |

Thời gian chạy khoảng 75 giây. Đã kiểm tra test bắt được lỗi bằng cách cố tình
sửa sai consumer: commit offset trước khi ghi (test_3 fail), bỏ điều kiện
`collected_at` trong UPSERT (test_1, test_2 fail), crash khi gặp message hỏng
(test_5 fail).

Crash của `test_4` đi qua `tests/integration/crash_helper.py`: tìm PID consumer
trong container, SIGKILL nó, rồi chỉ chấp nhận khi `docker inspect` cho thấy
container đã thoát/restart. Vì có `init: true`, khi consumer chết thì tini thoát
và kernel giết luôn chính lệnh `docker exec` đang kill (exit 137) dù crash đã xảy
ra; exit 137 chỉ được chấp nhận ở bước kill đó và chỉ khi có bằng chứng trên.
Các trường hợp được kiểm tra không cần Docker trong
`tests/unit/test_recovery_crash_helper.py`.

Trên GitHub Actions, workflow `integration` upload artifact
`integration-diagnostics` kể cả khi fail: `compose.log` (mọi profile, có
timestamp), trạng thái/exit code/số lần restart của container, phiên bản công cụ
và toàn bộ thư mục log của gate (`gate/tmp.*/recovery.log`, `recovery.exit`, …).

### Dừng gbfs-poller giữa lần polling

`test_poller_shutdown.py` cho poller gọi GBFS giả lập (`gbfs_mock.py`, điều khiển
độ trễ và lỗi 503) rồi dừng nó ở các thời điểm khác nhau, sau đó đối chiếu Kafka,
MinIO, thư mục trên volume `gbfs-spool` và log của GBFS giả lập.

```bash
export COMPOSE_PROJECT_NAME=citibike-itest
export COMPOSE_FILE=docker-compose.yml:tests/integration/poller-shutdown.compose.yml
export GBFS_MOCK_CONTROL_DIR=$(mktemp -d)
# export MINIO_API_PORT=59000 MINIO_CONSOLE_PORT=59001   # nếu 9000/9001 đã bị chiếm
docker compose --profile pipeline build gbfs-poller
docker compose --profile pipeline up -d --wait kafka minio kafka-init minio-init gbfs-mock
python -m unittest tests.integration.test_poller_shutdown -v
docker compose --profile pipeline down -v
```

Mỗi lần polling phải **hoàn tất** (Kafka đủ mọi trạm, raw trên MinIO, thư mục đã
xóa) hoặc **được giữ lại** (thư mục còn `raw.json` để `--replay`); không có trạng
thái nào khác.

| Test | Kịch bản | Kết quả đo được |
|---|---|---|
| `test_1` | SIGTERM khi GBFS đang trả lời chậm (10 s) | Dừng sau ~12 s, exit 0, cả hai feed hoàn tất |
| `test_2` | SIGTERM khi GBFS treo quá timeout (cần ~93 s nếu retry đủ) | Dừng sau ~30 s, exit 0, không có dữ liệu ghi dở |
| `test_3` | SIGTERM khi Kafka treo | Dừng sau ~29 s, exit 0, hai lần polling được giữ lại; `--replay` đưa về hoàn tất |
| `test_4` | SIGKILL khi MinIO treo (đã gửi Kafka) | Exit 137, hai lần polling được giữ lại |
| `test_5` | Tạo lại container (`up --force-recreate`) | Thư mục giữ lại vẫn còn (volume `gbfs-spool`), và `--replay` trong container mới đưa chúng về hoàn tất. Bỏ volume thì test này fail |

Thời gian chạy khoảng 2,5 phút. Trước khi sửa, `test_2` (dừng sau ~92 s) và `test_5`
(mất thư mục giữ lại) đều fail.

### Mất hoặc trùng dữ liệu sau sự cố (INF-04)

`test_ha_recovery.py` dựng pipeline thật với GBFS giả lập trong một Compose project
riêng (`ha.compose.yml`: image, subnet và cổng riêng; chạy cạnh stack dev được nếu còn
khoảng 7 GB RAM), rồi đối chiếu bằng cách đọc thẳng Kafka, Iceberg (qua Trino) và
PostgreSQL, không dùng số đếm của job. Cần `infra/python/requirements.txt` trên host.

```bash
export COMPOSE_PROJECT_NAME=citibike-ha-itest   # tên khác *-itest bị từ chối
python -m unittest tests.integration.test_ha_recovery -v   # tự xóa project và volume khi xong; HA_KEEP=1 để giữ lại
```

| Kiểm tra | Nội dung |
|---|---|
| Không mất | Mỗi lần polling có `raw.json` đã hoàn tất hoặc được giữ lại (như `test_poller_shutdown.py`); mọi message trong log Kafka có trong Bronze, đúng vị trí, timestamp và nội dung |
| Không trùng | Bronze không lặp vị trí Kafka, Silver không lặp `(station_id, poll_id)` và có đúng các khóa trong Kafka; PostgreSQL bằng Silver mới nhất (`latest_state_reconcile.sh`) |

| Kịch bản | Sự cố | Kết quả phải đạt |
|---|---|---|
| `test_1` | Không có | Không mất, không trùng, không lần polling nào bị giữ lại |
| `test_2` | Process broker Kafka chết đúng lúc poller đang gửi (`kill -SEGV 1` trong container); test kiểm Docker đã restart container | Như trên. Producer chỉ chờ 30 giây (`message.timeout.ms`) và cần thời gian kết nối lại (đã gặp: Kafka trở lại sau 28 giây vẫn có một lần polling bị giữ lại), nên sau khi Kafka crash luôn chạy lệnh replay dưới đây; không có gì bị giữ thì lệnh không làm gì |
| `test_3` | Kafka bị kill giữa một lần polling, dừng 90 giây rồi được chạy lại (`docker compose start kafka`) | Ít nhất một lần polling được giữ lại; một lệnh replay (dưới đây) đưa tất cả về hoàn tất trong khi poller vẫn chạy. Test còn giả lập một lần replay chết ngay sau khi Kafka xác nhận, để mọi message của các lần polling đó được gửi hai lần; sau đó vẫn như trên |
| `test_4` | MinIO bị kill, dừng 90 giây rồi được chạy lại | PostgreSQL vẫn nhận dữ liệu mới trong lúc MinIO mất; Spark tự chạy tiếp; cùng lệnh replay đó đưa file raw còn thiếu lên MinIO |
| `test_5` | MinIO treo 180 giây (`docker compose pause`): nhận kết nối nhưng không trả lời | Như `test_4` |
| `test_6` | Iceberg catalog bị kill, dừng 90 giây rồi được chạy lại | Spark dừng, Docker restart nó đến khi catalog trở lại; không cần lệnh nào sau khi catalog chạy lại |
| `test_7` | Process Spark worker chết, kéo theo executor của job đang chạy | Docker restart worker; Spark tự chạy tiếp, không cần lệnh nào |
| `test_8` | Process Spark master chết | Docker restart master; master đọc lại job đang chạy từ thư mục recovery (`SPARK_MASTER_OPTS` trong `docker-compose.yml`), Spark tự chạy tiếp, không cần lệnh nào |
| `test_10` | Mọi container bị kill cùng lúc khi đang polling, rồi chạy lại sai thứ tự và không chờ nhau (như khi máy khởi động lại: Docker không xét `depends_on`) | Mọi service tự chạy tiếp; lệnh replay dưới đây cho lần polling bị cắt ngang |
| `test_11` | Mất volume PostgreSQL; tạo lại bằng `docker compose up -d postgres` | Kafka offset của consumer không bị lùi; lần polling kế tiếp có đủ mọi trạm nên bảng đầy lại. Trạm không còn trong feed không trở lại, `opened_at` của cảnh báo tính lại từ lúc phục hồi |

Sau sự cố, test đo từ ngoài và in ra: Kafka xác nhận một lần ghi trong 60 giây, PostgreSQL
có dữ liệu mới thu thập từ khi broker chạy lại trong 240 giây, Silver trong 10 phút. Đồng
hồ tính từ lúc phát lệnh kill (`test_2`) hoặc lệnh `start`/`unpause` (các test sau); hai số sau gồm cả
thời gian chờ lần polling kế tiếp (tối đa 60 giây).

Lệnh gửi lại mọi lần polling bị giữ lại, cũ trước mới sau, chạy được khi poller đang chạy:

```bash
docker compose --profile pipeline exec gbfs-poller sh -c "find /app/data/gbfs -name raw.json -mmin +3 -printf '%T@ %h\n' | sort -n | cut -d' ' -f2 | xargs -r -n 1 python -m ingestion.gbfs.poller --replay"
```

`-mmin +3` bỏ qua lần polling đang xử lý (dưới 2 phút), nên chờ hơn 3 phút sau khi Kafka
hoặc MinIO chạy lại rồi mới chạy lệnh. Mỗi thư mục một process: thư mục không replay được (feed lỗi)
không chặn các thư mục sau, và lệnh thoát với mã khác 0. Không chạy hai lệnh này cùng lúc.

`test_9` cố tình xóa một dòng Bronze, nhân đôi một dòng Bronze/Silver, sửa một dòng
PostgreSQL và yêu cầu từng lỗi phải bị báo. Test này chạy cuối (`test_10`, `test_11` xếp trước
`test_1` theo tên). Kịch bản sự cố mới dùng `self.scenario(fault=...)`. Phần so sánh và việc từ chối project khác
được kiểm không cần Docker trong `tests/unit/test_ha_oracle.py`. Cả bộ mất khoảng 75 phút.
Trên GitHub: workflow `integration`, chạy tay với `ha_recovery` (không chạy hằng đêm), chia
bốn job song song `kafka`, `storage`, `spark` và `stack` theo tên test.

## BAT-12 Silver Data Quality

Chạy toàn bộ `tests/batch` trong một process bằng lệnh ở trên để có Bronze/Silver
regressions. Chỉ chạy bảy acceptance tests mới bằng:

```bash
docker run --rm -v "$PWD":/opt/project:ro -w /opt/project --entrypoint bash apache/spark:3.5.6 -c '
  export PYTHONPATH=/opt/project:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip)
  export PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3 PYTHONDONTWRITEBYTECODE=1
  python3 -W ignore::ResourceWarning -m unittest tests.batch.test_silver_quality -v'
```

Tests dùng Bronze/Silver jobs thật, temporary Iceberg catalog và fixtures hiện có;
không mock Spark/Iceberg. Oracle kiểm tra từng source occurrence, không chỉ counts.
E2E Silver được mở rộng với `bat12_check.py`: capture publication đã pin snapshot,
đối soát và so mọi business column qua rerun/recovery; script compare chạy được
trên host không cần PySpark. Vẫn giữ actual SIGKILL, source-provenance refusal
và Spark→REST/MinIO→Trino checks.

Chi tiết test names, inputs/expectations, commands, actual evidence và giới hạn:
[BAT-12 handover](../docs/bat12-handover.md).

## STR-12 acceptance và evidence

Ngoài bảy scenarios `test_spark_recovery`, chạy acceptance cho cả hai feed và
bốn query bằng `python -m unittest tests.integration.test_str12_acceptance -v`.
Test mới dùng SIGKILL thật sau Iceberg commit trước checkpoint completion;
four-query restart giữ query IDs, xử lý events trong downtime và đối chiếu toàn bộ
business content với producer delivery receipts qua oracle độc lập.

Chỉ chạy trên Compose project riêng kết thúc `-itest`. Test kiểm tra ownership
của containers/volumes trước fault injection; checkpoints/tables/topics mang UUID.
Đặt `STR12_LOG_DIR` để giữ Spark logs, `STR12_EVIDENCE_DIR` để giữ before/after
captures. Không dùng dev checkpoints hoặc reset volumes. Oracle negative controls
được discover trong `tests/unit/test_str12_oracle.py`.

Workflow `.github/workflows/str12.yml` chạy riêng stack tối thiểu và reject mọi skip;
artifact `str12-recovery-evidence` giữ logs/captures kể cả khi fail. Candidate chưa
push không có hosted PASS. Phạm vi, commands, reconciliation và evidence:
[STR-12 handover](../docs/str12-handover.md).

Latest-state recovery probes dùng IPv4 để khớp listener Compose publish trên
`127.0.0.1`; cleanup khóa parent rows, xóa child alerts trước stations trong cùng
transaction, chỉ với prefix của run hiện tại. Không đổi alert policy hoặc schema.

## AIR-02 development validation

Pure contracts, launcher, resource, and HTTP tests remain in `tests/unit`, so the
existing Python CI unit discovery continues to run without installing Airflow.
Tests requiring real Airflow 2.10.5 are in `tests/airflow` and run in the separate
mandatory `air02 / airflow-unit` job. Both suites reject skipped tests; the
Airflow job also rejects empty discovery. Spark suites and their runtime images
remain unchanged.

See [AIR-02 Airflow validation](airflow/README.md) for the exact isolated
container command, temporary SQLite metadata setup, pure unit command, and
existing Ruff rules. These are development validation commands; runtime and
real-data acceptance require separate evidence.
