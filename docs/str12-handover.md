# STR-12 — Streaming Recovery, Replay và Idempotency

**Focused independent re-review: GO for commit and PR creation.** F1/F2 resolved; F3 resolved for fresh executions; no blocking findings/material regression. [Acceptance, retention and provenance](evidence/str12/2026-12-11-remediation/README.md). Hosted exact candidate PENDING; Project Owner approval is still required before merge/Issue#14 closure.

Issue [#14](https://github.com/NguyenTran2312/Citibike/issues/14), vẫn OPEN khi audit.
Base đã fetch: `007f060ccc18398e62fb5ed1e0bbf13a86b6638b` (main sau PR #47).
Branch: `test/str-12-streaming-recovery`. Đây là candidate để independent review;
không có quyền suy ra official acceptance hoặc đóng issue.

Kết quả thực thi, acceptance matrix, source fingerprints và manifest nằm tại
[fresh evidence](evidence/str12/2026-12-11-remediation/README.md) và [historical boundary](evidence/str12/2026-12-10/README.md). Các kết quả lịch sử trong
`streaming/README.md` được giữ nguyên và không được coi là lần chạy candidate này.

## Phạm vi và trạng thái ban đầu

Issue chỉ yêu cầu "Test Spark crash/restart, replay và idempotent Iceberg writes";
không có comments bổ sung. Contract chi tiết là `docs/contracts.md` 2.3.4–2.4,
với grain/validation tại 1.4, 1.5, 1.8. PR #42 đã merge implementation và bảy
recovery scenarios. Historical local 7/7 tại `32d253b` chưa phải current-main evidence.
PR #44 sửa PostgreSQL crash helper và diagnostics; nó không hoàn tất hosted Spark
STR-12. PR #46 là Active Alerts, giữ nguyên implementation đã accept. PR #47
hoàn tất BAT-12 và cung cấp quy ước curate evidence được tái sử dụng ở đây.

Gap quan trọng: recovery suite chủ yếu so counts/keys, status-only; cửa sổ sau
sink commit được mô phỏng bằng xóa commit marker trong checkpoint test; chưa có
runtime evidence cho cả bốn query, source events trong downtime và đủ business
content. Hosted integration gần nhất thành công nhưng vẫn skip bước STR-12.

## Kiến trúc và checkpoint ownership

```mermaid
flowchart LR
  KS[Kafka station_status] --> BS[Bronze status]
  KI[Kafka station_information] --> BI[Bronze information]
  BS --> SS[Silver status]
  BI --> SI[Silver information]
  KS --> PY[Python latest-state consumer]
  PY --> PG[PostgreSQL latest state + alerts]
```

Spark không ghi PostgreSQL. Hai nhánh Kafka có tiến độ/commit độc lập.
Service `spark-streaming` chạy một application với bốn Structured Streaming queries:

| Query | Source → sink | Checkpoint của service |
|---|---|---|
| `gbfs_status_bronze` | Kafka status → `bronze.gbfs_status` | `s3a://checkpoints/status-history/` |
| `gbfs_information_bronze` | Kafka information → `bronze.gbfs_station_information` | `s3a://checkpoints/information-history/` |
| `gbfs_status_silver` | Bronze status → `silver.gbfs_status` | `s3a://checkpoints/silver-status/` |
| `gbfs_information_silver` | Bronze information → `silver.gbfs_station_information` | `s3a://checkpoints/silver-information/` |

`--checkpoint-dir <root>` tạo bốn subdirectories `status`, `information`,
`silver_status`, `silver_information`. Test dùng root và bảng riêng theo UUID;
không sử dụng checkpoint/table của service dev. `metadata` giữ query ID qua restart;
`offsets/<batch>` giữ source end offsets đã lên kế hoạch; `commits/<batch>` xác nhận
micro-batch hoàn tất. Silver offset trỏ Iceberg snapshot/position, không phải Kafka.

Execution acceptance dùng Spark thật trong container: legacy/post-commit jobs ở
`local[*]`, four-query job ở `local[2]` với trigger 2 giây để có bounded test. Kafka,
MinIO và Iceberg REST là services thật, tách biệt theo project. Default service
vẫn là standalone master/worker với trigger 5 phút; không claim benchmark latency,
worker-failure recovery hoặc Docker tự restart toàn service từ các process tests này.

Spark không commit Kafka consumer-group offsets. `groupIdPrefix` chỉ phục vụ
identity/logging; recovery phải xét checkpoint và `StreamingQueryProgress`.
`startingOffsets=earliest` chỉ có tác dụng với checkpoint mới; checkpoint hiện có
quyết định lần restart. Kafka giữ dữ liệu 7 ngày, 3 partitions/topic, RF1;
`failOnDataLoss=true` dừng thay vì âm thầm bỏ khoảng offset đã mất.

## Recovery experiment và oracle

Giữ bảy scenarios có sẵn: 100 messages; mô phỏng post-commit replay; SIGKILL trước/
trong append và MERGE; completed checkpoint no-op; MinIO pause; snapshot expiry và
Silver rebuild; replay sau compaction/expiry của snapshot đã commit.

Hai acceptance tests mới bổ sung:

1. **Genuine post-commit crash cho cả hai feed và hai layer.** Test-only driver
   gọi synchronous Iceberg append/MERGE thật, rồi tự nhận SIGKILL trước khi callback
   trả về. Không thêm hook vào production. Evidence phải có marker sau commit,
   nonzero exit, persisted rows đọc được và planned offset chưa có commit marker.
   Chạy lại cùng checkpoint, yêu cầu exact pending batch được commit với cùng query identity/source boundary, rồi so toàn bộ persisted rows. Bronze replay không thêm
   snapshot; Silver được phép tạo snapshot no-op nhưng không đổi rows.
2. **Bốn query cùng application.** Gửi 100 valid messages/feed; chờ progress có
   input của đủ bốn query; capture sinks, snapshots, metadata, offsets và commits;
   SIGKILL đúng driver có checkpoint root của run. Trong downtime gửi mỗi feed
   bảy occurrences: exact replay, newer poll, older poll, same-key changed payload,
   same-values new poll, validation-invalid và malformed JSON. Restart cùng root,
   chờ đủ bốn query hoàn tất; so query IDs, source offset ranges và toàn bộ dữ liệu.

Oracle `tests/integration/str12_oracle.py` không import production validators hay
Spark transforms. Expected results xuất phát từ fixture literals và Kafka producer
delivery receipts (topic/partition/offset/key/raw/timestamp), với valid/invalid
labels xác định trước. Timestamp nghiệp vụ cố định; Kafka CreateTime dùng thời gian
hiện tại để fixture không bị retention loại trong test kéo dài. Oracle sau remediation so Bronze station_id/poll_id/collected_at/error class và diagnostic semantics, mọi Silver business/nested/source fields. Không dự đoán processing clock cố định; Silver.bronze_ingested_at phải khớp corresponding Bronze occurrence. Replay comparison còn so các persisted processing
clocks để phát hiện update ngoài ý muốn.

Reconciliation dự kiến cho mỗi feed ở four-query scenario:

```text
107 Kafka occurrences = 107 Bronze rows
105 valid occurrences = 103 Silver observations + 2 duplicates removed
2 invalid occurrences remain in Bronze and are filtered from Silver
```

Bronze giữ hai source occurrences khác offset dù business key giống nhau. Silver
giữ một observation `(station_id,poll_id)`; đã commit thì không cập nhật winner.
Older **different poll** vẫn phải có trong lịch sử Silver. PostgreSQL latest state
giữ observation mới nhất theo `collected_at`, nên semantics khác lịch sử.

Oracle negative controls từ chối missing Bronze/Silver rows, equal-count duplicate
substitution, duplicated business rows, nested-content mutation, wrong lineage và
wrong source clock. Không chỉ dựa vào count hoặc hash do production tự tính.

## PostgreSQL và historical nightly incident

PostgreSQL là regression boundary STR-05/06/05b, không yêu cầu reimplement trong #14.
Suite hiện có query database thật, kiểm old/replay, `xmin`, offset không commit khi
PG down, Docker restart sau SIGKILL, partition owner mới và quarantine.

Audit phân biệt ba incidents:

- Các run cũ trước PR #44 không giữ `recovery.log`: exec-137 race chỉ là suspected
  historical cause; không thể kết luận hồi tố.
- Run `47589488261`: retained traceback là `TimeoutError` khi AdminClient describe
  partition owners, sau consumer crash đã được chứng minh; không phải Spark failure.
- Run `48225063187`: retained traceback `_DESTROY_BROKER` tại test_5 watermark
  probe; trước đó có IPv6 `localhost` connection refusals. Local regression đã tái
  hiện đúng operation/error với pinned confluent-kafka 2.16.1. Test probes được pin
  IPv4 để khớp Compose listener chỉ publish trên `127.0.0.1`; không đổi broker hay
  production client. Không khẳng định đã chứng minh internal librdkafka root cause
  hoặc broker thật sự bị destroy. Recovery assertions được giữ nguyên.

Local regression còn phát hiện cleanup FK failure: alert rows tham chiếu test
stations. Cleanup khóa đúng parent rows theo thứ tự station_id, xóa child alerts
trước parents trong một transaction, và chỉ dùng prefix của run hiện tại. Không
đổi schema, STALE worker hay policy A1–A6. Các lỗi infrastructure rộng hơn vẫn thuộc
#35; không mở rộng STR-12 thành HA project.

## Cách tái hiện

Chạy bash/WSL/Linux từ root của checkout. Dùng project mới và ports chưa dùng;
không reset volumes hoặc dùng checkpoint dev. Với Windows checkout, bảo đảm `.sh`
ở LF (`core.autocrlf=input` khi checkout riêng); đây là runtime checkout issue,
không phải production patch. Pinned host dependencies dùng Python 3.11:

```bash
python3.11 -m venv /tmp/str12-review-venv
source /tmp/str12-review-venv/bin/activate
pip install confluent-kafka==2.16.1 'psycopg[binary]==3.2.6' ruff==0.8.4
export COMPOSE_PROJECT_NAME=citibike-str12-review-itest
export KAFKA_PORT=59492 MINIO_API_PORT=59400 MINIO_CONSOLE_PORT=59401
export ICEBERG_REST_PORT=58481 SPARK_UI_PORT=58401 POSTGRES_PORT=55484
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:59492
export STR12_LOG_DIR=$(mktemp -d) STR12_EVIDENCE_DIR=$(mktemp -d)
docker compose up -d --build kafka kafka-init minio minio-init iceberg-rest catalog-init spark-master
for service in kafka-init minio-init catalog-init; do
  container=$(docker compose ps -aq "$service")
  test -n "$container" && test "$(docker wait "$container")" = 0 || exit 1
done
python tests/integration/str12_run.py --output "$STR12_EVIDENCE_DIR/provenance" --timeout-seconds 6240 -- python -m unittest tests.integration.test_spark_recovery tests.integration.test_str12_acceptance -v
python -m unittest tests.unit.test_str12_oracle tests.unit.test_str12_review_regressions tests.unit.test_str12_run -v
```

Để chạy riêng scenario mới, dùng
`tests.integration.test_str12_acceptance.StreamingAcceptanceTest.<method_name>`.
Acceptance tests mới giữ resource và captures để inspect; legacy suite chỉ tự
cleanup topic/table/checkpoint riêng của nó. Chọn project/UUID khác cho lần sau.
Không xóa volumes. Dừng đúng project bằng `docker compose --profile '*' stop`
sau khi hoàn tất. PostgreSQL regression trên cùng isolated project:

```bash
docker compose --profile pipeline up -d --no-build postgres latest-state-consumer
python -m unittest tests.integration.test_latest_state_recovery -v
```

Full Python và Streaming Spark commands giữ nguyên như `tests/README.md`/`ci.yml`.
Ruff: `ruff check --no-cache --select E9,F63,F7,F82 .`; shell: `bash -n` mọi script;
Compose: `docker compose --profile '*' config -q`; workflow: `actionlint`.
Candidate không đổi Batch hoặc shared production infrastructure; Batch Spark rerun
không phải gate do thay đổi này, unit regression vẫn gồm Trip History.

## Hosted CI và review gate

`.github/workflows/str12.yml` tạo riêng stack tối thiểu, chạy recovery + acceptance
với no-skips gate, upload raw progress, checkpoint/offset, sink captures và logs
kể cả khi fail. Chạy trên PR có path liên quan hoặc workflow_dispatch; không phụ
thuộc nightly PostgreSQL gate. Existing nightly optional STR-12 step được giữ.

Candidate chưa push hoặc mở PR; hosted candidate execution là **PENDING**.
Latest success `48500905890` chạy trên `e462fa3`, và skip Spark STR-12: không thể dùng
để claim hosted PASS cho candidate hoặc main sau PR #46/#47.

## Giải thích kỹ thuật để bảo vệ milestone

- **Checkpointing:** lưu query identity, source offsets và batch commits bền vững
  trên MinIO. Checkpoint không phải backup dữ liệu Kafka; offset bị retention xóa
  vẫn không thể tự phục hồi chỉ từ checkpoint.
- **At-least-once:** crash sau sink commit nhưng trước progress commit có thể đọc
  lại micro-batch. Producer idempotence không ngăn mọi logical replay qua restart.
- **Idempotency:** áp dụng cùng input nhiều lần không thay đổi business result.
  Bronze anti-join theo Kafka position/timestamp; Silver insert-only MERGE theo
  observation key; PostgreSQL strict-newer UPSERT theo station key.
- **Exactly-once effect:** được chứng minh cho tested per-query/per-sink result
  dưới single-writer và retention assumptions; không suy ra từ `foreachBatch` hoặc
  Iceberg ACID riêng lẻ. Bronze logical source duplicates vẫn được giữ.
- **Eventual convergence:** query/sink có thể lệch tiến độ trong downtime rồi hội
  tụ sau replay. Không có transaction chung giữa bốn Iceberg tables và PostgreSQL.

## Giới hạn còn lại

Single-host, Kafka RF1, một writer mỗi bảng/checkpoint. Không kiểm concurrent
writers, power loss, disk corruption, nhiều host HA hay cross-sink atomic publication.
MinIO outage có thể cần kill/restart thủ công; không claim automatic liveness.
Bronze snapshot retention phải đủ cho Silver; expiry cần explicit rebuild với
checkpoint mới. Silver pruning dựa giả định poller giữ `collected_at` khi replay;
same key bị sửa clock lệch hơn một ngày nằm ngoài accepted source assumption.
Migration từ old Iceberg native streaming sink và millisecond-collision rebuild
handoff không có real-stack scenario riêng. Hosted PASS và independent technical
approval chưa được suy ra từ local test PASS.


## Independent acceptance và finalization

Focused independent review:23 relevant unit tests PASS;60 negative controls reject;12 original+12 fresh captures reconcile; batch17 controls PASS; four genuine crash/replay executions and source provenance inspected. Reviewer did not rerun real-stack. No blocking finding or material regression; GO commit/PR. Không cộng23 overlapping tests hoặc controls vào fresh207=205 unit+2 acceptance. Không cần comprehensive review mới trừ khi executable behavior thay đổi.

Final curation validation: **PASS**. Giữ76 original evidence files, archive-only73 theo retention plan; supplemental archive chứa exact bytes của toàn bộ166 candidate files trước khi chỉnh metadata. Cả hai original raw archives giữ nguyên.17 historical fixture paths và primary runtime proof giữ trong Git. [Retention, archive receipt, manifests và final validation](evidence/str12/2026-12-11-remediation/README.md). Reviewed executable/test/workflow fingerprints không đổi; không rerun toàn bộ local real-stack suite chỉ vì curation.

Historical7 recovery/58 Streaming Spark/5 PG không rerun; original261 không phải fresh count. Historical4005.036s không verified continuous wall benchmark; log gap53058.4s (~14h44m) chưa rõ nguyên nhân. Fresh acceptance unittest1763.364s, actual wall1764.071s.

Branch `test/str-12-streaming-recovery`, reviewed base `007f060ccc18398e62fb5ed1e0bbf13a86b6638b`; exact committed identity sẽ được ghi ở PR head và Actions artifacts. Không force-push/main push. Dùng `Refs #14` theo precedent PR#47; không tự close Issue#14. CI command104min/step105/job130, artifacts/diagnostics giữ khi failure. Hosted exact candidate **PENDING** cho đến khi kiểm chứng run thực tế. Merge và issue closure chưa được authorized.

Staged source/docs whitespace checks pass. Seven existing unittest progress-line spaces in three byte-exact evidence logs are preserved and verified against focused-review hashes; CRLF is recognized as a line ending. These documentary exceptions do not alter or suppress executable test failures.
