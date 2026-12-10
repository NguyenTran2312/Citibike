# Latest State Consumer — STR-05

`latest_state_consumer.py` đọc `gbfs.station_status` và giữ một dòng
mới nhất cho mỗi trạm trong `public.station_status_latest`.

## Chạy

```bash
docker compose --profile pipeline up -d latest-state-consumer
docker compose logs -f latest-state-consumer
```

## Cách xử lý từng message

| Tình huống | Xử lý | Commit offset |
|---|---|---|
| Message hợp lệ | UPSERT; chỉ ghi đè khi `collected_at` mới hơn | Sau khi PostgreSQL commit |
| Sai schema, không phải JSON, value rỗng | Gửi sang `gbfs.invalid` (`CONSUMER_VALIDATION_ERROR`) | Sau khi broker xác nhận message invalid |
| UPSERT bị PostgreSQL từ chối (`DataError`, `IntegrityError`) | Gửi sang `gbfs.invalid` (`DATABASE_REJECTED`) | Như trên |
| Ghi cảnh báo sau UPSERT thất bại | Rollback cả trạng thái và cảnh báo, dừng consumer | Không commit |
| Mất kết nối PostgreSQL hoặc Kafka, gửi `gbfs.invalid` thất bại | Consumer dừng với lỗi | Không commit |

Message invalid theo đúng contract 5 trường của `gbfs.invalid`.
Vị trí gốc nằm trong Kafka headers `source_topic`, `source_partition`,
`source_offset`.

## Phục hồi khi lỗi

Luồng xử lý message không tự retry kết nối. Compose đặt `restart: unless-stopped`,
nên Docker khởi động lại với độ trễ tăng dần (100 ms, nhân đôi, tối đa
1 phút) cho tới khi PostgreSQL hoạt động lại. Offset chưa commit được
đọc lại; UPSERT bỏ qua observation không mới hơn nên đọc lại không làm
sai dữ liệu.

SIGTERM (`docker stop`) và Ctrl+C dừng vòng lặp sau message hiện tại,
đóng Kafka consumer, rồi dừng và join luồng quét STALE. Luồng quét vẫn
chạy trong lúc Kafka commit/close đang chờ. Compose cho phép 120 giây
để hoàn tất việc dừng; không đổi timeout hoặc cách commit Kafka.

## Kiểm thử

```bash
python -m unittest tests.unit.test_gbfs_latest_state_consumer -v
```

Integration test với Kafka và PostgreSQL thật (PostgreSQL dừng/chạy lại,
consumer bị kill, replay, out-of-order, message hỏng): xem `tests/README.md`,
mục Latest State Consumer.

## STR-05b — Cảnh báo trạng thái trạm

Consumer cập nhật `LOW_BIKES`, `EMPTY` và `UNAVAILABLE` trong cùng
transaction với trạng thái trạm. Chỉ bản ghi mới hơn được chấp nhận mới
thay đổi cảnh báo. Cả ba loại dùng `collected_at` và giữ nguyên
`opened_at` khi cảnh báo tiếp tục.

- `LOW_BIKES` mở khi số xe nằm trong khoảng từ 1 đến `LOW_BIKES_THRESHOLD`, mặc định 2.
- `EMPTY` mở khi còn 0 xe và trạm vẫn cho thuê.
- `UNAVAILABLE` mở khi ít nhất một trong ba cờ `is_installed`,
  `is_renting`, `is_returning` là `false`.
- `STALE` được quét lúc khởi động và mỗi 30 giây, kể cả khi Kafka im lặng.
  Cảnh báo mở khi `now() - last_reported` vượt `STALE_AFTER_SECONDS`,
  mặc định 180 giây. `STALE` dùng giờ PostgreSQL tại lượt quét.

Lượt quét chạy trên luồng `stale-sweep`, với kết nối PostgreSQL riêng
(`application_name=citibike-stale-sweep`), autocommit và transaction riêng
cho mỗi lượt, isolation `READ COMMITTED`. SQL tiếp tục khóa các dòng trạm
theo thứ tự `station_id` trước khi cập nhật cảnh báo. Kafka poll, quarantine,
commit và close không chặn lịch quét.

Lỗi quét được rollback, ghi log kèm traceback, đóng kết nối và thử lại
sau 5 giây với kết nối mới. Kết nối quét có connect timeout 10 giây,
statement timeout 10 giây và lock timeout 5 giây. Log `STALE sweep committed`
ghi mỗi lượt thành công; lỗi kết thúc luồng được ghi `CRITICAL` ngay lập tức
và truyền ra consumer khi luồng chính trở lại sau lời gọi Kafka. Khi
PostgreSQL không hoạt động hoặc khóa kéo dài, không đảm bảo lượt quét
commit đúng hạn; các lỗi vẫn được ghi log và thử lại.

Các chính sách A1–A6 đã được chủ sở hữu xác nhận **ACCEPTED ngày 2026-12-10**;
xem bảng quyết định tại `docs/contracts.md`, mục 1.7. Remediation không đổi code
chính sách: NULL không mở STALE và không chứng minh freshness; thời gian tương lai
chưa stale cho tới khi vượt ngưỡng, nên clock skew có thể che khuất dữ liệu cũ;
`collected_at` bằng nhau giữ observation đã lưu. Cảnh báo stock dùng `collected_at`,
còn STALE dùng thời gian PostgreSQL tại lượt quét.

Xem cảnh báo đang mở trong PostgreSQL:

```sql
SELECT station_id, alert_type, opened_at, updated_at
FROM public.active_alerts
ORDER BY updated_at DESC
LIMIT 30;
```

Chạy lại bài kiểm thử khi service `postgres` đã chạy:

```bash
docker compose --profile pipeline run --rm --no-deps -T \
  -e LOW_BIKES_THRESHOLD=2 \
  latest-state-consumer python - < tests/integration/check_stock_alerts.py
```

Regression độc lập dùng Python 3.11 và dependencies trong
`infra/python/requirements.txt`, PostgreSQL 16.6 và Kafka 3.9.1:

```bash
# Chỉ dùng hạ tầng test riêng; tài khoản PostgreSQL cần quyền CREATE DATABASE.
export ACTIVE_ALERTS_TEST_ISOLATED=1
export ACTIVE_ALERTS_TEST_DSN=postgresql://USER:PASSWORD@TEST_HOST/TEST_DB
export ACTIVE_ALERTS_TEST_KAFKA=TEST_KAFKA:9092
export PYTHONPATH=.
python -m unittest discover -s tests/unit -v
python -m unittest discover -s tests/integration -p test_active_alerts.py -v
python tests/integration/check_stale_kafka_failure.py
python tests/integration/check_stale_idle.py
```

Workflow `.github/workflows/active-alerts.yml` chạy các regression tích hợp
trên mỗi PR với service containers riêng; unit regression được discover
bởi workflow `ci.yml` hiện có. Mỗi test tích hợp tạo/xóa database riêng,
không reset topic/offset/volume chung. Bài timeout dùng TCP blackhole riêng
và Kafka commit thật, nhưng thời điểm giao message được mô phỏng; bài idle
dùng Kafka thật cho toàn bộ đường đi message và SIGTERM thật.
