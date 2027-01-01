# Citi Bike Big Data — Data & Infrastructure Contracts

> **Mục đích:** Tài liệu thống nhất cách trao đổi dữ liệu và vận hành các module Batch, Streaming, Storage và Analytics trước khi tích hợp.
>
> **Phạm vi:** Môi trường phát triển local bằng Docker Compose; các mục tiêu High Availability (HA) được ghi riêng, **không đồng nghĩa cấu hình local hiện tại đã đạt HA**.
>
> **Trạng thái tài liệu:** Bản sắp xếp lại từ ghi chú họp nhóm. Các mục chưa được xác minh hoặc chưa quyết định được đánh dấu **Đề xuất** / **Pending**; không tự động coi là đã chốt.

## Mục lục

1. [Data Contracts](#1-data-contracts)
2. [Infrastructure Contracts](#2-infrastructure-contracts)
3. [CI, kiểm thử và tiêu chí tích hợp](#3-ci-kiểm-thử-và-tiêu-chí-tích-hợp)
4. [Phân công và phụ thuộc giữa các thành viên](#4-phân-công-và-phụ-thuộc-giữa-các-thành-viên)
5. [Danh sách quyết định còn mở](#5-danh-sách-quyết-định-còn-mở)

---

## 1. Data Contracts

### 1.1. Trip History — Schema nguồn (13 trường)

**Phối hợp:** Khang (Batch) và Kien (Data Modeling / Data Quality).

| # | Trường nguồn | Kiểu dữ liệu tại đầu vào | Nullable |
|---:|---|---|---|
| 1 | Ride ID | `string` | Chưa quy định trong ghi chú |
| 2 | Rideable type | `string` | Có với 2013–2019 (L2 bên dưới); các năm khác chưa quy định |
| 3 | Started at | `string` | Chưa quy định |
| 4 | Ended at | `string` | Chưa quy định |
| 5 | Start station name | `string` | Có |
| 6 | Start station ID | `string` | Có |
| 7 | End station name | `string` | Có |
| 8 | End station ID | `string` | Có |
| 9 | Start latitude | `string` | Có |
| 10 | Start longitude | `string` | Có |
| 11 | End latitude | `string` | Có |
| 12 | End Longitude | `string` | Có |
| 13 | Member or casual ride | `string` | Có |

> Các kiểu dữ liệu trên phản ánh **schema đầu vào** trong ghi chú. Quy tắc chuyển kiểu ở Silver (ví dụ tọa độ) chưa được chốt tại đây.

#### File 2013–2019 (không có `ride_id` và `rideable_type`)

File gốc của các năm này có 15 cột cũ. `ingestion/trip_history/legacy.py` chuyển mỗi bản ghi sang 13 trường trên trước khi staging; ZIP raw của tháng vẫn giữ CSV gốc. Cách chuyển từng cột: `ingestion/trip_history/README.md`, mục "2013–2019".

**Trạng thái L1–L3:** Khang chốt ngày 2026-12-30, **có hiệu lực từ 2026-12-31** cho phần Batch (tải, staging, Bronze) của dữ liệu trước 2026, vì chưa có ai khác làm phần này. Kien (L1–L3) và Nguyen (L3) chưa xác nhận; có góp ý thì sửa quy tắc sau.

| ID | Quy tắc |
|---|---|
| L1 | `ride_id` được sinh: `legacy-` + 32 ký tự hex đầu của SHA-256 trên đủ 15 giá trị gốc (sau khi chuẩn hóa), nối bằng `0x1F`. **Không phải ID của Citi Bike.** Chạy lại cho cùng ID; bản ghi lặp giống hệt cả 15 giá trị có cùng ID và được dedup thông thường. Lọc các chuyến này bằng `ride_id LIKE 'legacy-%'` |
| L2 | `rideable_type` là `NULL` vì nguồn không có; không suy đoán loại xe |
| L3 | Stack dùng chung `citibike` chỉ nạp Trip History của năm 2026: phạm vi dự án là 2026-01 đến 2026-10 (`docs/scope.md`), DAG nhận tới 2026-12. Mọi năm trước 2026 (2013–2025) chạy ở Docker project riêng. Lý do: `check_infrastructure` của DAG báo lỗi khi Bronze có tháng ngoài 2026, và station ID 2013–2019 không khớp mapping hiện tại |

Đổi L1 sau khi đã nạp dữ liệu thì phải xóa manifest của các tháng đó, rồi chạy lại staging, Bronze và Silver.

#### Quy tắc dedup và xử lý xung đột `ride_id`

| Tình huống | Xử lý |
|---|---|
| Cùng `ride_id`, nội dung bản ghi giống nhau | Dedup thông thường. |
| Cùng `ride_id`, nội dung khác nhau | Lưu bản ghi gây xung đột vào **file/dataset riêng để audit**, không âm thầm gộp. |
| `start_station_id` hoặc `end_station_id` là `NULL` | **Giữ nguyên `NULL`**, không tự điền và không xóa hàng chỉ vì thiếu station ID. |

**Schema audit cho `ride_id` conflict:**

| Trường | Ý nghĩa |
|---|---|
| `ride_id` | Ride ID gây xung đột |
| `record_hash` | Dấu vân tay của nội dung bản ghi |
| `source_month` | Tháng dữ liệu nguồn |
| `source_file` | File nguồn chứa bản ghi |
| `row_number` | Số thứ tự bản ghi logic trong file nguồn, đánh số từ 1 sau header, bỏ qua dòng trống (cùng số bản ghi với `validate_csv`; giá trị đọc bằng reader CSV của Bronze). Không phải số dòng vật lý. |
| `detected_at` | Thời điểm phát hiện conflict |
| `conflict_fields` | Các trường khác biệt giữa các bản ghi cùng Ride ID |
| `resolution_status` | Trạng thái xử lý conflict |
| `resolution_reason` | Lý do hoặc kết quả xử lý |

**Đã chấp nhận D1–D2 (Khang; xác nhận do Project Owner cung cấp ngày 2026-12-10):** conflict không vào `silver.trips`; ghi vào bảng Iceberg `lakehouse.silver.trips_conflict_audit` với 9 cột trên và `resolution_status = EXCLUDED_FROM_SILVER`. `row_number` tính theo phương án A (đọc lại CSV staging của đúng generation Bronze đã load, xem `batch/README.md`). `conflict_fields`: mọi cột có giá trị khác nhau; NULL khác mọi chuỗi.

### 1.2. Timezone và Daylight Saving Time (DST)

**Timezone chuẩn:** `America/New_York`.

| Khoảng thời gian địa phương (năm 2026) | Quy tắc |
|---|---|
| Trước **08/03/2026 02:00** | UTC−5 |
| **08/03/2026 02:00–02:59** | Giờ địa phương không tồn tại do chuyển sang DST; cần đánh dấu **NONEXISTENT** khi gặp (tên thống nhất trong code; bản trước ghi cả INVALID). |
| Từ **08/03/2026 03:00** đến hết tháng 10 | UTC−4 |
| **01/11/2026 01:00–01:59** | Giờ địa phương lặp lại; có thể tương ứng UTC−4 hoặc UTC−5. Đánh dấu **AMBIGUOUS**, không tự chọn offset. |

**Ghi nhận từ dữ liệu đã kiểm tra:** Có **36 giá trị `ended_at`** trong khoảng `01:00–01:59` ngày 01/11/2026 được ghi nhận là ambiguous. Đây là số lượng quan sát trong ghi chú, không phải quy tắc chỉ áp dụng cho `ended_at`: cần kiểm tra cả `started_at` nếu nằm trong khoảng tương tự.

#### Chính sách theo tầng dữ liệu

| Tầng | Quy tắc |
|---|---|
| **Bronze** | Giữ `started_at` và `ended_at` ở dạng `string` để bảo toàn dữ liệu gốc. |
| **Silver** | Parse sang local timestamp; tạo các cột phục vụ phân tích như `start_date`, `start_hour`; đánh dấu ambiguous hoặc invalid. |
| **UTC** | Chỉ tạo UTC timestamp khi xác định được thời điểm chính xác; không suy đoán offset. |
| **Gold** | Tính số chuyến theo giờ địa phương New York; phải quy định cách xử lý thiếu timestamp/ambiguous. |

**Đã chấp nhận D3 (Khang; xác nhận do Project Owner cung cấp ngày 2026-12-10):** cột `trip_validity` trong `silver.trips` nhận `OK`, `ENDED_BEFORE_STARTED` (cả hai đầu chắc chắn và kết thúc trước khi bắt đầu), `UNCERTAIN` (một đầu rơi vào khoảng DST gap hoặc overlap), `UNPARSABLE` (không parse được). Không xóa dòng nào.

**Đã chấp nhận D4 (Khang):** trạng thái DST là NULL khi timestamp không parse được; xác nhận do Project Owner cung cấp ngày 2026-12-10.

### 1.3. Iceberg Silver — `silver.trips`

**Grain:** `1 dòng = 1 ride_id hợp lệ`.

| Cột | Mục đích |
|---|---|
| `ride_id` | Định danh chuyến xe; 2013–2019 là ID được sinh `legacy-…` (mục 1.1, L1) |
| `rideable_type` | Loại xe; `NULL` với 2013–2019 (mục 1.1, L2) |
| `started_at_local`, `ended_at_local` | Thời gian địa phương New York: Spark `TIMESTAMP_NTZ`, Iceberg `timestamp` (không kèm múi giờ) |
| `started_tz_status`, `ended_tz_status` | `OK`, `AMBIGUOUS`, `NONEXISTENT`, hoặc NULL nếu không parse được (mục 1.2) |
| `started_at_utc`, `ended_at_utc` | Thời điểm tuyệt đối (Spark `TIMESTAMP`, Iceberg `timestamptz`), chỉ có khi trạng thái là `OK` |
| `start_date`, `start_hour` | Ngày và giờ bắt đầu theo giờ địa phương |
| `start_station_id`, `end_station_id` | Trạm xuất phát và kết thúc (có thể NULL) |
| `member_casual` | Loại thành viên |
| `source_month`, `source_file` | Lineage: tháng và file CSV nguồn |
| `record_hash` | Hash nội dung bản ghi (dùng để dedup) |
| `silver_processed_at` | Thời điểm chạy job Silver |
| `trip_validity` | `OK`, `ENDED_BEFORE_STARTED`, `UNCERTAIN`, `UNPARSABLE` (mục 1.2) |

Triển khai: `batch/jobs/trips_silver.py`, ghi lại toàn bộ mỗi lần chạy; audit và `silver.trips` là hai commit Iceberg, cùng `citibike.silver-run-id` khi publish xong (trạng thái `COMPLETE`/`PARTIAL`/`UNKNOWN`, xem `batch/README.md`). Bên đọc phía sau chỉ chạy khi trạng thái là `COMPLETE` và không chạy song song với Silver; không có nhất quán giữa hai bảng cho bên đọc trực tiếp trong lúc publish. Số liệu tháng 2026-01 (1.816.391 dòng, 0 conflict) là của phiên bản trước khi đổi kiểu cột local sang `timestamp`; chưa chạy lại trên dữ liệu dev. Schema và tên cột Silver hiện tại đã được chấp nhận theo D5 (Khang; xác nhận do Project Owner cung cấp ngày 2026-12-10).

**Yêu cầu thực thi:** Spark Batch phải có logic dedup và kiểm tra Data Quality; việc ghi grain trong tài liệu **không tự bảo đảm** bảng thực tế không có duplicate.

### 1.4. GBFS — `station_status`

**Phối hợp:** Quan (Streaming) và Kien (Schema / Data Quality).

**Schema hiện thực:** Pydantic `ingestion/gbfs/schemas.py` (`StationStatusMessage`), xuất ra `ingestion/gbfs/json_schemas/station_status.schema.json` bằng `python -m ingestion.gbfs.export_schemas`. Spark đọc cùng message theo `streaming/utils/schemas.py` (`STATION_STATUS_SCHEMA`) và luật trong `streaming/jobs/gbfs_history.py` (`status_rules`). Test `tests/streaming/test_gbfs_history.py` (`test_matches_producer_json_schemas`, `test_types_match_producer_json_schemas`, `test_required_fields_are_enforced_by_spark_rules`) giữ hai phía khớp nhau về tên, kiểu và trường bắt buộc. Khi schema đổi, sửa mục này trong cùng PR.

**Message trên topic `gbfs.station_status`** (1 message = 1 trạm trong 1 lần polling):

```json
{
  "last_updated": 1794796800,
  "collected_at": "2026-11-16T02:40:00.123456Z",
  "poll_id": "station_status-3f2b8c1e-5d7a-4e0b-9c61-2a4f0e8d9b17",
  "schema_version": 1,
  "station_id": "abc",
  "num_bikes_available": 5,
  "num_docks_available": 12,
  "is_installed": true,
  "is_renting": true,
  "is_returning": true,
  "last_reported": 1794796740,
  "vehicle_types_available": [{"vehicle_type_id": "1", "count": 5}]
}
```

| Field | Kiểu JSON | Bắt buộc | Quy tắc | Ngữ nghĩa |
|---|---|---|---|---|
| `poll_id` | string | Có | Không rỗng; poller sinh `station_status-<uuid4>` | Một giá trị cho mọi trạm của một lần polling; giữ nguyên khi replay |
| `last_updated` | integer | Có | Epoch giây, `0 ≤ x ≤ 4102444800` | Thời điểm feed được sinh (metadata cấp feed) |
| `collected_at` | string | Có | RFC 3339, có timezone (UTC, `Z`) | Thời điểm poller nhận response; một giá trị cho cả lần polling; giữ nguyên khi replay |
| `schema_version` | integer | Không (producer luôn ghi) | `= 1` | Phiên bản message |
| `station_id` | string | Có | Không rỗng | Khóa Kafka |
| `num_bikes_available` | integer | Có | `≥ 0`; `NULL` bị đưa vào `gbfs.invalid` | — |
| `num_docks_available` | integer | Có | `≥ 0` | — |
| `is_installed`, `is_renting`, `is_returning` | boolean | Có | Nguồn gửi 0/1 hoặc boolean, message luôn là boolean | — |
| `last_reported` | integer | Có | Epoch giây, `0 ≤ x ≤ 4102444800` | Lần trạm báo cáo gần nhất; dùng cho STALE |
| `vehicle_types_available` | array hoặc `null` | Không | Mỗi phần tử: `vehicle_type_id` chuỗi không rỗng, `count ≥ 0` | — |

**Iceberg tables:** `lakehouse.bronze.gbfs_status`, `lakehouse.silver.gbfs_status` (Trino: `iceberg.bronze.gbfs_status`, `iceberg.silver.gbfs_status`); chi tiết ở mục 1.8.

**Grain / khóa logic:** `(station_id, poll_id)`.

**Quy tắc:**

- Lưu observation cho từng lần polling khác nhau, **kể cả khi trạng thái không đổi**.
- Nếu retry phát lại **cùng `(station_id, poll_id)`**, dedup để chỉ còn một observation logic.
- Message chỉ chứa các field ở bảng trên. Các field nguồn khác (ví dụ `num_bikes_disabled`, `num_docks_disabled`, `num_ebikes_available`) chỉ có trong raw JSON (mục 2.3.5). **Pending (mục 5):** Kien + Quan xác nhận tập field này; thêm field sau là thay đổi additive, nhưng dữ liệu trước đó chỉ backfill được từ raw JSON.
- `num_bikes_available = NULL`: hiện thực đang **reject** (producer và consumer gửi sang `gbfs.invalid`; Spark đánh dấu `VALIDATION_ERROR`). **Pending:** chờ Kien xác nhận (mục 5).
- Spark jobs xử lý dedup và có Data Quality tests kiểm chứng (`streaming/jobs/dq_checks.py`).

### 1.5. GBFS — `station_information`

**Mục tiêu:** Lưu dữ liệu thông tin trạm để liên kết với status, hiển thị dashboard và hỗ trợ mapping.

**Schema hiện thực:** `StationInformationMessage` trong `ingestion/gbfs/schemas.py`, xuất ra `ingestion/gbfs/json_schemas/station_information.schema.json`; phía Spark là `STATION_INFORMATION_SCHEMA` và `information_rules`.

| Field | Kiểu JSON | Bắt buộc | Quy tắc / mục đích |
|---|---|---|---|
| `poll_id` | string | Có | Không rỗng; poller sinh `station_information-<uuid4>`, **không dùng chung** với `station_status` |
| `last_updated` | integer | Có | Epoch giây, `0 ≤ x ≤ 4102444800` |
| `collected_at` | string | Có | RFC 3339, có timezone; một giá trị cho cả lần polling |
| `station_id` | string | Có | Không rỗng; join với station status; khóa Kafka |
| `name` | string | Có | Không rỗng; tên trạm trên dashboard |
| `lat`, `lon` | number | Có | `[-90, 90]`, `[-180, 180]`; không NaN/Infinity |
| `short_name` | string hoặc `null` | Không | Mapping với Trip History station ID |
| `capacity` | integer hoặc `null` | Không | `≥ 0` |
| `is_virtual_station` | boolean hoặc `null` | Không | Phân biệt trạm ảo/vật lý (nguồn hiện không gửi) |
| `region_id` | string hoặc `null` | Không | Field nguồn |
| `rental_uris` | object hoặc `null` | Không | `{android, ios, web}`, mỗi giá trị string hoặc `null` |
| `is_charging` | boolean hoặc `null` | Không | Field nguồn |

Message `station_information` không có `schema_version`.

**Polling:** Mỗi **24 giờ**, và một lần mỗi khi poller khởi động.

**Iceberg tables:** `lakehouse.bronze.gbfs_station_information`, `lakehouse.silver.gbfs_station_information` (mục 1.8).

**Grain (hiện thực):** `(station_id, poll_id)`; mỗi lần polling là một snapshot đầy đủ danh sách trạm, giữ nguyên như quan sát được. **Pending (mục 5):** Kien + Quan xác nhận grain/snapshot policy và có cần refresh giữa hai lần poll 24 giờ không.

### 1.6. Gold metrics và station mapping

- **Gold:** PR #63 D1 **ACCEPTED**, Project Owner xác nhận 2026-12-28: đếm lượt START/END đủ điều kiện theo giờ New York, giữ nhóm station NULL; xem [owner decisions](pr63-owner-decisions.md). Fixture và backend verification vẫn là gate kỹ thuật riêng.
- **Station mapping:** PR #63 D2–D4 **ACCEPTED**, Project Owner xác nhận 2026-12-28: exact textual short_name bridge, giữ unmatched/ambiguous; observed-history log không bảo đảm as-of; match rate 95% WARN. F1 partial-poll false removal phải được xử lý và kiểm chứng trước nghiệm thu; xem [policy](station_mapping_policy.md). Không coi owner decisions là technical acceptance hay quyền merge.

### 1.7. PostgreSQL serving — `station_status_latest` và `active_alerts`

**Schema:** `infra/postgres/init.sql` (chạy khi volume `postgres-data` được tạo lần đầu). **Ghi:** `serving/latest_state_consumer.py` (service `latest-state-consumer`, consumer group `citibike-postgres-latest`), đọc `gbfs.station_status`. Không dùng CDC.

#### `station_status_latest` (đã hiện thực)

**Grain:** 1 dòng = trạng thái mới nhất của 1 `station_id` (khóa chính).

| Cột | Kiểu | Nguồn |
|---|---|---|
| `station_id` | `TEXT` PK | message |
| `poll_id` | `TEXT NOT NULL` | message |
| `num_bikes_available` | `INTEGER NOT NULL`, ≥ 0 | message |
| `num_docks_available` | `INTEGER`, ≥ 0 | message |
| `is_installed`, `is_renting`, `is_returning` | `BOOLEAN NOT NULL` | message |
| `last_updated`, `last_reported` | `TIMESTAMPTZ` | epoch giây trong message, đổi bằng `to_timestamp` |
| `collected_at` | `TIMESTAMPTZ NOT NULL` | message, giữ nguyên độ chính xác microsecond |

**Quy tắc:**

- UPSERT chỉ ghi đè khi `collected_at` của message **mới hơn** dòng hiện có (`WHERE EXCLUDED.collected_at > current.collected_at`); message cũ hơn hoặc replay cùng `collected_at` không đổi dòng.
- Thứ tự commit: transaction PostgreSQL commit trước, rồi mới commit Kafka offset của các message trong transaction đó (mục 2.3.4).
- Message sai schema (`CONSUMER_VALIDATION_ERROR`) hoặc UPSERT bị PostgreSQL từ chối (`DATABASE_REJECTED`) được gửi sang `gbfs.invalid` kèm header `source_topic`, `source_partition`, `source_offset`; offset chỉ được commit sau khi broker xác nhận message invalid.
- Lỗi ghi cảnh báo sau UPSERT rollback toàn bộ transaction và dừng consumer; không quarantine hoặc commit offset cho message đó.
- Mất kết nối PostgreSQL hoặc Kafka: consumer dừng với lỗi, Docker restart (`restart: unless-stopped`), offset chưa commit được đọc lại.

#### `active_alerts` — STR-05b (#39)

Mỗi dòng là một cảnh báo đang mở của một trạm, với khóa `(station_id, alert_type)`.
Trạm không có cảnh báo đang mở được coi là `NORMAL`.

| Cảnh báo | Điều kiện mở |
|---|---|
| `LOW_BIKES` | Số xe từ 1 đến `LOW_BIKES_THRESHOLD`, mặc định 2 |
| `EMPTY` | Còn 0 xe và `is_renting = true` |
| `UNAVAILABLE` | Ít nhất một trong ba cờ `is_installed`, `is_renting`, `is_returning` là `false` |
| `STALE` | `now() - last_reported` lớn hơn `STALE_AFTER_SECONDS`, mặc định 300 giây |

Consumer cập nhật ba cảnh báo theo message trong cùng transaction với
trạng thái trạm, trước khi commit Kafka offset. Chỉ bản ghi được chấp nhận
mới thay đổi cảnh báo. Các cảnh báo theo message dùng `collected_at`.

Consumer quét `STALE` lúc khởi động và mỗi 30 giây, kể cả khi Kafka im lặng.
Luồng quét riêng dùng kết nối PostgreSQL riêng; synchronous Kafka commit
không chặn lịch quét. Lỗi quét được rollback, ghi log và thử lại sau 5 giây.
`STALE` dùng giờ PostgreSQL tại lượt quét. `opened_at` giữ nguyên trong
suốt đợt cảnh báo. Khi điều kiện hết hiệu lực, consumer xóa dòng cảnh báo.

**Quyết định chủ sở hữu — ACCEPTED (2026-12-10):** Project Owner đã xác nhận
các chủ sở hữu liên quan đồng ý cả A1–A6. Không thay đổi implementation đã review.

| ID | Chính sách được chấp nhận |
|---|---|
| A1 | `UNAVAILABLE` mở khi bất kỳ cờ `is_installed`, `is_renting`, `is_returning` là `false` |
| A2 | `STALE` dùng thời gian PostgreSQL trừ `last_reported`, **lớn hơn** ngưỡng (mặc định 300 giây; đúng 300 giây chưa stale). Project Owner đổi mặc định từ 180 thành 300 giây ngày 2026-12-24, vì 180 giây quá sát độ trễ bình thường của feed |
| A3 | `last_reported = NULL` trong PostgreSQL không mở `STALE`; **không** được coi là bằng chứng dữ liệu còn mới. Contract message vẫn yêu cầu integer không NULL |
| A4 | `last_reported` ở tương lai không mở `STALE` cho tới khi tuổi dữ liệu vượt ngưỡng; đồng hồ nguồn đi trước có thể che khuất độ cũ, không có hiệu chỉnh clock skew tự động |
| A5 | Cảnh báo stock dùng `collected_at`; `STALE` dùng thời gian PostgreSQL trong transaction của lượt quét; tiếp tục giữ `opened_at` trong cùng đợt cảnh báo |
| A6 | Observation có `collected_at` bằng nhau giữ nguyên observation đã lưu, kể cả khi nội dung khác; không cập nhật lại cảnh báo theo message |

Nhãn `NORMAL` chỉ mô tả việc không có cảnh báo đang mở, không chứng minh độ mới
của dữ liệu khi `last_reported` NULL hoặc ở tương lai. Xem `docs/pr46-acceptance-notes.md`
cho kết quả remediation P2 và giới hạn kiểm thử.

### 1.8. Iceberg streaming tables (GBFS)

Catalog Spark `lakehouse` và catalog Trino `iceberg` trỏ cùng Iceberg REST Catalog. Mọi timestamp là UTC. Các cột bắt buộc được bảo đảm bằng validation trước khi ghi; bảng không khai báo `NOT NULL`.

| Bảng | Grain / khóa | Ghi bởi | Partition | Ghi chú |
|---|---|---|---|---|
| `bronze.gbfs_status`, `bronze.gbfs_station_information` | 1 dòng = 1 Kafka message (kể cả message sai); khóa `(kafka_topic, kafka_partition, kafka_offset, kafka_timestamp)` | Query `gbfs_status_bronze`, `gbfs_information_bronze` (`streaming/jobs/gbfs_history.py`, `BRONZE_DDL`) | `days(ingested_at)` | Append-only. Cột: Kafka metadata, `raw_value` nguyên văn, `poll_id`, `station_id`, `collected_at`, `dq_is_valid`, `dq_error_type`, `dq_error_message`, `ingested_at`. Batch chạy lại chỉ append message chưa có |
| `silver.gbfs_status` | `(station_id, poll_id)` | Query `gbfs_status_silver` (`streaming/jobs/silver_status.py`) | `days(collected_at)` | Mọi field của mục 1.4 (epoch → `TIMESTAMP`) + lineage `kafka_partition`, `kafka_offset`, `bronze_ingested_at`, `silver_processed_at` |
| `silver.gbfs_station_information` | `(station_id, poll_id)` | Query `gbfs_information_silver` (`streaming/jobs/silver_information.py`) | `months(collected_at)` | Mọi field của mục 1.5 + lineage như trên |

- Silver parse và validate lại `raw_value` của Bronze (không tin cờ `dq_is_valid`), giữ một dòng mỗi khóa (Kafka position thấp nhất), ghi bằng `MERGE … WHEN NOT MATCHED THEN INSERT`: batch chạy lại, mất checkpoint Silver hoặc `--rebuild` không tạo dòng trùng.
- Message mà Spark coi là sai (`PARSE_ERROR`, `SCHEMA_ERROR`, `VALIDATION_ERROR`) **không** được gửi sang `gbfs.invalid`; chúng nằm trong Bronze với `dq_is_valid = false`.
- Một writer cho mỗi bảng. Không expire snapshot Bronze mà checkpoint Silver chưa đọc; không `DELETE` trên Bronze khi Silver đang stream (xem `streaming/README.md`, "Giả định phạm vi").


### 1.9. Iceberg Trip History Bronze — `bronze.citibike_trips`

Spark `lakehouse.bronze.citibike_trips`, Trino `iceberg.bronze.citibike_trips`; ghi bởi `batch/jobs/trips_bronze.py` (service `spark-batch`); partition identity `source_month`. Chi tiết ở `batch/README.md`.

| Cột | Kiểu | Nội dung |
|---|---|---|
| 13 field nguồn (mục 1.1) | `string` | Giữ nguyên văn bản nguồn (timestamp, số 0 đầu của ID, dấu phẩy/ngoặc kép/xuống dòng trong field). Giá trị rỗng → `NULL`. Riêng 2013–2019: nội dung CSV đã chuyển sang 13 trường (mục 1.1, L1–L2), không phải văn bản gốc |
| `source_month` | `string` | `YYYY-MM` của manifest |
| `source_file` | `string` | Tên file CSV đã staging (`csv_members[].source_file`) |
| `ingested_at` | `string` | Thời điểm UTC (ISO-8601) bắt đầu lần chạy Bronze |

- Grain: 1 dòng = 1 record CSV logic của tháng đã staging; không dedup ở Bronze.
- Chỉ đọc tháng có manifest `ready` version 2, đúng danh sách object trong manifest; số record mỗi file phải bằng `row_count` trước khi ghi.
- Thay tháng bằng **một** commit Iceberg `overwrite(source_month = '<ym>')`, không tách `DELETE` + `APPEND`. Lỗi trước commit giữ nguyên snapshot cũ; không đụng tới tháng khác. Log lỗi ghi rõ giai đoạn: `before-write`, `write-not-committed` (snapshot hiện tại không đổi), `write-commit-unknown`, `after-commit` (đã commit); chỉ hai giai đoạn đầu khẳng định dữ liệu cũ còn nguyên.
- Bronze kiểm tra **cấu trúc** (trạng thái manifest, size object, header, dialect, số record), không hash nội dung; kiểm tra nội dung (size + ETag, hoặc SHA-256 với `--verify-content`) là việc của downloader. Snapshot summary ghi `citibike.archive-sha256`, `citibike.staging-generation`.
- Bronze không lưu vị trí record trong file nguồn. BAT-09 tính `row_number` từ CSV staging (phương án A), đọc bằng chính reader của Bronze, chỉ khi generation/archive trong snapshot Bronze của tháng khớp manifest; xem `batch/README.md`, mục "Silver trips". Silver chỉ đọc các thuộc tính snapshot Bronze đã có, không đổi contract Bronze.

---

## 2. Infrastructure Contracts

### 2.1. Môi trường local và định hướng High Availability

| Thành phần | Local trong ghi chú ban đầu | Định hướng HA |
|---|---|---|
| **Kafka** | 1 broker | Nhiều broker, replication |
| **Spark** | 1 master, 1 worker | Nhiều worker, phục hồi driver/jobs và HA control plane |
| **MinIO** | 1 instance | Distributed object storage hoặc managed S3 |
| **PostgreSQL** | 1 instance cho mỗi database | Replication, failover, backups |
| **Iceberg REST** | 1 fixture + SQLite | Production REST Catalog + HA database |
| **Airflow** | 1 scheduler | HA schedulers, workers và metadata database |

**Phạm vi:** Bảng này ghi lại trạng thái local tại thời điểm lập contract và **mục tiêu nâng cấp**. Không khẳng định Compose hiện tại đã thực hiện mọi hạng mục HA. Khi chạy tất cả container trên một máy, vẫn còn single point of failure ở host. Khả năng phục hồi đã kiểm chứng trên một máy và giới hạn của nó: [ha-runbook.md](ha-runbook.md).

### 2.2. Nguyen ↔ Khang — Batch Runtime & Storage

#### 2.2.1. MinIO raw storage

**Quy ước đường dẫn ZIP và manifest:**

```text
s3://raw/trip_history/nyc/year=2026/month=01/
├── 202601-citibike-tripdata.zip
└── manifest.json
```

**CSV sau giải nén — đã hiện thực (BAT-03):**

```text
s3a://raw/trip_history/staging/2026-01/<generation>/<file>.csv
```

`<generation>` = 16 ký tự hex đầu của SHA-256 archive. Archive đổi thì sinh generation mới, nên các object mà manifest `ready` hiện tại trỏ tới không bị ghi đè. Spark **không** đọc wildcard: Bronze đọc đúng danh sách `staged_key` trong manifest. Object không có trong manifest được downloader xóa sau khi publish manifest mới.

**Luồng xử lý ZIP:**

```text
Nguồn Trip History
    → Python Downloader
    → MinIO (raw ZIP + manifest)
    → tải ZIP về /tmp trong container
    → Python giải nén / xử lý CSV
    → upload CSV staging lên MinIO
    → Spark đọc CSV
```

**Quy tắc:** Không đưa file ZIP trực tiếp vào Spark CSV reader.

#### 2.2.2. `manifest.json` — thông tin bắt buộc

| Trường thông tin | Mô tả |
|---|---|
| URL nguồn | Đường dẫn tải archive |
| Tên archive | Tên file ZIP |
| Kích thước | Size của file |
| SHA-256 | Checksum của nội dung |
| Danh sách member | Các file trong ZIP |
| Header từng CSV | Danh sách cột của từng CSV |
| Row count | Số dòng khi đã kiểm kê |
| Trạng thái xử lý | Download / verify / extraction / processing status theo quy ước sẽ chốt |

**Đã hiện thực — manifest version 2** (`ingestion/trip_history/manifest.py`; chi tiết ở `ingestion/trip_history/README.md`):

| Nhóm | Field |
|---|---|
| Nguồn | `source_url`, `archive_name`, `source_etag`, `source_size`, `source_last_modified` (từ listing bucket) |
| Archive | `raw_key`, `size_bytes`, `sha256`, `raw_object_etag`, `zip_members` (mọi member) |
| Staging | `generation`, `staging_prefix`, `total_records`, `csv_dialect` |
| Mỗi CSV (`csv_members[]`) | `member_name` (đường dẫn trong ZIP), `source_file`, `staged_key`, `size_bytes`, `sha256`, `zip_crc32`, `headers`, `row_count` (số record CSV logic, không phải số dòng vật lý), `multiline_records`, `object_etag`, `source_headers` (header gốc của CSV 2013–2019 đã chuyển, còn lại `null`; khi đó `size_bytes`, `sha256`, `headers` mô tả file đã chuyển, `zip_crc32` mô tả file gốc) |
| Trạng thái | `manifest_version` = 2, `status` = `ready` \| `staging`, `error_message`, `downloaded_at` |

- `ready`: mọi object trong manifest đã upload và kiểm tra size; **manifest được ghi sau cùng** và là tín hiệu duy nhất cho Bronze. `staging`: đã rút trạng thái ready vì object mà manifest liệt kê sắp bị/đang bị ghi đè; Bronze từ chối tháng đó và giữ nguyên dữ liệu Bronze đã commit.
- Thứ tự publish khi archive đổi: upload CSV vào generation mới (manifest cũ vẫn `ready`) → ghi lại manifest cũ với `status = staging` → ghi đè raw ZIP (key cố định) → ghi manifest `ready` mới. Ghi `staging` lỗi thì không ghi đè raw ZIP. Sửa cùng generation cũng rút `ready` trước khi ghi lại object. Vì vậy manifest `ready` không bao giờ trỏ tới raw ZIP/CSV có nội dung khác, với giả định một writer; chạy lại downloader sẽ hoàn tất tháng.
- **Không lưu lịch sử raw:** raw ZIP có key cố định, phiên bản cũ mất khi bị ghi đè; generation CSV cũ bị xóa sau khi manifest mới `ready`.
- Chỉ nhận archive NYC `<YYYYMM>-citibike-tripdata.zip`, hoặc file năm `<YYYY>-citibike-tripdata.zip` khi tháng không có archive riêng (2013–2023); không bao giờ thay bằng `JC-*`. Tháng thiếu archive là lỗi (exit 1), không phải cảnh báo.
- Input hỗ trợ: CSV RFC 4180, UTF-8 không BOM, field có thể chứa dấu phẩy/xuống dòng trong ngoặc kép; header đúng 13 field theo đúng thứ tự (mục 1.1); mỗi record 13 field (2013–2019: 15 cột cũ, được chuyển sang 13 field trước khi kiểm tra); bỏ qua `__MACOSX/` và file ẩn/AppleDouble; tên file CSV trùng nhau trong một ZIP → từ chối archive.

**Yêu cầu vận hành:**

- Xác nhận download hoàn tất trước khi coi archive là hợp lệ; tránh dùng file tải dở. *Đã hiện thực:* so `Content-Length`, kiểm tra cấu trúc ZIP và CRC mọi member, validate CSV trước khi upload bất cứ object nào.
- Tự tính checksum để phát hiện archive thay đổi giữa các lần tải và kiểm tra tính nhất quán của object. *Đã hiện thực:* tái sử dụng tháng chỉ khi ETag/size nguồn không đổi và mọi object khớp size + ETag đã ghi; `--refresh` tải lại và so SHA-256; `--verify-content` đọc lại object và so SHA-256.
- Chạy lại theo tháng phải **idempotent**, tránh tạo dữ liệu trùng khi retry. *Đã hiện thực:* downloader tái sử dụng tháng đã verify; Bronze thay cả tháng trong một commit (mục 1.9).
- Retry: lỗi tạm thời (HTTP 408/425/429/5xx, lỗi kết nối, timeout, body thiếu) thử lại tối đa `TRIP_HTTP_ATTEMPTS` (mặc định 4) lần, backoff lũy thừa từ `TRIP_HTTP_BACKOFF_SECONDS` (5 s), tối đa 60 s; 404, ZIP hỏng, lỗi schema không thử lại.
- Giả định **một writer** cho mỗi tháng: không chạy hai downloader cùng lúc, không chạy Bronze cho tháng đang được downloader staging lại.

#### 2.2.3. Batch job execution và smoke test

**Thứ tự pipeline:**

```text
Downloader → MinIO (S3) → Spark Bronze → Spark Silver → Iceberg → Trino
```

**Thử nghiệm trước với một tháng sample** và kiểm tra:

| Kết nối | Câu hỏi nghiệm thu |
|---|---|
| Spark ↔ MinIO | Spark container có kết nối và đọc dữ liệu trong bucket được không? |
| Spark ↔ Iceberg | Spark có tạo bảng và ghi dữ liệu qua Iceberg REST Catalog thành công không? |
| Trino ↔ Iceberg | Trino có đọc được đúng bảng Spark vừa ghi không? |

**Airflow job-launch:** Airflow khởi chạy container/job bằng Docker CLI qua launcher `infra/airflow/launcher/citibike_job.py`; chỉ `airflow-scheduler` được mount Docker socket. Quyền, bảo mật và quy tắc single writer: [air01-job-launch.md](air01-job-launch.md). DAG Batch chạy tay `citibike_batch_pipeline` đã kiểm thử trên stack cô lập một máy, kèm các giới hạn trong [air02-operations.md](air02-operations.md); **chưa bật trên stack dùng chung**.

### 2.3. Nguyen ↔ Quan — Kafka Runtime & Ingestion

#### 2.3.1. Kafka local

- **Phiên bản:** Kafka `3.9.1`.
- **Số broker local trong ghi chú:** `1`.
- **Replication factor local:** `1`.
- **Trade-off:** Tiết kiệm tài nguyên nhưng khả năng chịu lỗi kém hơn HA cluster.
- **Partitions:** Đã hiện thực **3 partitions/topic** (`infra/kafka/init_topics.sh`); con số cuối cùng chờ benchmark (mục 5).
- **Retention:** 7 ngày (`retention.ms=604800000`), `cleanup.policy=delete`; auto-create topic tắt.
- **Message key:** `station_id` cho `gbfs.station_status` và `gbfs.station_information`; `gbfs.invalid` dùng `station_id` nếu payload có, ngược lại key rỗng.
- **Producer:** `enable.idempotence=true`, `acks=all` (`ingestion/gbfs/producer.py`). Delivery là at-least-once theo lần polling: một lần polling bị giữ lại được gửi lại nguyên vẹn (`--replay`) với cùng `poll_id` và `collected_at`, nên downstream phải dedup theo `(station_id, poll_id)`.

**Ba Kafka topics:**

| Topic | Mục đích |
|---|---|
| `gbfs.station_status` | Observation của trạng thái trạm |
| `gbfs.station_information` | Thông tin trạm |
| `gbfs.invalid` | Message không parse được hoặc vi phạm validation contract |

#### 2.3.2. `gbfs.invalid` contract

| Field | Ý nghĩa |
|---|---|
| `source` | Topic/feed nguồn |
| `error_type` | Loại lỗi |
| `error_message` | Diễn giải lỗi |
| `raw_payload` | Payload gây lỗi |
| `detected_at` | Thời điểm phát hiện lỗi |

**Ví dụ:**

```json
{
  "source": "gbfs.station_status",
  "error_type": "VALIDATION_ERROR",
  "error_message": "Missing station_id",
  "raw_payload": {
    "num_bikes_available": 5
  },
  "detected_at": "2026-11-16T08:00:00Z"
}
```

**Quy tắc:**

- Chỉ gửi vào `gbfs.invalid` khi parse/validation thất bại.
- Lỗi network hoặc service tạm mất kết nối cần đi qua luồng **retry**, không coi là payload invalid.
- Retry phải có số lần giới hạn và **jitter**; nếu hết giới hạn thì ghi log và phát alert.
- **Hiện thực:** schema `InvalidMessage` (`ingestion/gbfs/schemas.py`, `additionalProperties: false`). `error_type`: `VALIDATION_ERROR` (poller/producer), `CONSUMER_VALIDATION_ERROR` và `DATABASE_REJECTED` (latest-state consumer). Consumer thêm Kafka headers `source_topic`, `source_partition`, `source_offset`.
- Không có consumer nào đọc topic này vào Iceberg; message giữ 7 ngày. Một message invalid có thể xuất hiện nhiều lần khi consumer đọc lại một lô sau crash.
- Message sai mà Spark phát hiện không đi qua topic này (mục 1.8).

#### 2.3.3. Polling và Spark micro-batch

| Hạng mục | Cấu hình thống nhất trong ghi chú |
|---|---|
| Poll `station_status` | **60 giây** |
| Poll `station_information` | **24 giờ** |
| Spark micro-batch trigger | **5 phút** |
| `poll_id` | Hai feed dùng poll IDs độc lập |
| Source GBFS | GBFS v2.3 thông qua discovery URL trong Compose |

#### 2.3.4. Kafka offset, Spark checkpoint và idempotency

**Python Consumer → PostgreSQL**

- **Commit Kafka offset (hiện thực):** tắt auto-commit; chỉ commit offset của một message sau khi transaction PostgreSQL chứa message đó đã commit, và sau khi các message invalid đã được broker xác nhận.
- Dùng `UPSERT` thay vì `INSERT` để chịu được message replay (quy tắc ở mục 1.7).
- Nếu đã ghi PostgreSQL nhưng crash trước khi commit offset: sau restart có thể đọc lại; `UPSERT` phải idempotent.
- Mất kết nối PostgreSQL: consumer không tự retry mà dừng với lỗi; Docker restart với backoff (100 ms, nhân đôi, tối đa 1 phút) và **không commit offset** của record chưa ghi thành công.

**Spark Structured Streaming → Iceberg**

- Một ứng dụng Spark (service `spark-streaming`) chạy **4 query**, mỗi query một checkpoint riêng trên MinIO; job dừng trước khi start nếu thiếu checkpoint hoặc hai query dùng chung / lồng checkpoint:

| Query | Đọc | Ghi | Checkpoint |
|---|---|---|---|
| `gbfs_status_bronze` | Kafka `gbfs.station_status` | `bronze.gbfs_status` | `s3a://checkpoints/status-history/` (`STATUS_CHECKPOINT_LOCATION`) |
| `gbfs_information_bronze` | Kafka `gbfs.station_information` | `bronze.gbfs_station_information` | `s3a://checkpoints/information-history/` (`INFORMATION_CHECKPOINT_LOCATION`) |
| `gbfs_status_silver` | `bronze.gbfs_status` | `silver.gbfs_status` | `s3a://checkpoints/silver-status/` (`SILVER_STATUS_CHECKPOINT_LOCATION`) |
| `gbfs_information_silver` | `bronze.gbfs_station_information` | `silver.gbfs_station_information` | `s3a://checkpoints/silver-information/` (`SILVER_INFORMATION_CHECKPOINT_LOCATION`) |

- Hai query "history" trong ghi chú ban đầu là hai query Bronze; hai query Silver đọc tiếp từ Bronze.
- Offset Kafka nằm trong checkpoint; Spark không commit offset lên Kafka (group-id prefix `<KAFKA_GROUP_ID>-<feed>`). `startingOffsets=earliest` chỉ áp dụng cho checkpoint mới; `maxOffsetsPerTrigger=100000`; `failOnDataLoss=true`.
- Bronze ghi bằng `foreachBatch` và chỉ append message chưa có theo vị trí Kafka, nên batch chạy lại sau Iceberg commit không thêm dòng (kịch bản 2.4 đã kiểm thử trong `tests/integration/test_spark_recovery.py`; kết quả ở `streaming/README.md`).

#### 2.3.5. Raw GBFS trên MinIO

Poller lưu toàn bộ phản hồi của mỗi lần polling (STR-04), bật bằng `GBFS_ARCHIVE_RAW=true` (đã bật cho `gbfs-poller`):

```text
s3://raw/gbfs/<feed_name>/date=<YYYY-MM-DD>/<poll_id>/raw.json
```

| Trường trong `raw.json` | Ý nghĩa |
|---|---|
| `poll_id` | Mã lần polling (mục 1.4, 1.5) |
| `source_url` | URL feed đã gọi |
| `collected_at` | Thời điểm nhận phản hồi, UTC; `date=` lấy theo giá trị này |
| `payload` | JSON nguồn nguyên vẹn, gồm cả các field không có trong message Kafka |

Một lần polling chỉ bị xóa khỏi volume `gbfs-spool` khi cả Kafka và MinIO đã nhận; nếu không, thư mục được giữ để `--replay`.

### 2.4. Fault tolerance — Spark → Iceberg

| Kịch bản | Điều cần xác minh |
|---|---|
| Spark chạy bình thường với **100 messages** | Có ghi đầy đủ 100 observation logic vào Iceberg không? |
| Crash **trước khi ghi Iceberg** | Restart có đọc lại các message chưa xử lý không? |
| Crash **sau Iceberg commit nhưng trước checkpoint completion** | Replay có gây ghi trùng dữ liệu không? |
| Crash **sau khi checkpoint hoàn tất** | Spark có bỏ qua micro-batch đã hoàn tất không? |
| **MinIO tạm thời không truy cập được** | Spark báo lỗi, retry/dừng như thế nào, rồi phục hồi ra sao? |

**Các tiêu chí đánh giá:**

| Tiêu chí | Câu hỏi |
|---|---|
| Fault tolerance | Spark có phục hồi sau crash được không? |
| Offset recovery | Spark có đọc tiếp đúng vị trí trong Kafka không? |
| Replay behavior | Micro-batch chưa hoàn thành có được xử lý lại đúng không? |
| Idempotency | Iceberg sink có tránh ghi trùng khi retry không? |
| Data integrity | Sau restart có bị mất hoặc nhân đôi observation logic không? |

**Thực hiện sau:** Rebuild/reconciliation PostgreSQL latest state được lên kế hoạch **sau khi hai sink Streaming đã hoạt động ổn định**.

---

## 3. CI, kiểm thử và tiêu chí tích hợp

### 3.1. Phạm vi CI giai đoạn đầu

CI ban đầu gồm đúng **ba nhóm kiểm tra**:

1. **Lint:** Kiểm tra quy tắc mã nguồn.
2. **Unit tests:** Kiểm tra logic ở cấp hàm/module.
3. **Contract tests:** Kiểm tra schema, field, quy tắc grain và giao tiếp giữa các module.

**Integration tests:** Bổ sung sau khi có module đầu tiên chạy được; không yêu cầu khởi động toàn bộ Docker stack trong mọi PR ngay từ đầu.

### 3.2. Những kiểm tra tối thiểu cần có

| Khu vực | Test cần phát triển |
|---|---|
| Trip History | Dedup cùng `ride_id`; conflict audit; giữ `NULL station_id` |
| Timezone | DST, ambiguous timestamp, invalid local time |
| GBFS status | Validate schema; dedup `(station_id, poll_id)`; xử lý dữ liệu thiếu |
| Kafka consumer | Replay sau crash và PostgreSQL UPSERT idempotent |
| Spark streaming | Checkpoint recovery, replay và Iceberg dedup/idempotency |
| Batch integration | Downloader → MinIO → Spark → Iceberg → Trino |

> Bảng này tổng hợp các bài test được ngụ ý hoặc nêu trực tiếp trong ghi chú; **không phải báo cáo các test đã chạy thành công**.

---

## 4. Phân công và phụ thuộc giữa các thành viên

| Người phụ trách | Công việc bắt đầu | Contract cần phối hợp |
|---|---|---|
| **Khang — Batch** | Downloader + manifest trước; không phụ thuộc Streaming | Với **Kien**: `silver.trips`, timezone, dedup và quality rules. Với **Nguyen**: entry points, raw storage và runtime. |
| **Quan — Streaming** | JSON Schema + Poller prototype, sau đó Kafka Producer và PostgreSQL `active_alerts` (STR-05b) | Với **Kien**: GBFS message schema, Iceberg observation grain và PostgreSQL latest-state semantics. Với **Nguyen**: Kafka/Spark runtime, checkpoint, recovery. |
| **Kien — Data Modeling** | Hoàn thiện schema contracts cùng fixtures; mở issue riêng nghiên cứu station mapping | Review schemas và data-quality rules với Khang/Quan. |
| **Nguyen — Infrastructure** | MinIO, Kafka, Spark, Catalog smoke tests; CI cơ bản | Review runtime contracts, kết nối hệ thống và Airflow job-launch. |

**Nguyên tắc tích hợp:** Batch và Streaming có thể phát triển song song, nhưng giao diện dữ liệu ở ranh giới producer/consumer phải được thống nhất trước khi tích hợp.

---

## 5. Danh sách quyết định còn mở

**Nguồn xác nhận PR #45:** Project Owner cung cấp rõ ràng bảy quyết định D1–D6 và I1 ngày 2026-12-10; xem [biên bản acceptance](pr45-acceptance-notes.md). Chỉ các quyết định đó được chấp nhận. Mọi mục Pending/đề xuất khác dưới đây giữ nguyên; quyết định bảng dev legacy và quyền merge vẫn riêng biệt.

| Mục | Trạng thái | Người phối hợp |
|---|---|---|
| Tập field trong message Kafka `station_status` (hiện thực: 12 field ở mục 1.4, field nguồn khác chỉ trong raw JSON) | **Đã hiện thực; chờ Kien + Quan xác nhận** | Quan + Kien |
| Vị trí feed metadata (`last_updated`) | **Đã hiện thực:** lấy từ cấp feed (mục 1.4) | Quan + Kien |
| Chính sách `num_bikes_available = NULL` | **Đã hiện thực reject; chờ Kien xác nhận** | Quan + Kien |
| Grain/snapshot policy của `station_information` | **Đã hiện thực** `(station_id, poll_id)`, mỗi poll một snapshot, có `poll_id` trong message; **chờ Kien + Quan xác nhận** | Quan + Kien + Nguyen |
| Điều kiện chính xác của `UNAVAILABLE`; `opened_at` theo `collected_at` hay `now()` (mục 1.7) | **Pending** (#39) | Quan + Kien |
| Công thức và fixture đối chiếu Gold metrics | **PR #63 D1 ACCEPTED** theo Project Owner 2026-12-28; fixture/backend verification vẫn riêng | Kien + Khang/Quan |
| Chính sách xử lý `ended_at < started_at` | **Đã chấp nhận D3:** giữ dòng, gắn `trip_validity` theo hiện thực; không xóa | Khang + Kien |
| Nơi lưu/định dạng audit file và xử lý `ride_id` conflict vào Silver | **Đã chấp nhận D1:** bảng Iceberg audit, conflict không vào Silver | Khang + Kien |
| `row_number` cho audit conflict (BAT-09): **phương án A** (đọc lại CSV staging), định nghĩa là số bản ghi logic sau header, bỏ dòng trống. Phương án B không dùng. | **Đã chấp nhận D2:** logical record sau header theo Bronze Spark reader | Khang + Kien |
| File 2013–2019: `ride_id` được sinh `legacy-<hash>` (L1) và `rideable_type = NULL` (L2), mục 1.1 | **Khang chốt, có hiệu lực từ 2026-12-31; Kien chưa xác nhận** | Khang + Kien |
| Stack `citibike` chỉ nạp năm 2026; năm cũ hơn ở Docker project riêng (L3, mục 1.1) | **Khang chốt, có hiệu lực từ 2026-12-31; Kien + Nguyen chưa xác nhận** | Khang + Kien + Nguyen |
| Schema và tên cột Silver hiện tại (mục 1.3) | **Đã chấp nhận D5** | Khang |
| Tích hợp giữ lịch sử nhưng thay nội dung hai commit `2bf7f61` và `6492895` bằng remediation đã verification | **Đã chấp nhận I1** | Kien |
| Mapping giữa Trip History station ID và GBFS station ID | **PR #63 D2–D4 ACCEPTED** theo Project Owner 2026-12-28; F1/backend verification còn là gate nghiệm thu | Kien + Khang/Quan |
| Số Kafka partitions | **Đã hiện thực 3; chờ benchmark** | Nguyen + Quan |
| Quy tắc Kafka offset commit và Spark checkpoint/replay khi crash | **Đã hiện thực + test** (mục 2.3.4; `tests/integration/test_latest_state_recovery.py`, `tests/integration/test_spark_recovery.py`) | Quan + Nguyen |
| Airflow job-launch mechanism (Docker CLI qua launcher, mục 2.2.3) | **Đã hiện thực + test trên stack cô lập** (`docs/air01-job-launch.md`, `docs/air02-operations.md`); chưa bật trên stack dùng chung | Nguyen |
| Mức HA thực tế: local simulation so với triển khai nhiều host | **Local simulation đã nghiệm thu 2026-12-24**, có giới hạn ([ha-runbook.md](ha-runbook.md), mục 5 và 6); nhiều host: định hướng, chưa nghiệm thu | Nguyen + cả nhóm |
| Rebuild PostgreSQL latest state | **Giai đoạn sau** | Quan + Nguyen |
| Cờ `trip_validity` (`ENDED_BEFORE_STARTED`, `UNCERTAIN`, `UNPARSABLE`) và cách xử lý dòng bất thường | **Đã chấp nhận D3:** gắn cờ, không xóa | Khang + Kien |
| Chuỗi thời gian không parse được: trạng thái DST là NULL | **Đã chấp nhận D4:** NULL khi timestamp không parse được | Khang (D4); Kien (phối hợp) |
| Bảng `silver.trips` dev do bản đầu của PR #45 tạo (cột local kiểu `timestamptz`): đổi tên giữ lại hay bỏ | **Chờ quyết định; job từ chối ghi, không tự sửa/xóa** (`batch/README.md`, "Kiểu thời gian") | Nguyen + Kien |
| Silver publish bằng hai commit (audit rồi `silver.trips`), nhận biết bằng `citibike.silver-run-id`; dừng giữa chừng = `PARTIAL`, khôi phục bằng chạy lại | **Đã chấp nhận D6** | Kien + Nguyen |
| Ranh giới hiển thị Silver cho bên đọc: một Silver writer; batch phía sau không chồng lên Silver và chỉ chạy khi Silver exit 0 + trạng thái `COMPLETE`; `PARTIAL`/`UNKNOWN` phải chạy lại Silver trước; bên đọc trực tiếp không có nhất quán giữa hai bảng trong lúc publish (`batch/README.md`, "Hợp đồng với bên đọc") | **Đã chấp nhận D6:** chạy tuần tự; đã nối vào DAG `citibike_batch_pipeline`, chưa bật trên stack dùng chung | Nguyen + Kien |
| Tháng conflict mà nguồn staging không kiểm chứng được (Bronze cũ không có thuộc tính snapshot, snapshot bị expire, có ghi tay sau Bronze) bị từ chối; cách xử lý là chạy lại Bronze tháng đó | **Đã triển khai (đề xuất, chờ xác nhận)** | Khang + Kien |

---

**Tài liệu tham chiếu cho nhóm:** Đây là bản **chuẩn hóa trình bày** của ghi chú contract, không phải bằng chứng Docker services hoặc các data pipelines đã chạy thành công. Khi một mục Pending được chốt qua PR, cập nhật tài liệu này đồng thời với schema/code/test liên quan.
