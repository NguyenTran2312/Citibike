# Citi Bike Big Data Pipeline

Hệ thống Batch và Streaming phân tích nhu cầu đi xe Citi Bike (New York) và giám sát trạng thái trạm gần thời gian thực. Chạy trên một máy bằng Docker Compose.

| Nhóm câu hỏi | Dashboard | Nguồn |
|---|---|---|
| Nhu cầu theo giờ, theo thứ, Top 10 trạm đi/đến, giờ cao điểm từng trạm | **Historical** | Trip History theo tháng, năm 2026 |
| Trạm còn bao nhiêu xe, chỗ trống; trạm nào hết xe, ngừng hoạt động, dữ liệu quá hạn | **Live** | GBFS 2.3, gọi mỗi 60 giây |

```mermaid
flowchart LR
  A[Trip History ZIP/CSV] --> B[Downloader] --> C[(MinIO raw)]
  C --> D[Spark Batch] --> E[(Iceberg Bronze / Silver)]
  E --> F[dbt qua Trino] --> G[(Iceberg Gold)] --> H[Grafana Historical]
  I[GBFS API] --> J[Poller] --> K[Kafka]
  J --> C
  K --> L[Consumer] --> M[(PostgreSQL)] --> N[Grafana Live]
  K --> O[Spark Streaming] --> E
```

Airflow điều phối luồng Batch (chín task, chạy tay từng tháng).

**Mục lục:** [Cài đặt](#1-cài-đặt-lần-đầu) · [Nạp dữ liệu](#2-nạp-dữ-liệu-lần-đầu) · [Chạy demo](#3-chạy-demo) · [Theo dõi](#4-theo-dõi) · [Sự cố](#5-sự-cố-thường-gặp) · [Dừng](#6-dừng) · [Giới hạn](#7-giới-hạn-đã-biết) · [Tài liệu](#8-cấu-trúc-và-tài-liệu)

Mọi lệnh chạy ở thư mục gốc repository, trong bash (Linux, macOS hoặc WSL).

## 1. Cài đặt lần đầu

Cần: Docker với Compose từ 2.24, khoảng 8 GB RAM cho Docker (12–16 GB nếu chạy thêm Airflow), khoảng 25 GB đĩa trống để thử một tháng, và Internet.

```bash
git clone https://github.com/NguyenTran2312/Citibike.git
cd Citibike
cp .env.example .env
```

Sửa các mật khẩu trong `.env` (không commit file này), rồi:

```bash
docker compose up -d --build
bash tests/smoke/infra_smoke.sh
```

Smoke test phải kết thúc bằng `0 failed`. Nếu cổng 5432 bị chiếm, xem [mục 5](#5-sự-cố-thường-gặp).

## 2. Nạp dữ liệu lần đầu

> **Bỏ qua mục này nếu máy đã có dữ liệu.** Mỗi lần chạy Silver dựng lại bảng từ **mọi** tháng đã nạp: với 11 tháng (44 triệu chuyến) cần khoảng 35 GB đĩa trống tạm thời.

**Bước 1. Bật luồng streaming trước.** Gold cần danh sách trạm do luồng này ghi vào Silver.

```bash
docker compose --profile pipeline up -d gbfs-poller latest-state-consumer station-information-consumer spark-streaming
```

Chờ khoảng 12 phút, tới khi lệnh sau trả về số lớn hơn 0 (lúc đầu có thể báo bảng chưa tồn tại):

```bash
docker compose exec trino trino --execute "SELECT count(*) FROM iceberg.silver.gbfs_station_information"
```

**Bước 2. Nạp một tháng chuyến đi.** Chạy lần lượt, lệnh trước xong và không lỗi mới chạy lệnh sau.

```bash
docker compose --profile tools run --rm -e TRIP_START_MONTH=2026-01 -e TRIP_END_MONTH=2026-01 trip-downloader
docker compose --profile tools run --rm -e TRIP_START_MONTH=2026-01 -e TRIP_END_MONTH=2026-01 spark-batch
docker compose --profile tools run --rm spark-batch-silver
docker compose --profile tools run --rm -e SILVER_STATUS_ONLY=1 spark-batch-silver
```

Lệnh cuối phải in `COMPLETE`. Muốn nạp nhiều tháng, đổi `TRIP_START_MONTH`/`TRIP_END_MONTH`; Silver chỉ cần chạy một lần sau cùng.

**Bước 3. Dựng Gold và chạy kiểm tra chất lượng.**

```bash
docker compose --profile tools run --rm --no-deps -w /app --entrypoint python dbt -m models.station_mapping build --profiles-dir /app/profiles
```

Kết quả phải có `ERROR=0`. `WARN` về tỷ lệ khớp trạm hoặc khoảng thời gian chồng nhau là chấp nhận được ([chính sách](docs/station_mapping_policy.md)).

Không chạy các lệnh ở mục này cùng lúc với nhau hoặc với DAG Airflow: mỗi bảng chỉ được một tiến trình ghi.

**Chạy bằng Airflow** thay cho bước 2–3 cần thêm overlay, pool và báo cáo dung lượng đĩa còn hiệu lực: [docs/air02-operations.md](docs/air02-operations.md).

## 3. Chạy demo

Điều kiện: máy đã có dữ liệu Gold (mục 2).

### Chuẩn bị, trước 15–20 phút

1. Mở Docker Desktop, chờ báo đang chạy.
2. Nếu **máy vừa khởi động lại** (Docker Desktop + WSL), nạp lại thư mục cấu hình cho các container. Bỏ hai tên `airflow` nếu không dùng Airflow.

   ```bash
   docker restart citibike-spark-master-1 citibike-spark-worker-1 citibike-grafana-1 citibike-airflow-scheduler-1 citibike-airflow-webserver-1
   ```

3. Nếu máy có PostgreSQL cài sẵn, dừng nó để trả cổng 5432:

   ```bash
   sudo service postgresql stop
   ```

4. Bật hạ tầng rồi bật luồng streaming:

   ```bash
   docker compose up -d
   ```

   ```bash
   docker compose --profile pipeline up -d gbfs-poller latest-state-consumer station-information-consumer spark-streaming
   ```

5. Chạy các lệnh ở [mục 4](#4-theo-dõi). Dashboard Live có dữ liệu sau khoảng 2 phút; bảng lịch sử trạm trong Iceberg sau khoảng 12 phút.
6. Mở sẵn hai dashboard và đăng nhập Grafana bằng `GRAFANA_USER`/`GRAFANA_PASSWORD` trong `.env`. Mở Historical trước một lần: lần đầu sau khi Trino khởi động mất khoảng 45 giây, các lần sau 10–20 giây (11 tháng dữ liệu).

### Trình bày

| # | Mở | Nói gì |
|---|---|---|
| 1 | Sơ đồ ở đầu README | Hai luồng Batch và Streaming, dùng chung MinIO, Iceberg và Trino |
| 2 | [Airflow](http://localhost:8083) → `citibike_batch_pipeline` → Graph của một lần chạy đã xong | Chín task từ tải file đến Gold. Không cần chạy lại khi demo |
| 3 | [Historical](http://localhost:3000/d/citibike-historical) | Theo giờ, theo thứ, Top 10 trạm đi và đến, giờ cao điểm từng trạm. Đổi ô **Trend and peak direction** giữa `START` và `END` |
| 4 | [Live](http://localhost:3000/d/citibike-live) | Bản đồ, số xe, số chỗ trống, trạm hết xe, ngừng hoạt động, dữ liệu quá hạn. Trang tự làm mới mỗi 30 giây |
| 5 | Terminal: lệnh "Luồng Live" ở mục 4, chạy hai lần cách nhau một phút | `newest` tăng lên: dữ liệu đang vào thật |
| 6 | Terminal: lệnh "Lịch sử trạm" ở mục 4 | Cùng dữ liệu đó được lưu vào Iceberg |

START và END là hai cách đếm riêng (lượt đi và lượt đến), **không cộng lại** thành số chuyến.

Ví dụ để nói ở bước 3, với dữ liệu tháng 1–11/2026: trạm 9 Ave & W 33 St có 16% lượt đến rơi vào 8 giờ sáng và 20% lượt đi rơi vào 17 giờ, giống một khu văn phòng.

### Sau demo

Tắt luồng streaming để không tốn đĩa (khoảng 2,5 GB mỗi ngày cho raw). Dữ liệu đã có vẫn giữ nguyên.

```bash
docker compose --profile pipeline stop gbfs-poller
```

Chờ khoảng 6 phút để Spark đọc hết dữ liệu còn trong Kafka, rồi dừng phần còn lại. Nếu dừng ngay và hơn 7 ngày sau mới bật lại, `spark-streaming` có thể dừng với lỗi mất offset.

```bash
docker compose --profile pipeline stop spark-streaming latest-state-consumer station-information-consumer
```

## 4. Theo dõi

### Giao diện

| Giao diện | Địa chỉ | Xem gì |
|---|---|---|
| Grafana | http://localhost:3000 | Hai dashboard, thư mục `Citi Bike` |
| Airflow (khi bật) | http://localhost:8083 | Trạng thái từng task, log |
| Spark master | http://localhost:8081 | Job đang chạy, worker |
| Trino | http://localhost:8080 | Truy vấn đang chạy, bộ nhớ |
| MinIO | http://localhost:9001 | File trong `raw`, `warehouse`, `checkpoints` |

Tài khoản Grafana, Airflow và MinIO lấy từ `.env`. Trino nhận tên bất kỳ, không cần mật khẩu.

### Lệnh kiểm tra (chỉ đọc)

**Container:**

```bash
docker compose --profile pipeline ps -a
```

**Luồng Live:** số trạm, lần cập nhật mới nhất và độ trễ.

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d citibike -c "SELECT count(*) AS stations, max(collected_at) AS newest, now() - max(collected_at) AS delay FROM station_status_latest"'
```

**Kafka:** số message chưa xử lý của hai consumer.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --all-groups
```

**Lịch sử trạm** (Spark Streaming ghi vào Iceberg):

```bash
docker compose exec trino trino --execute "SELECT count(*) AS total, max(collected_at) AS newest, date_diff('second', max(collected_at), current_timestamp) AS delay_seconds FROM iceberg.silver.gbfs_status"
```

**Batch:** số chuyến theo tháng đã nạp, và tổng lượt trong Gold.

```bash
docker compose exec trino trino --execute "SELECT source_month, count(*) FROM iceberg.bronze.citibike_trips GROUP BY 1 ORDER BY 1"
```

```bash
docker compose exec trino trino --execute "SELECT direction, sum(trip_count) FROM iceberg.gold.station_hourly_metrics GROUP BY 1"
```

**Log** của một service:

```bash
docker compose --profile pipeline logs --tail 50 gbfs-poller
```

**Đĩa:** trên Docker Desktop, xem cả dung lượng trống của ổ Windows chứa Docker; file đĩa ảo không tự nhỏ lại.

```bash
docker system df
```

### Thế nào là bình thường

| Mục | Bình thường | Nếu không |
|---|---|---|
| Container | `Up`; các job `*-init` là `Exited (0)` | `docker compose logs --tail 100 <service>` |
| Độ trễ Live | Dưới 2 phút | Xem `gbfs-poller`, `kafka`, `latest-state-consumer` |
| Kafka `LAG` | 0 hoặc về 0 trong vòng một phút | Consumer dừng hoặc PostgreSQL lỗi |
| Độ trễ lịch sử trạm | Dưới 12 phút (Spark ghi mỗi 5 phút) | Xem `spark-streaming` |
| Số trạm | Khoảng 2.500 | Feed thiếu hoặc PostgreSQL mới tạo |

Dự án **chưa có cảnh báo tự động khi pipeline dừng**, nên phải tự chạy các lệnh trên. Cảnh báo trong dashboard Live là về trạm xe, không phải về hệ thống.

## 5. Sự cố thường gặp

| Triệu chứng | Cách xử lý |
|---|---|
| `port is already allocated` ở 5432 | PostgreSQL cài sẵn đang chiếm cổng: `sudo service postgresql stop`. Nó có thể tự bật lại sau khi máy khởi động lại |
| Sau khi máy khởi động lại: `airflow-scheduler` không chạy, Spark thiếu cấu hình, Grafana không nhận dashboard mới | Chạy lệnh `docker restart` ở [mục 3](#chuẩn-bị-trước-1520-phút) |
| Live báo hầu hết trạm "quá hạn" | Luồng Live đang tắt hoặc vừa bật; chờ hai phút. Nếu vẫn vậy, kiểm độ trễ Live |
| Dashboard Live báo lỗi kết nối | `postgres` chưa chạy |
| Historical trống hoặc báo lỗi bảng | Chưa dựng Gold (mục 2), hoặc Trino chưa `healthy` |
| `spark-streaming` dừng với lỗi mất offset | Đã tắt quá 7 ngày, Kafka xóa dữ liệu cũ: [streaming/README.md](streaming/README.md), mục "Kafka mất dữ liệu" |
| DAG báo `No module named 'air02_contracts'` | Airflow bật thiếu overlay: [docs/air02-operations.md](docs/air02-operations.md#starting-airflow) |

Kafka, MinIO, catalog, Spark hoặc PostgreSQL chết: [docs/ha-runbook.md](docs/ha-runbook.md). Các lỗi hạ tầng khác: [infra/README.md](infra/README.md#5-xử-lý-sự-cố). Không xóa volume hay checkpoint để "sửa" lỗi.

## 6. Dừng

```bash
docker compose --profile pipeline stop
```

Lệnh này dừng stack và giữ dữ liệu. **Không dùng `docker compose down -v`**: nó xóa toàn bộ dữ liệu.

Nếu Airflow đang bật, dừng riêng khi không có DAG nào chạy: `docker stop citibike-airflow-scheduler-1 citibike-airflow-webserver-1 citibike-airflow-db-1`.

## 7. Giới hạn đã biết

- Chạy trên một máy, mỗi service một bản: hệ thống phục hồi được sau sự cố nhưng không chạy liên tục trong lúc có sự cố.
- Batch chạy tay từng tháng, chưa có lịch tự động. Mỗi lần chạy dựng lại toàn bộ Silver và Gold.
- Service `latest-state-reconciliation` có trong `docker-compose.yml` nhưng chưa có code; DAG bảo trì lakehouse cũng chưa viết.
- Tên trạm trong Historical là tên hiện tại, không phải tên tại thời điểm của chuyến đi.
- Không gồm Jersey City, dự báo bằng ML hay điều phối xe.

## 8. Cấu trúc và tài liệu

| Thư mục | Nội dung |
|---|---|
| [`ingestion/`](ingestion/) | Tải Trip History; poller GBFS và Kafka producer |
| [`batch/`](batch/README.md) | Spark Bronze, Silver cho chuyến đi |
| [`streaming/`](streaming/README.md) | Spark Structured Streaming cho trạng thái trạm |
| [`serving/`](serving/README.md) | Ghi trạng thái mới nhất và cảnh báo vào PostgreSQL |
| `models/` | dbt Gold, ánh xạ mã trạm |
| [`infra/`](infra/README.md) | Cấu hình service, dashboard Grafana, DAG Airflow |
| [`tests/`](tests/README.md) | Unit, integration, data quality, smoke test |

| Tài liệu | Dùng khi |
|---|---|
| [docs/scope.md](docs/scope.md) | Xem phạm vi, câu hỏi phân tích, tiêu chí nghiệm thu |
| [docs/contracts.md](docs/contracts.md) | Xem schema và quy tắc dữ liệu giữa các phần |
| [docs/gold-dashboard-orchestration.md](docs/gold-dashboard-orchestration.md) | Xem cách đếm của Gold, dashboard Historical, DAG chín task |
| [docs/air02-operations.md](docs/air02-operations.md) | Chạy Batch bằng Airflow |
| [docs/ha-runbook.md](docs/ha-runbook.md) | Xử lý sự cố streaming |
