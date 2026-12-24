# Citi Bike — Grafana Live Dashboard

Dashboard giám sát trạng thái các trạm xe Citi Bike tại New York theo thời gian gần thực.

## 1. Kiến trúc dữ liệu

```mermaid
flowchart TD
    A[GBFS API] --> B[Python Poller]
    B --> C[MinIO Raw JSON]
    B --> D[Pydantic Validation]
    D --> E[Kafka]
    E --> F[Latest State Consumer]
    E --> G[Station Information Consumer]
    F --> H[(station_status_latest)]
    F --> I[(active_alerts)]
    G --> J[(station_information_latest)]
    H --> K[station_live View]
    I --> K
    J --> K
    K --> L[Grafana Live Dashboard]
```

## 2. Thành phần

| Thành phần | Chức năng |
|---|---|
| GBFS Poller | Thu thập dữ liệu Citi Bike |
| Kafka | Truyền dữ liệu streaming |
| MinIO | Lưu dữ liệu nguồn |
| Latest State Consumer | Cập nhật trạng thái và cảnh báo |
| Station Information Consumer | Cập nhật tên, tọa độ và sức chứa |
| PostgreSQL | Lưu trạng thái mới nhất |
| Grafana | Trực quan hóa dữ liệu |

## 3. Cấu trúc file

- `infra/grafana/dashboards/citibike-live.json` — Dashboard.
- `infra/postgres/live_map.sql` — Bảng thông tin và SQL View.
- `serving/station_information_consumer.py` — Consumer thông tin trạm.
- `serving/latest_state_consumer.py` — Consumer trạng thái trạm.
- `docker-compose.yml` — Cấu hình dịch vụ.

## 4. Yêu cầu

- Docker Engine hoặc Docker Desktop.
- Docker Compose v2 trở lên.
- Git.
- Terminal Linux hoặc Ubuntu WSL.
- Internet để truy cập GBFS và OpenStreetMap.

Thực hiện các lệnh bên dưới tại thư mục gốc Citibike,
trên nhánh đã chứa mã nguồn Dashboard.

## 5. Hướng dẫn khởi chạy

### 5.1. Kiểm tra cấu hình

```bash
docker compose --profile pipeline config --quiet
```

Nếu cổng PostgreSQL 5432 trên máy đã được sử dụng:

```bash
export POSTGRES_PORT=15432
```

Cổng PostgreSQL nội bộ Docker vẫn là 5432.

### 5.2. Khởi động PostgreSQL

```bash
docker compose up -d --wait postgres
```

Volume mới tự chạy `live_map.sql` khi khởi tạo. Volume đã có từ trước, hoặc đang
dùng bản View cũ, phải chạy lệnh dưới đây một lần. Chạy lại nhiều lần không mất dữ liệu:

```bash
docker compose exec -T postgres sh -c \
  'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < infra/postgres/live_map.sql
```

### 5.3. Build Python image

```bash
docker compose --profile pipeline build gbfs-poller
```

### 5.4. Khởi động Streaming

```bash
docker compose --profile pipeline up -d \
  latest-state-consumer \
  station-information-consumer \
  gbfs-poller
```

Kafka và MinIO được khởi động thông qua dependencies.

### 5.5. Khởi động Grafana

```bash
docker compose up -d --no-deps grafana
```

Dashboard Live sử dụng PostgreSQL nên có thể chạy riêng
mà không cần khởi động Trino và Spark.

### 5.6. Truy cập Dashboard

- Grafana: http://localhost:3000
- Dashboard: http://localhost:3000/d/citibike-live
- Thư mục: Dashboards → Citi Bike
- Tên: Citi Bike · Live Station Monitoring

Sử dụng tài khoản Grafana được cấu hình trong môi trường
của project.

Dashboard được tự động nạp bằng Grafana Provisioning.

## 6. Chức năng Dashboard

| Panel | Nội dung |
|---|---|
| Tổng số trạm | Số trạm có tọa độ và trạng thái |
| Xe sẵn sàng cho thuê | Tổng số xe có thể thuê |
| Vị trí đỗ còn trống | Tổng số vị trí khóa xe còn trống |
| Trạm hết xe | Số trạm có trạng thái chính EMPTY; `—` khi không còn trạm nào có dữ liệu mới |
| Trạm có dữ liệu quá hạn | Số trạm có lần báo cáo gần nhất cách hiện tại hơn 300 giây |
| Cập nhật gần nhất | Ngày, giờ thu thập gần nhất (`DD/MM/YYYY HH:MM:SS`, giờ New York) |
| Geomap | Vị trí và trạng thái các trạm |
| Legend | Chú thích màu sắc bản đồ |
| Donut Chart | Phân bố trạng thái |
| Top 10 xe | Trạm có nhiều xe cho thuê nhất |
| Top 10 vị trí đỗ | Trạm có nhiều vị trí đỗ trống nhất |
| Station Table | Thông tin chi tiết từng trạm |

## 7. Quy tắc trạng thái

| Severity | Trạng thái | Điều kiện |
|---|---|---|
| 0 | Bình thường | Không có cảnh báo ưu tiên cao hơn |
| 1 | Sắp hết xe | Còn 1–2 xe theo cấu hình mặc định |
| 2 | Hết xe | Không còn xe và đang cho thuê |
| 3 | Hạn chế dịch vụ | Chưa lắp đặt hoặc ngừng cho thuê hoặc nhận trả |
| 4 | Dữ liệu quá hạn | Tuổi báo cáo (`now() - last_reported`) lớn hơn 300 giây |
| 5 | Lỗi thời gian | Thiếu thời gian báo cáo hoặc thời gian trong tương lai |

Mỗi trạm chỉ được tính một lần trong biểu đồ phân bố,
theo mức severity cao nhất.

Các cảnh báo còn lại được hiển thị tại cột Cảnh báo khác.

Lỗi thời gian là trạng thái hiển thị của SQL View.

### Dữ liệu quá hạn khi consumer dừng

View `station_live` tự tính STALE tại lúc truy vấn từ `last_reported` và giờ PostgreSQL
([contracts.md](../contracts.md), mục 1.7), không đọc dòng STALE trong `active_alerts`:

- Consumer hoặc Poller dừng: trạm chuyển sang Dữ liệu quá hạn khi lần báo cáo cuối
  quá 300 giây. Khi mọi trạm đã quá hạn, Xe sẵn sàng, Vị trí đỗ và Trạm hết xe hiện
  `—`, hai biểu đồ Top 10 không còn dữ liệu. Cập nhật gần nhất đứng yên từ đầu.
- **Trong lúc các trạm lần lượt quá hạn, ba KPI đó chỉ là tổng của những trạm còn dữ
  liệu mới, không phải toàn thành phố.** Luôn xem cùng KPI Trạm có dữ liệu quá hạn. Ví
  dụ đo khi dừng consumer: 60 giây sau lần thu thập cuối có 34.520 xe (97 trạm quá hạn),
  sau 120 giây còn 25.284 xe (752 trạm quá hạn), dù số xe thật gần như không đổi. Lỡ một
  lần polling cũng có thể làm các KPI này tụt trong thời gian ngắn.
- Dữ liệu mới về: trạm hết quá hạn ngay, không chờ lượt quét 30 giây của consumer.
- Trong tối đa một lượt quét, số trạm quá hạn có thể khác số dòng STALE trong
  `active_alerts`.

Ngưỡng nằm ở `settings.stale_after` trong `infra/postgres/live_map.sql` vì PostgreSQL
không đọc được biến môi trường của consumer. Nếu đổi `STALE_AFTER_SECONDS`, sửa số này
và chạy lại lệnh ở mục 5.2.

## 8. Chu kỳ cập nhật

| Thành phần | Chu kỳ mặc định |
|---|---|
| station_status | 60 giây |
| station_information | 24 giờ |
| STALE sweep (`active_alerts`) | 30 giây |
| Tính STALE trên Dashboard | Mỗi lần truy vấn |
| Grafana refresh | 30 giây |
| Timezone | America/New_York |

Dữ liệu thời gian trong PostgreSQL sử dụng TIMESTAMPTZ.
Dashboard hiển thị theo giờ địa phương New York.

## 9. Bộ lọc

Dashboard hỗ trợ lọc theo:

- Tên trạm.
- Trạng thái trạm.

Chọn Tất cả ở cả hai bộ lọc để xem toàn bộ hệ thống.

KPI, bản đồ và biểu đồ chỉ tính các trạm có tọa độ.
Bảng chi tiết vẫn giữ các trạm chưa có tọa độ.

## 10. Kiểm tra dữ liệu

### Kiểm tra PostgreSQL

```bash
docker compose exec -T postgres sh -c \
  'exec psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT station_id) AS unique_stations,
    COUNT(lat) AS mapped_stations,
    MAX(collected_at) AS latest_collection
FROM public.station_live;
SQL
```

Kết quả mong đợi:

- total_rows bằng unique_stations.
- mapped_stations lớn hơn 0.
- latest_collection được cập nhật khi Poller hoạt động.

### Kiểm tra Kafka Consumer Lag

```bash
docker compose exec -T kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 \
  --describe \
  --group citibike-postgres-information
```

LAG về 0 khi Consumer xử lý hết dữ liệu hiện có.

### Kiểm tra log

```bash
docker compose --profile pipeline logs --tail=30 \
  gbfs-poller \
  latest-state-consumer \
  station-information-consumer \
  grafana
```

## 11. Xử lý sự cố

| Hiện tượng | Cách kiểm tra |
|---|---|
| Dashboard không xuất hiện | Kiểm tra provisioning và log Grafana |
| No Data | Kiểm tra station_live và Consumer |
| Bản đồ không có nền | Kiểm tra kết nối OpenStreetMap |
| Toàn bộ trạm quá hạn | Kiểm tra Poller, latest-state-consumer và thời gian báo cáo |
| PostgreSQL không khởi động | Kiểm tra xung đột cổng |
| Không có tọa độ | Kiểm tra station-information-consumer |
| station-information-consumer khởi động lại liên tục, log `station_information_latest" does not exist` | Chưa chạy `live_map.sql` trên volume cũ (mục 5.2) |
| Mất tọa độ sau khi tạo lại volume PostgreSQL | `docker compose --profile pipeline restart gbfs-poller`: Poller gửi lại station_information khi khởi động, không phải chờ 24 giờ |

## 12. Dừng hệ thống

```bash
docker compose --profile pipeline stop \
  gbfs-poller \
  latest-state-consumer \
  station-information-consumer \
  grafana
```

Nếu không còn dịch vụ khác sử dụng hạ tầng:

```bash
docker compose stop kafka minio postgres
```

Không sử dụng docker compose down -v nếu cần giữ dữ liệu.
