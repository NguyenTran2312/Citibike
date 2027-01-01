# Runbook sự cố pipeline GBFS trên một máy (INF-04)

Dùng khi một thành phần của pipeline streaming chết, treo hoặc mất dữ liệu trên stack local. Hệ thống **phục hồi** sau sự cố, không chạy liên tục trong lúc sự cố: mỗi service chỉ có một bản, trên cùng một máy ([contracts.md](contracts.md) mục 2.1).

Chạy mọi lệnh ở thư mục gốc repository. Không xóa volume, checkpoint hay dữ liệu để "sửa" sự cố; không bước nào dưới đây cần việc đó.

## 1. Kiểm tra nhanh

Dự án chưa có cảnh báo tự động, nên phải tự chạy các lệnh này (chỉ đọc):

```bash
docker compose --profile pipeline ps -a
```

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d citibike -c "SELECT count(*) AS stations, now() - max(collected_at) AS delay FROM station_status_latest"'
```

```bash
docker compose exec trino trino --execute "SELECT date_diff('second', max(collected_at), current_timestamp) AS delay_seconds FROM iceberg.silver.gbfs_status"
```

```bash
docker compose --profile pipeline exec gbfs-poller find /app/data/gbfs -name raw.json -mmin +3
```

| Kết quả | Bình thường | Nếu không |
|---|---|---|
| Container | `Up`; các job `*-init` là `Exited (0)` | Tìm service trong mục 2 |
| Độ trễ PostgreSQL | Dưới 2 phút | Kafka, PostgreSQL, `gbfs-poller` hoặc `latest-state-consumer` |
| Độ trễ Silver | Dưới 12 phút với trigger mặc định 5 phút (dữ liệu chờ một lượt để vào Bronze, thêm một lượt để vào Silver) | MinIO, catalog hoặc Spark |
| Lần polling bị giữ lại | Không in gì | Chạy lệnh gửi lại (mục 3) |

## 2. Sự cố và cách xử lý

"Tự chạy lại" nghĩa là Docker khởi động lại container khi process bên trong chết. Docker **không** làm vậy với container bị `docker kill`/`docker stop`, bị treo hoặc đã bị xóa.

| Sự cố | Trong lúc sự cố | Cần làm |
|---|---|---|
| Kafka chết | Không service nào nhận dữ liệu mới; lần polling không gửi được thì được giữ lại | Tự chạy lại. Nếu đang dừng: `docker compose start kafka`. Sau đó **luôn** gửi lại (mục 3) |
| MinIO chết | PostgreSQL vẫn cập nhật; Bronze/Silver dừng; file raw được giữ lại | Tự chạy lại. Nếu đang dừng: `docker compose start minio`. Sau đó gửi lại (mục 3) |
| MinIO treo (container `Up` nhưng không trả lời) | Như trên | `docker compose restart minio`, sau đó gửi lại (mục 3) |
| Iceberg catalog chết | PostgreSQL vẫn cập nhật; `spark-streaming` tự chạy lại nhiều lần | Tự chạy lại. Nếu đang dừng: `docker compose start iceberg-rest`. Không cần gửi lại |
| Spark worker hoặc master chết | PostgreSQL vẫn cập nhật; Bronze/Silver dừng | Tự chạy lại, không cần làm gì |
| Container `spark-master` bị **tạo lại** (`up -d` sau khi đổi cấu hình, `--force-recreate`) | `spark-streaming` vẫn `Up` nhưng đứng yên; log dừng ở `Disconnected from Spark cluster! Waiting for reconnection...` | `docker compose --profile pipeline restart spark-streaming` |
| Mất volume PostgreSQL | Bronze/Silver vẫn cập nhật | `docker compose up -d postgres`. Lần polling kế tiếp làm đầy lại bảng; không khôi phục trạm đã rời feed và `opened_at` cũ của cảnh báo |
| Cả stack bị dừng | Không có dữ liệu mới | `docker compose --profile pipeline up -d`, sau đó gửi lại (mục 3) |
| Máy hoặc Docker Desktop khởi động lại | Docker tự chạy lại container, nhưng một số có thư mục rỗng | Mục 4, sau đó gửi lại (mục 3) |

Không thấy trong bảng: xem `docker compose logs --tail 100 <service>` và [infra/README.md](../infra/README.md) mục 5. Query Bronze dừng vì Kafka đã xóa offset (Spark dừng quá 7 ngày): [streaming/README.md](../streaming/README.md), mục "Kafka mất dữ liệu".

## 3. Gửi lại các lần polling bị giữ lại

Chờ hơn 3 phút sau khi Kafka và MinIO chạy lại, rồi:

```bash
docker compose --profile pipeline exec gbfs-poller sh -c "find /app/data/gbfs -name raw.json -mmin +3 -printf '%T@ %h\n' | sort -n | cut -d' ' -f2 | xargs -r -n 1 python -m ingestion.gbfs.poller --replay"
```

- Chạy được khi poller đang chạy: `-mmin +3` bỏ qua lần polling đang xử lý (dưới 2 phút).
- Chạy thừa không hại: không có gì bị giữ thì lệnh không làm gì, còn message gửi hai lần không gây trùng ở Silver và PostgreSQL.
- Mỗi thư mục một process: thư mục không gửi lại được (feed lỗi) không chặn các thư mục sau, và lệnh thoát với mã khác 0. Không chạy hai lệnh này cùng lúc.

## 4. Sau khi máy hoặc Docker Desktop khởi động lại (WSL)

Docker Desktop chạy container trước khi gắn xong thư mục từ WSL. `airflow-scheduler` khi đó không chạy (`failed to fulfil mount request`) và không được thử lại; `spark-master`, `spark-worker`, `grafana` và `airflow-webserver` chạy với thư mục rỗng mà không báo lỗi. Grafana vẫn giữ dashboard cũ nhưng không nhận file dashboard mới. Streaming vẫn chạy đúng, nhưng bước kiểm tra tài nguyên của AIR-02 cần `spark-defaults.conf` trong worker. Khi không có job nào chạy:

```bash
docker restart citibike-spark-master-1 citibike-spark-worker-1 citibike-airflow-scheduler-1 citibike-grafana-1
```

Kiểm tra: `docker exec citibike-spark-worker-1 ls /opt/spark/conf` phải in ra `spark-defaults.conf`. Không cần restart `airflow-webserver`: nó đọc DAG từ database. Nếu đã restart và log lặp lại `Already running on PID ... (or pid file ... is stale)`, tệp PID của lần chạy trước còn trong container: `docker exec citibike-airflow-webserver-1 rm /opt/airflow/airflow-webserver.pid`, rồi `docker restart citibike-airflow-webserver-1`.

## 5. Nghiệm thu

**Trạng thái: Project Owner (Nguyen) nghiệm thu ngày 2026-12-24** với các giới hạn ở mục 6, gồm việc Silver có thể mất 605 giây khi trigger là 5 phút. Bốn tiêu chí được duyệt ngày 2026-12-22:

| Tiêu chí | Kết quả | Bằng chứng |
|---|---|---|
| **AC1** Không mất message Kafka đã xác nhận; mỗi lần polling đã ghi `raw.json` phải hoàn tất hoặc được giữ lại | Đạt | Mọi kịch bản: từng message trong Kafka có trong Bronze, đúng vị trí và nội dung |
| **AC2** Không trùng ở Bronze và Silver; PostgreSQL khớp Silver | Đạt | Như trên; `test_9` cố ý làm hỏng dữ liệu và mọi lỗi đều bị báo |
| **AC3** Kafka ghi lại được ≤ 60 giây, PostgreSQL có dữ liệu mới ≤ 240 giây, Silver ≤ 600 giây | Đạt với trigger 30 giây; với trigger mặc định 5 phút Silver có thể tới 605 giây, bằng lúc không có sự cố | Bảng dưới và mục 6 |
| **AC4** Tối đa một lệnh cho mỗi sự cố, không sửa dữ liệu hay checkpoint bằng tay | Đạt, nếu không tính lệnh bật lại service đang dừng | Mục 2 và 3: lệnh gửi lại, hoặc không cần lệnh nào |

Kịch bản và cách đo: [tests/README.md](../tests/README.md), mục "Mất hoặc trùng dữ liệu sau sự cố". Thời gian **chậm nhất**, tính bằng giây, trong các lượt chạy xanh trên GitHub (workflow `integration`, `ha_recovery=true`):

| Test | Sự cố | Kafka | PostgreSQL | Silver | Số lượt | Lần polling phải gửi lại |
|---|---|---|---|---|---|---|
| `test_2` | Kafka crash | 28 | 61 | 122 | 3 | 0–1 |
| `test_3` | Kafka dừng 90 giây | 19 | 55 | 94 | 3 | 2 |
| `test_4` | MinIO dừng 90 giây | – | 31 | 90 | 3 | 2 |
| `test_5` | MinIO treo 180 giây | – | 61 | 125 | 3 | 3 |
| `test_6` | Catalog dừng 90 giây | – | 31 | 84 | 3 | – |
| `test_7` | Spark worker crash | – | 42 | 84 | 2 | – |
| `test_8` | Spark master crash | – | 60 | 114 | 2 | – |
| `test_10` | Kill cả stack, chạy lại sai thứ tự | 30 | 64 | 141 | 1 | 1 |
| `test_11` | Mất volume PostgreSQL | – | 60 | 122 | 1 | – |

Ba lượt chạy xanh: [51280254414](https://github.com/NguyenTran2312/Citibike/actions/runs/51280254414) (`93978c8`), [51344461345](https://github.com/NguyenTran2312/Citibike/actions/runs/51344461345) (`b36d698`), [51360739573](https://github.com/NguyenTran2312/Citibike/actions/runs/51360739573) (`34e10b3`).

Diễn tập ngày 2026-12-24 trên một project riêng, chạy nguyên văn các lệnh của mục 1 đến 3:

| Tình huống | Lệnh | Kết quả |
|---|---|---|
| Tạo lại `spark-master` khi streaming đang chạy | `restart spark-streaming` | Trước lệnh: log và triệu chứng đúng như mục 2. Sau lệnh: Silver có dữ liệu mới sau 85 giây (trigger 30 giây) |
| Kill cả stack | `up -d`, rồi gửi lại | PostgreSQL 57 giây, Silver 244 giây (trigger 5 phút); một lần polling được gửi lại |
| MinIO treo | `restart minio` | Healthy sau 14 giây |

Sau diễn tập, dữ liệu không mất, không trùng. Người thực hiện là tác giả runbook; chưa có người khác làm theo.

Lỗi tìm được nhờ các bài thử:

- **Spark master chết làm streaming treo vô hạn** (hơn 10 phút không có dữ liệu mới, không báo lỗi). Đã sửa bằng `SPARK_MASTER_OPTS` trong `docker-compose.yml` ([PR #59](https://github.com/NguyenTran2312/Citibike/pull/59)).
- **Lần polling bị giữ lại dù Kafka trở lại sau 28–32 giây**, vì producer chỉ chờ 30 giây (`message.timeout.ms`). Vì vậy luôn gửi lại sau khi Kafka chết.

Mục 2.4 của [contracts.md](contracts.md) (Spark crash trước và sau khi ghi Iceberg, checkpoint đã hoàn tất) được kiểm ở `tests/integration/test_spark_recovery.py`, không làm lại ở đây.

## 6. Giới hạn

- **Một máy vẫn là một điểm hỏng.** Hỏng máy, ổ đĩa hoặc mất volume của MinIO, Kafka hay catalog không nằm trong phạm vi và chưa có quy trình khôi phục.
- **Mất điện thật chưa được thử.** Test chỉ kill container, nên không mô phỏng dữ liệu máy chưa kịp ghi xuống ổ đĩa.
- **Phải có người phát hiện.** Không có cảnh báo khi Bronze/Silver ngừng cập nhật; Kafka chỉ giữ message 7 ngày.
- **AC3 đo với trigger 30 giây.** Với trigger mặc định 5 phút, dữ liệu mới tới Silver sau tối đa 605 giây **dù không có sự cố**, tức vượt mốc 600 giây do cách đặt trigger. Đo ở thời điểm bất lợi nhất, một lần: không sự cố 605 giây, Spark worker crash cũng 605 giây.
- **GBFS giả lập**, 2.519 trạm, lần polling nào cũng đủ trạm. Mỗi kịch bản mới chạy 1–3 lượt trên GitHub.
