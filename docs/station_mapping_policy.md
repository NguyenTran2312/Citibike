# Chính sách mapping station ID (MOD-02, #30)

**Trạng thái:** đã hiện thực trong `models/dbt`; quy tắc và các ngưỡng chờ Kien + Khang/Quan xác nhận (`docs/contracts.md`, mục 5).

## Hai hệ ID

| Nguồn | Cột | Ví dụ |
|---|---|---|
| Trip History (`silver.trips`) | `start_station_id`, `end_station_id` | `5000.01` |
| GBFS (`silver.gbfs_station_information`) | `station_id`; `short_name` là cầu nối | `abc`; `5000.01` |

Hai `station_id` không join trực tiếp được. Mapping là `trips.*_station_id = station_information.short_name`.

## Quy tắc

1. **So khớp chuỗi chính xác sau khi trim.** Không ép sang số: `5000.1` và `5000.10` là hai mã khác nhau. `short_name` rỗng coi là NULL. Không đoán theo tên trạm hoặc tọa độ.
2. **Một lần poll duy nhất cho phía GBFS** (`gbfs_station_information_current`): lần poll mới nhất có ít nhất 90% số trạm của lần poll lớn nhất (`station_poll_min_completeness`). Lần poll chưa vào Silver đủ sẽ không bị hiểu nhầm thành hàng loạt trạm biến mất.
3. **Không tự chọn khi trùng, không âm thầm loại trạm.** Mọi ID ở cả hai phía đều có trong bridge, kèm `mapping_status`.

| `mapping_status` | Ý nghĩa | `trip_station_id` | `gbfs_station_id` |
|---|---|---|---|
| `MATCHED` | Đúng một trạm GBFS có `short_name` này | có | có |
| `UNMATCHED_TRIP` | Trip ID không có trong GBFS hiện tại | có | NULL |
| `UNMATCHED_GBFS` | Trạm GBFS không có `short_name`, hoặc chưa có chuyến nào | NULL | có |
| `AMBIGUOUS` | Nhiều trạm GBFS cùng `short_name`: một dòng cho trip ID (nếu có) và một dòng cho mỗi trạm GBFS | một trong hai | một trong hai |

Trip thiếu station ID không tạo dòng trong bridge; `silver.trips` không bị sửa.

## Các bảng (schema `gold`)

| Bảng | Grain | Dùng để |
|---|---|---|
| `gbfs_station_information_current` | 1 dòng = 1 `station_id` GBFS | Danh sách trạm hiện tại |
| `station_id_bridge_current` | 1 dòng = 1 `mapping_key`; mỗi `trip_station_id` có đúng 1 dòng | `LEFT JOIN` từ `silver.trips` hoặc `gold.station_hourly_metrics` theo `trip_station_id`; không nhân đôi số chuyến |
| `station_mapping_snapshot` | 1 dòng = 1 phiên bản `short_name` của 1 `station_id` GBFS (SCD2) | Lịch sử mapping quan sát được |

## Lịch sử (SCD2)

- `short_name` đổi: dòng cũ đóng, dòng mới mở tại `collected_at` của lần poll (không phải giờ chạy dbt). Đổi tên trạm không tạo phiên bản mới.
- Trạm không còn trong lần poll hiện tại: dòng đang mở được đóng theo **giờ chạy dbt**; trạm quay lại thì mở dòng mới.
- Danh sách trạm rỗng làm test `gbfs_station_information_current_not_empty` lỗi và `dbt build` bỏ qua snapshot, nên lịch sử không bị đóng hàng loạt. Chạy `dbt snapshot` riêng lẻ **không** có lớp bảo vệ này.

**Giới hạn:**

- Lịch sử bắt đầu từ lần chạy snapshot đầu tiên. Thay đổi xảy ra rồi mất đi giữa hai lần chạy sẽ không được ghi; nên chạy ít nhất một lần mỗi ngày, theo chu kỳ poll 24 giờ.
- Trip History 01–10/2026 có trước thời điểm quan sát. Dùng `station_id_bridge_current` cho giai đoạn này là **áp ngược mapping hiện tại**, không phải mapping đã kiểm chứng tại thời điểm chuyến đi.
- Nếu mạng lưới thật sự giảm hơn 10% số trạm, mọi lần poll mới sẽ bị coi là chưa đủ. Test cảnh báo `gbfs_station_information_current_is_newest_poll` báo việc này; khi đó cần xem lại ngưỡng.

## Kiểm tra

| Test | Mức |
|---|---|
| Khóa duy nhất/not null, `accepted_values` của `mapping_status` (`schema.yml`) | error |
| `station_id_bridge_current_keeps_all_ids`, `..._status_consistent` | error |
| `gbfs_station_information_current_not_empty` | error |
| `station_mapping_snapshot_scd2_valid`: tối đa một dòng mở mỗi trạm | error |
| `station_hourly_metrics_grain_unique`, `station_hourly_metrics_reconciles_silver_trips` | error |
| `station_id_bridge_current_match_rate`: dưới 95% lượt START/END có ID khớp được (`station_mapping_min_match_rate`; **số tạm, chờ xác nhận**; kết quả đo thật ở dưới) | warn |
| `station_id_bridge_current_no_ambiguous`, `gbfs_station_information_current_is_newest_poll`, `station_mapping_snapshot_no_overlap` | warn |

**Đo trên dữ liệu thật (Trip History 2026-01, đối chiếu với danh sách trạm GBFS lấy ngày 25/12/2026):** 96,5% lượt START/END có ID khớp được (3.494.591 / 3.622.649), không có ID `AMBIGUOUS`. 85 trip ID không khớp; 68 trong số đó có một trạm GBFS hiện tại trong vòng 150 m, nên có thể đã dời chỗ hoặc đổi mã (chưa kiểm chứng). Mới đo một tháng; ngưỡng 95% vẫn là số tạm.

## Cách chạy

Chỉ chạy khi Silver Batch đã `COMPLETE` (`batch/README.md`, "Hợp đồng với bên đọc").

```bash
# Mapping, snapshot và test của chúng (đúng thứ tự, có lớp bảo vệ danh sách rỗng)
docker compose --profile tools run --rm dbt build \
  --select +station_id_bridge_current +station_mapping_snapshot --indirect-selection cautious

# Chạy riêng từng bước
docker compose --profile tools run --rm dbt run --select +station_id_bridge_current
docker compose --profile tools run --rm dbt snapshot --select station_mapping_snapshot
docker compose --profile tools run --rm dbt test \
  --select +station_id_bridge_current +station_mapping_snapshot \
  --indirect-selection cautious

# Hai test của station_hourly_metrics (cần chạy model của #29 trước)
docker compose --profile tools run --rm dbt test \
  --select station_hourly_metrics_grain_unique station_hourly_metrics_reconciles_silver_trips

# Test tích hợp: tự tạo và xóa schema mod02_itest_*, không đụng silver/gold
docker compose --profile tools run --rm -v "$PWD/tests:/app/tests:ro" -w /app \
  --entrypoint python dbt tests/data_quality/test_station_mapping.py -v
```

`--indirect-selection cautious` bỏ qua test cần model ngoài phần được chọn, ở đây là test của `station_hourly_metrics`.
