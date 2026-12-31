# Trip History: tải về, raw staging và Bronze (BAT-01..06)

`downloader.py` đưa các archive Citi Bike NYC theo tháng vào MinIO; `manifest.py`
kiểm tra từng archive và tạo manifest; `legacy.py` chuyển đổi các file
2013–2019; `batch/jobs/trips_bronze.py` load tháng đã kiểm tra vào `lakehouse.bronze.citibike_trips`. Xem
`batch/README.md` về bảng Bronze và `docs/contracts.md` mục 2.2 về
contract lưu trữ.

## Chạy nhanh

```bash
docker compose up -d minio minio-init iceberg-rest catalog-init spark-master spark-worker
docker compose --profile tools run --rm trip-downloader            # TRIP_START_MONTH..TRIP_END_MONTH, mặc định 2026-01..2026-10
docker compose --profile tools run --rm \
  -e TRIP_START_MONTH=2026-01 -e TRIP_END_MONTH=2026-01 spark-batch
```

Cả hai lệnh vẫn xử lý hết các tháng còn lại, rồi exit 1 nếu có tháng nào được
yêu cầu bị lỗi. Unit test chỉ cần `infra/python/requirements.txt`; test Spark
chạy trong image `apache/spark:3.5.6` (xem `tests/README.md`). Nếu dùng PySpark
cài trên máy, phiên bản phải là 3.5.6 như runtime của Compose.

## Nơi lưu output

| Tầng | Vị trí | Ghi chú |
|---|---|---|
| Archive raw | `s3://raw/trip_history/nyc/year=YYYY/month=MM/<YYYYMM>-citibike-tripdata.zip` | Chỉ upload sau khi đã kiểm tra đầy đủ |
| Manifest | `s3://raw/trip_history/nyc/year=YYYY/month=MM/manifest.json` | Ghi cuối cùng; là tín hiệu sẵn sàng duy nhất |
| CSV staging | `s3://raw/trip_history/staging/YYYY-MM/<generation>/<file>.csv` | `<generation>` = 16 ký tự hex đầu của SHA-256 archive; đúng từng byte của member trong ZIP (2013–2019: đã chuyển đổi, xem bên dưới) |
| Bronze | `lakehouse.bronze.citibike_trips` (Trino `iceberg.bronze.citibike_trips`), file nằm dưới `s3://warehouse/bronze/citibike_trips/` | Partition `source_month` |

## Input được hỗ trợ

- Archive: đúng tên NYC `<YYYYMM>-citibike-tripdata.zip` (hoặc `.csv.zip`).
  Không bao giờ dùng archive `JC-*` (Jersey City); tháng không có archive NYC
  là lỗi, không phải cảnh báo.
- Archive theo năm: 2020–2023 được phát hành dạng `<YYYY>-citibike-tripdata.zip`,
  bên trong có một `<YYYYMM>-citibike-tripdata.zip` cho mỗi tháng. Khi tháng không
  có archive riêng, file năm được tải một lần cho mỗi lần chạy, rồi ZIP của tháng
  được lấy ra, kiểm tra, lưu và staging như mọi tháng khác. Trong manifest,
  `archive_name`, `size_bytes` và `sha256` mô tả ZIP của tháng;
  `source_url`, `source_etag` và `source_size` mô tả archive năm.
- 2013–2019 là archive theo năm chứa các CSV có 15 cột cũ; xem mục
  "2013–2019" bên dưới.
- CSV chuyến đi: các member của ZIP có đuôi `.csv`, ở mọi độ sâu, trừ những gì nằm
  dưới thành phần `__MACOSX/` và file ẩn/AppleDouble (`.*`, `._*`). Các member khác
  không được staging nhưng vẫn được kiểm tra CRC. CSV được staging theo tên file; tên
  phải khớp `[A-Za-z0-9][A-Za-z0-9._-]*\.csv` và không trùng trong archive
  (không phân biệt hoa thường); hai member trùng tên file làm archive bị từ chối.
- Dạng CSV: RFC 4180, UTF-8 không BOM, phân tách bằng `,`, ngoặc kép `"`, dấu ngoặc
  kép được escape bằng cách viết đôi; field trong ngoặc kép có thể chứa dấu phẩy và
  xuống dòng. Dòng trống được bỏ qua. Header phải đúng 13 field nguồn, đúng thứ tự
  (`docs/contracts.md` mục 1.1). Mỗi bản ghi phải có 13 field.
- Mỗi tháng có ít nhất một bản ghi chuyến đi.

Mọi trường hợp khác bị từ chối trước khi upload với `ArchiveValidationError`
(lỗi cố định, không retry). `row_count` trong manifest là số bản ghi CSV
logic (`csv.reader`), không phải số dòng vật lý; `multiline_records`
đếm các bản ghi có xuống dòng bên trong field có ngoặc kép. Bronze đọc theo
cùng dạng CSV và yêu cầu số bản ghi của từng file phải khớp.

## 2013–2019

Các file này không có `ride_id` và `rideable_type`. `legacy.py` ghi lại mỗi CSV
với 13 field của contract để staging, mỗi bản ghi gốc thành một bản ghi, nên
Bronze và Silver đọc các tháng này như mọi tháng khác. ZIP raw của tháng được tạo
từ archive năm và giữ nguyên các CSV gốc, gồm cả những cột không được staging
(`tripduration`, `bikeid`, `birth year`, `gender`).

| Field staging | Lấy từ |
|---|---|
| `ride_id` | **Được sinh ra, không phải ID của Citi Bike:** `legacy-` + 32 ký tự hex đầu của SHA-256 trên đủ 15 giá trị gốc (sau bước làm sạch bên dưới), nối bằng `0x1F` |
| `rideable_type` | Để trống (`NULL` ở Bronze): nguồn không có |
| `started_at`, `ended_at` | `starttime`, `stoptime`; `9/1/2014 0:05` được viết lại thành `2014-09-01 00:05:00` để Silver parse được. Giá trị khác giữ nguyên |
| Tên, ID, tọa độ trạm | Giữ nguyên giá trị; ID viết dạng `3162.0` thành `3162` |
| `member_casual` | `usertype`: `Subscriber` → `member`, `Customer` → `casual`; giá trị khác giữ nguyên |

`NULL` và `\N` thành rỗng. ID được sinh giống nhau ở mọi lần chạy. Bản ghi lặp
giống hệt có cùng ID, nên Silver chỉ giữ một. Chỉ cần khác một giá trị, ví dụ
số xe, là ra ID khác. Để tìm các chuyến này, dùng
`ride_id LIKE 'legacy-%'`.

2013 và 2018 chứa mỗi tháng hai lần: một file đầy đủ
(`<YYYYMM>-citibike-tripdata.csv`) và các phần đánh số có cùng các chuyến đó.
Khi có file đầy đủ thì chỉ dùng file đó.

Một số tháng của 2015 chỉ ghi giờ đến phút, nên giây là `00`.

SHA-256 của archive không bao gồm bước chuyển đổi: sau khi sửa `legacy.py`,
hãy xóa manifest của các tháng bị ảnh hưởng để chúng được staging lại.

## Manifest (version 2)

`month`, `source_url`, `archive_name`, `raw_key`, `size_bytes`, `sha256`,
`raw_object_etag`, `source_etag`/`source_size`/`source_last_modified` (từ danh sách
của bucket), `zip_members` (mọi member), `generation`, `staging_prefix`,
`total_records`, `csv_dialect`, `status`, `error_message`, `downloaded_at`, và
với mỗi CSV: `member_name` (đường dẫn trong ZIP), `source_file`, `staged_key`,
`size_bytes`, `sha256`, `zip_crc32`, `headers`, `row_count`,
`multiline_records`, `object_etag`, `source_headers` (header gốc của
CSV 2013–2019 đã chuyển đổi, còn lại là `null`; khi đó `size_bytes`, `sha256` và
`headers` mô tả file đã chuyển đổi, `zip_crc32` mô tả file gốc).

`status` là `ready` (mọi object trong danh sách đã upload và kiểm tra) hoặc `staging`
(đã rút trạng thái sẵn sàng: các object trong manifest sắp bị hoặc đang bị
ghi đè; `error_message` nêu lý do). Bronze chỉ nhận manifest version 2 có trạng thái
`ready`. Manifest của PR #41 (không có version, status
`staged`) được lần chạy downloader kế tiếp tạo lại.

## Quy trình publish, dùng lại và refresh

Với mỗi tháng, downloader:

1. **Dùng lại** manifest `ready` khi danh sách của bucket vẫn cho cùng
   ETag và size của archive, và mọi object đã lưu (ZIP raw và từng
   CSV staging) có size và ETag lúc upload đúng như manifest ghi. Không
   tải hay ghi gì.
2. Nếu không, **tải** về thư mục tạm (retry xem bên dưới), so nội dung với
   `Content-Length` và size trong danh sách của bucket, kiểm tra cấu trúc ZIP và CRC
   của mọi member, giải nén các CSV chuyến đi và kiểm tra chúng. Chưa upload gì cho
   tới khi bước này đạt, nên lần tải lỗi hoặc archive không hợp lệ không làm thay đổi
   tháng đã lưu.
3. Nếu archive mới **giống hệt từng byte** với tháng `ready` (cùng SHA-256)
   và các object đã lưu đều đạt kiểm tra, chỉ cập nhật metadata nguồn trong
   manifest.
4. Nếu không, publish theo thứ tự sau, kiểm tra size của từng object đã lưu:
   1. upload các CSV dưới prefix theo generation của archive. Archive thay đổi
      thì có generation mới, nên trong lúc này tháng `ready` hiện tại vẫn `ready` và
      các object của nó không bị đụng tới;
   2. **rút trạng thái sẵn sàng**: ghi lại manifest `ready` hiện tại với status
      `staging`, ngay trước khi ghi đè bất kỳ object nào trong danh sách của nó. Với
      archive thay đổi, object đó là ZIP raw, vì key của nó cố định; khi sửa
      cùng generation (một object staging bị xóa hoặc bị thay), bước này được
      làm trước khi ghi lại các CSV. Nếu lần ghi này lỗi thì không có gì bị
      ghi đè và tháng cũ vẫn `ready`;
   3. upload ZIP raw vào key cố định của nó;
   4. **ghi manifest `ready` mới sau cùng**.
5. Xóa các object staging của tháng mà manifest mới không liệt kê
   (generation cũ, member bị xóa hoặc đổi tên, layout phẳng của PR #41).

Khi bị ngắt giữa chừng: trước bước 4.2, manifest `ready` cũ (nếu có) không
đổi và mọi object trong danh sách của nó còn nguyên. Từ bước 4.2 đến khi 4.4 thành công,
tháng ở trạng thái `staging`: Bronze từ chối tháng đó và giữ các dòng Bronze đã
commit. Vì vậy, dù bị ngắt ở bất kỳ bước nào trên đây, manifest `ready` không bao giờ
liệt kê ZIP raw hay CSV có byte khác với nó (với điều kiện chỉ có một writer).
Chạy lại downloader sẽ tải lại archive và hoàn tất tháng đó
(manifest đã bị rút không bao giờ được dùng lại). Bronze load lại được tháng khi
manifest mới ở trạng thái `ready`.

**Không giữ lịch sử raw.** Key của ZIP raw là cố định: sau bước 4.3,
phiên bản archive trước không còn (chỉ còn metadata của nó trong manifest
đã bị rút). Các generation staging cũ bị xóa ở bước 5. Muốn giữ các
phiên bản raw cũ thì cần key raw có version; việc này không thuộc milestone này.

Tùy chọn (flag hoặc biến môi trường):

| Tùy chọn | Tác dụng |
|---|---|
| `--refresh` / `TRIP_REFRESH=1` | Tải lại mọi tháng và so SHA-256 với manifest `ready`; chỉ staging lại nếu khác |
| `--verify-content` / `TRIP_VERIFY_CONTENT=1` | Đọc lại mọi object đã lưu và so SHA-256 thay vì tin vào size + ETag (phát hiện hỏng dữ liệu không đi qua S3 API) |
| `TRIP_HTTP_ATTEMPTS` (4), `TRIP_HTTP_BACKOFF_SECONDS` (5), `TRIP_HTTP_TIMEOUT_SECONDS` (300) | Chính sách retry bên dưới |
| `TRIP_LIST_URL`, `TRIP_BASE_URL` | URL danh sách của bucket nguồn và URL gốc của archive (test trỏ chúng tới server fixture) |

## Retry và cách xử lý lỗi

- HTTP 408/425/429/500/502/503/504, lỗi kết nối và TLS, timeout, nội dung
  bị cụt và size không khớp (`Content-Length` hoặc danh sách của bucket) được thử tối đa
  `TRIP_HTTP_ATTEMPTS` lần tính tổng cho mỗi request, với exponential backoff
  (`TRIP_HTTP_BACKOFF_SECONDS` × 2ⁿ, tối đa 60 s). Áp dụng cho
  danh sách của bucket (đọc tiếp các trang `IsTruncated`) và cho từng archive.
- Lần tải archive bị đứt sẽ tải tiếp từ chỗ đã dừng (`Range` với
  `If-Range` theo ETag; file đã thay đổi thì tải lại từ đầu). Lần đó chỉ bị tính vào
  số lần thử nếu tải thêm được dưới 1 MiB dữ liệu mới. Không giữ lại gì giữa các lần chạy.
- HTTP 404 và các lỗi client khác, ZIP không hợp lệ, lỗi CRC và lỗi CSV/schema
  báo lỗi ngay lần đầu.
- Các lệnh gọi MinIO dùng retry chế độ standard của botocore (5 lần).
- Tháng lỗi được báo và job chạy tiếp tháng sau;
  process exit 1 nếu có tháng nào lỗi hoặc không đọc được danh sách.
- Bronze exit 1 nếu có tháng nào lỗi; tháng lỗi giữ nguyên các dòng Bronze
  trước đó (xem `batch/README.md`).

## Giả định

- **Một writer.** Mỗi tháng chỉ có một downloader tại một thời điểm, và không chạy Bronze
  cho một tháng khi downloader đang staging lại tháng đó. Không có gì bắt buộc điều này; hai
  downloader chạy song song, hoặc Bronze đọc trong lúc generation cũ đang bị
  xóa (bước 5), có thể lỗi và khi đó phải chạy lại.
- Mặc định, việc dùng lại tin vào S3 API: object bị thay qua S3 có ETag
  mới và được phát hiện; byte bị đổi trên đĩa của MinIO mà ETag không đổi thì
  chỉ `--verify-content` phát hiện được. Riêng `--refresh` không thay đổi điều đó:
  nó tải lại nguồn, nhưng khi nguồn không đổi thì vẫn kiểm tra
  các object đã lưu theo size + ETag, trừ khi có thêm
  `--verify-content`.
- Bronze kiểm tra **cấu trúc**, không kiểm tra nội dung có đúng nguyên bản: trạng thái
  manifest, object có tồn tại và đúng size, header, dạng CSV và số bản ghi từng file. Bronze
  không hash object hay so ETag, nên nếu ai đó sửa trực tiếp giá trị trong CSV staging mà
  size, header và số bản ghi không đổi thì dữ liệu đó vẫn được load. Kiểm tra nội dung là
  việc của downloader: chạy nó (kèm `--verify-content` nếu lo dữ liệu trên đĩa bị
  hỏng) trước Bronze. Mỗi generation được downloader ghi một lần và không
  bị sửa.
- Archive nguồn được nhận diện bằng ETag và size trong danh sách; thay đổi ở nguồn
  mà giữ nguyên cả hai thì chỉ `--refresh` thấy được.
- Thư mục tạm cần đủ chỗ cho ZIP và các CSV đã giải nén của một tháng
  (`choose_temp_root` yêu cầu 10 GB trống). Thư mục này chỉ được chọn khi có tháng
  phải tải; tháng được dùng lại không cần chỗ tạm, và khi không đủ
  chỗ thì chỉ những tháng cần tải bị lỗi.
- Tháng ở đây là tháng của archive, không phải của từng chuyến: một archive cũng chứa
  vài chuyến bắt đầu ngoài tháng đó (266 trên 1,816,391 ở 2026-01). Dùng
  `started_at`, không dùng `source_month`, để lấy tháng bắt đầu.
