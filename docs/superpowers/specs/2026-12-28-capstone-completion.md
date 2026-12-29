# Citi Bike — thiết kế hoàn tất Historical, Gold orchestration và INT-01

**Ngày:** 28/12/2026. **Trạng thái:** đề xuất để Project Owner duyệt; chưa sửa product code hoặc chạy backfill.  
**Baseline:** main `c117766c2caebbdd1103c1b2549e8ae090e049d6`, sau merge PR #63.  
**Mục tiêu:** hoàn tất ba hạng mục Owner vừa nêu, theo [scope gốc](https://github.com/NguyenTran2312/Citibike/blob/2ea55411f92ea89614a07322f8f16c322c797de1/docs/scope.md), tái sử dụng Core đã nghiệm thu và PR #63 D1–D4.

## 1. Những gì đã biết và giữ nguyên

- Historical hiện có sáu panel đọc `iceberg.silver.trips`; datasource mặc định còn là Silver. Chưa đủ các câu hỏi phân tích trong scope.
- Gold và current bridge đã nằm trên main qua PR #63, cùng raw-bound poll guard. Đếm theo D1, mapping theo D2, observed history không phải temporal/as-of bridge theo D3, match rate 95% WARN theo D4.
- AIR-02 là DAG manual, paused-on-creation, một active run/task. Tám task hiện tại kết thúc ở Silver publication gate và Trino readiness; summary kiểm execution lineage của từng producer.
- `citibike_job.py` đã loại trừ mọi one-off `dbt` với các Batch writer khác, nhưng chưa có fixed dbt job alias. `dbt` service mặc định entrypoint là dbt, không phải guarded Python wrapper.
- Resource admission đã xét domain backing storage, độ mới report và toàn bộ Bronze month union khi chạy Silver. Không được bỏ gate chỉ để chạy full dataset.
- Local analysis có inventory 10 ZIP / 42 CSV / 40,231,898 source records, 7,865,994,896 uncompressed CSV bytes (~7.33 GiB). Đây là inventory đã lưu, chưa phải một full end-to-end run ở candidate mới. Nếu source/checksum thay đổi phải giải thích, không sửa expected counts để che chênh lệch.
- Windows D còn ~11 GB, C ~32 GB; Docker Desktop backing trên D, WSL Ubuntu backing trên C. WSL filesystem báo ~931 GB free là virtual capacity, không thay thế physical-drive proof. Docker memory hiện ~9.7 GiB. Chưa có peak-budget proof cho toàn Jan–Oct mới.

Nguồn đã đọc: dashboard JSON/tests, datasource provisioning, AIR-02 DAG/metadata/launcher/resource contracts, `analysis_2026_01_10/` inventory và resource observations chỉ đọc. Không thay main/local services hoặc volume nào trong bước khảo sát này.

## 2. Cách triển khai đề xuất và phương án đã cân nhắc

**Chọn triển khai theo ba mốc nối tiếp, mỗi mốc có output và acceptance riêng.** Dashboard dùng Gold đã có; sau đó mở rộng orchestration đúng lineage; cuối cùng mới chạy dữ liệu thật khi admission cho phép. Thực hiện native trong phiên chính, trên workspace/stack cô lập; chưa tự commit/push/merge các thay đổi mới.

| Phương án | Hệ quả | Đề xuất |
|---|---|---|
| Hoàn thiện trên các interface hiện có; thêm một task dbt build + tests vào DAG sau Trino readiness | Reuse launcher single-writer, Silver gate và execution lineage; cần extend các task/result/resource contracts liên quan và tests của delta | **Khuyến nghị**: ít lớp điều phối mới, thẳng với scope |
| Tạo DAG/orchestrator cha–con riêng cho Gold | Giữ nguyên graph tám task nhưng phải thêm liên kết run cha–con, retry/clear/stale-result semantics và ownership mới | Không chọn ở capstone này vì tăng surface vận hành không cần thiết |
| Gộp mọi thay đổi và chạy ngay Jan–Oct trên stack development | Khó tách lỗi và tạo áp lực đĩa trong khi chưa có budget; có thể ảnh hưởng dữ liệu đang giữ | Không thực hiện |

Quyết định kỹ thuật đề xuất trong tài liệu này chưa được ghi là owner approval. D1–D4 đã được chấp nhận trước đó không bị mở lại.

## 3. Mốc 2 — Historical dashboard hoàn chỉnh trên Gold

### Nguồn và sản phẩm

- Giữ UID dashboard/provisioning pattern hiện có và Live dashboard.
- Chuyển datasource mặc định về Gold; truy vấn dùng fully qualified Gold relations để không phụ thuộc ngầm vào default schema.
- Analytics chỉ đọc `gold.station_hourly_metrics`; khi cần tên trạm dùng LEFT JOIN `gold.station_id_bridge_current`, giữ Trip station ID làm khóa. Label fallback về Trip ID. Không join observation history.
- Không dùng lại Silver làm fallback âm thầm khi Gold thiếu/lỗi. Thể hiện lỗi/không có dữ liệu đúng thực tế.
- Hai panel kiểm đếm đầu START/END đủ điều kiện, biểu đồ giờ trong ngày, biểu đồ thứ trong tuần, Top 10 START, Top 10 END và Station Demand.
- Giữ NULL-station bucket trong tổng/giờ/thứ theo D1; Top 10 trạm loại NULL vì đó không phải một trạm định danh. Station Demand ghi rõ dòng không rõ station nếu hiển thị.
- Không dùng approximate distinct như đối soát số chuyến. Không cộng hai hướng thành tổng chuyến.

### Phác thảo bố cục, theo style Grafana hiện có

```text
Khoảng ngày/giờ New York | Trạm (Trip ID / current name) | Hướng cho biểu đồ: START / END

[Eligible START count]                 [Eligible END count]
[Theo giờ trong ngày 00..23]           [Theo thứ trong tuần Mon..Sun]
[Top 10 START stations]               [Top 10 END stations]
[Station Demand: Trip station ID | current label | START | END]
```

- START/END KPI, Top 10 và các cột Station Demand có hướng cố định theo tên; direction selector chỉ áp dụng hai biểu đồ giờ/thứ, mặc định START. Mô tả phải nói rõ điều này để bộ lọc không ngầm đổi nghĩa KPI.
- Date range và station filter áp dụng tất cả panel nghiệp vụ. START dùng local start buckets, END dùng local end buckets, không bắt END đi theo giờ START.
- Gold có grain một giờ: UI/description phải ghi giới hạn này. Mặc định Jan 1 đến trước Nov 1, 2026 theo New York. Không quảng cáo lọc chính xác từng phút từ dữ liệu đã aggregate theo giờ; hành vi ở biên giờ phải được mô tả và fixture kiểm chứng.
- Giờ hiển thị/filter phải được đối chiếu trên trình duyệt có timezone máy khác New York; giữ các định nghĩa DST đã duyệt. Không mặc định plugin xử lý timezone đúng chỉ vì SQL test PASS.
- Hiển thị rõ số chuyến/lượt công khai trong Trip History và giới hạn current labels áp lên dữ liệu lịch sử.

### Files dự kiến

`infra/grafana/dashboards/citibike-historical.json`, `infra/grafana/datasources.yml`, `tests/unit/test_grafana_historical_dashboard.py`, tài liệu dashboard/infra tương ứng; thêm fixture/query verification cô lập trong `tests/data_quality/` hoặc pattern integration hiện có.

### Acceptance

- Đủ câu hỏi trong scope; mọi truy vấn analytics đọc Gold, rawSQL/format đúng plugin.
- Đối chiếu từng panel với expected fixture viết độc lập: NULL station, duplicate mapping candidates, text-decimal IDs, empty result, range/endpoint boundaries, DST và weekday order.
- Filter station không nhân trips; Top 10 có deterministic tie ordering; NULL không biến thành một top station.
- Browser thực hiển thị mọi panel/filter; số liệu khớp SQL/fixture. Query error không được chuyển thành 0 giả.

## 4. Mốc 3 — Gold/DQ trong orchestration

### Graph đề xuất

```mermaid
flowchart LR
  A[Validate + infrastructure] --> B[Download]
  B --> C[Bronze receipt]
  C --> D[Bound Silver]
  D --> E[Silver COMPLETE gate]
  E --> F[Trino readiness]
  F --> G[Guarded dbt build + Gold/DQ tests]
  G --> H[Lineage-validated summary]
```

- Thêm một task cố định `dbt_gold_and_quality` sau `check_trino_readiness`, tổng graph mới chín task; dbt build thực hiện model và tests phụ thuộc trong cùng job. Không cần tạo thêm scheduler/service điều phối mới.
- Task chạy one-off container qua launcher hiện có, dùng Python guarded entrypoint PR #63 bằng cấu hình deployment tin cậy. Không đưa command, SQL, path, proof vars hoặc schema tùy ý vào DagRun conf; conf vẫn chỉ có tháng hợp lệ.
- Giữ gate Silver exit 0 + COMPLETE đúng run/snapshot; Gold chỉ chạy sau gate/readiness thành công. Không coi một COMPLETE cũ là output của DagRun hiện tại.
- dbt đọc toàn union Silver hiện tại: resource admission phải budget toàn dataset, không chỉ tháng đang nhập. Giữ raw-bound GBFS proof/pinned snapshot và one-writer boundary.
- Giữ job exit code và artifact status thực: error/refusal/unknown làm task và final summary FAILED; WARN theo D3/D4 vẫn được chấp nhận. Không đánh đồng dbt error với skipped/success.
- Result metadata nhỏ, có execution identity, consumed Silver publication, input snapshots, target và kết quả build/test. Không nhét full station inventory vào XCom.
- Clear/retry upstream làm stale kết quả Gold và summary cho tới khi thực thi lại đúng lineage. Lịch sử tám-task AIR-02 giữ làm evidence của phiên bản trước, không được đổi nhãn thành đã chạy Gold.
- DAG tiếp tục manual/paused, một active run/task và pool theo contract. Không tự bật lịch định kỳ hoặc enable shared dev DAG trong công việc này.

### Files dự kiến

`infra/airflow/dags/batch_pipeline.py`, các registry/result validators và task wrapper liên quan trong `infra/airflow/launcher/air02_{contracts,tasks,resources,launch}.py`, fixed job alias trong `citibike_job.py`, overlay `infra/airflow/compose.batch.yml`, adapter/helper Gold nhỏ trong `models/` nếu cần output contract; focused tests ở `tests/unit`, `tests/airflow`, integration harness riêng và runbook.

Đây là extend interface bắt buộc bởi task Gold mới, không phải rewrite AIR-01/02. Mỗi thay đổi phải được trace về dependency/result/resource requirement; không mở lại toàn bộ gate/audit Core đã nghiệm thu.

### Acceptance

- DAG graph, role/service/entrypoint và pool đúng; no-op hay dbt debug không được tính đã chạy Gold.
- Upstream fail/PARTIAL/UNKNOWN/stale proof không khởi chạy Gold. Gold/DQ fail không thể cho summary PASS. Missing raw GBFS proof chặn destructive invalidation như PR #63.
- Resource report thiếu Gold budget hoặc thiếu tháng của full union phải từ chối. Admission expiry/unknown state không bị bypass.
- Fresh isolated Airflow run tới Gold + tests thành công, có TaskInstance/XCom/runtime/input/output artifacts; failure and stale/clear controls có meaningful assertions. Không dùng test count để thay runtime evidence.

## 5. Mốc 4 — Full run, reconciliation và demo

### Execution boundary

- Chỉ dùng project/schema/catalog/storage do đợt chạy này sở hữu. Không migration, sửa/xóa/rename bảng dev hoặc dùng shared dev volumes làm scratch space.
- Tái sử dụng ZIP có sẵn **chỉ đọc**, sau khi kiểm SHA/header/member inventory; nếu phải tải lại thì ghi identity mới. Không lấy PR #64/2013–2023 làm prerequisite hoặc thêm vào scope.
- Trước full run: kiểm Docker backing drive thật, nguồn storage mới, RAM/Spark/Trino allocations, quota và peak-demand report cho toàn Jan–Oct. D hiện tại ~11 GB free không phải một budget đã được chấp nhận.
- Nếu chưa đủ proof/capacity: full run ở trạng thái **BLOCKED/NOT RUN**, báo đúng thiếu gì. Không xóa dữ liệu/volume cũ, không tăng hạn mức ảo rồi gọi là đủ capacity, không nới admission thresholds.
- Chạy pilot một tháng để chứng minh chain mới và đo footprint cần thiết; mở rộng sau khi report đủ cho full union. Lần chạy Jan–Oct giữ manifest, snapshot/run IDs và execution evidence từng bước; không sửa expected numbers theo output để làm đối soát xanh.

### Reconciliation bắt buộc theo nghĩa dữ liệu

1. ZIP/CSV inventory → ready manifests → Bronze: kiểm đủ từng member và số logical records, checksum/source identity.
2. Bronze → Silver/audit: giải thích exact duplicates, conflicts và retained invalid/abnormal rows theo contract. Không đòi counts các tầng bằng nhau khi policy loại trùng/conflict.
3. Silver → Gold: đối chiếu eligible START/END độc lập theo D1 và đúng station/local date/hour/direction; NULL station giữ trong tổng.
4. Mapping: D2 semantics, unmatched/ambiguous, numerator/denominator và WARN theo D4. Không đổi mapping để tăng coverage.
5. Gold → Grafana: toàn bộ required panels/filters khớp query. Inventory archive tháng không bị nhầm với tháng start/end; dataset có 266 source rows trước khoảng phân tích và cross-archive-month rows đã được ghi nhận, phải giải thích đúng population.
6. Rerun/backfill một tháng đại diện: kết quả business không phình do duplicate; lineage/publication/DQ vẫn đúng. Lưu trước/sau, không chỉ count tổng.

### Demo / nghiệm thu

- Bộ evidence phải có executing SHA/dirty identity, exact dataset/source identities, versions, commands, expected/observed và failure/skip/warn rõ ràng.
- Demo lịch sử trả lời giờ/ngày trong tuần/Top 10 START/END/station demand; Live/alerts tiếp tục dùng phần đã nghiệm thu, đối chiếu vừa đủ cho tích hợp.
- Chạy thành công, technical review và **nghiệm thu nhóm** là ba trạng thái khác nhau. Agent không tự tạo human acceptance hoặc tự đóng INT-01.
- Không phải demo enterprise HA, ML, Jersey City hoặc production SLA.

## 6. Trình tự thực hiện sau khi thiết kế được duyệt

1. Lập ba implementation plan nhỏ theo ba mốc, cùng input/output contracts trên; triển khai native trên workspace cô lập từ `c117766c…` hoặc main mới đã đối chiếu.
2. Dashboard: test-first cho Gold queries và required panels, implement, real SQL + browser verification, báo evidence.
3. Orchestration: test-first cho task/result/admission changes, implement fixed job và graph, targeted runtime/failure verification, báo evidence.
4. Chốt resource admission với dung lượng thật; chỉ chạy full Jan–Oct khi đủ. Nếu không đủ, trả blocker định lượng, giữ các deliverable code đã hoàn thành.
5. Đóng gói full-run/demo evidence và task matrix để Project Owner/nhóm nghiệm thu. Commit/push/PR/merge từng phần theo chỉ thị riêng; không suy ra quyền merge mới từ việc PR #63 đã merge.

## 7. Tự kiểm thiết kế

- Coverage: năm nhóm panel trong scope, filter/timezone, Gold/DQ orchestration và Jan–Oct reconciliation đều có mốc/acceptance cụ thể.
- Review focus: local-time/hour boundaries; NULL/unmatched và mapping multiplicity; stale upstream/clear/retry; raw-proof refusal; physical-disk budget vs virtual free.
- D1–D4 được tái sử dụng nguyên nghĩa; không yêu cầu as-of history hoặc hard-fail match rate.
- Không tạo subagent mới, không lặp full Core audits, không ghi migration/service/data changes hoặc group acceptance khi chúng chưa xảy ra.
- Remaining owner review: duyệt thiết kế/giai đoạn mới này; không mở lại những quyết định đã chốt cho PR #63.
