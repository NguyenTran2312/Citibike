# AIR-01 — bằng chứng PoC job launcher (2026-12-15)

> **Lịch sử, trước remediation.** Lượt chạy này là của launcher ở commit `1429b71`, mà review độc lập
> 2026-12-16 đã chứng minh có lỗi khi Docker inspect thất bại (F1/F2) và có race giữa các DAG (F3).
> Bằng chứng remediation đầu: [2026-12-16](../2026-12-16/README.md); hiện hành: [2026-12-18](../2026-12-18/README.md).
>
> **Phạm vi lịch sử / N5.** Các kết quả bên dưới ghi lại launcher trước remediation,
> không phải kết luận nghiệm thu hiện hành. Bằng chứng mới nhất: [2026-12-18](../2026-12-18/README.md).
> 93 raw `*.log` vẫn bị ignore và được giữ nguyên tại chỗ; bản sao đầy đủ được bảo tồn trong
> `D:/Citibike/air01-post-remediation-verification-20261218/prior-evidence-snapshot/2026-12-15/`.
> [inventory.csv](inventory.csv) liệt kê payload hiện có với byte count, SHA-256, experiment,
> references, vai trò và tình trạng eligible/ignored. Inventory loại chính nó và manifest để tránh checksum vòng.
> [manifest.json](manifest.json) chỉ kê các file eligible, loại chính manifest; bao gồm README và inventory đã sửa.
> Manifest trước sửa được giữ trong external targeted-remediation `baseline-source/` và snapshot review độc lập.
> Không dùng log lịch sử để chứng minh N1 đã được sửa. Không thay đổi raw failed-run evidence.

- **Base:** `main` @ `462259d6233e2c88098b6d7aee12358cf61bfeca`, worktree nhánh `infra/air-01-poc` (thay đổi chưa commit lúc chạy: [environment.json](environment.json)).
- **Môi trường:** Docker Desktop trên WSL2 (engine 29.9.2, VM 8 GB, 16 CPU), Compose host 5.6.1; trong scheduler: Docker CLI 29.10.2, Compose 5.8.1.
- **Project:** `citibike-air01-itest` (cô lập; stack dev `citibike` không được đụng tới).
- **Thiết kế:** [docs/air01-job-launch.md](../../../air01-job-launch.md).

## Kết quả

| Bộ | Kết quả | File |
|---|---|---|
| Unit test launcher (Python 3.11, image Airflow) | 45 passed, 0 failed | [unit.txt](unit.txt) |
| E2E E1–E18 + G1–G7 trên stack thật | **127 PASS, 0 FAIL, exit 0** | [e2e/run.txt](e2e/run.txt), [summary.json](summary.json) |
| Ruff `E9,F63,F7,F82` (như CI), `bash -n` | PASS | — |

Chạy lại:

```bash
COMPOSE_PROJECT_NAME=citibike-air01-itest bash tests/integration/air01_launcher_e2e.sh
```

## Thí nghiệm

| # | Thí nghiệm | Kết quả thực tế | Bằng chứng |
|---|---|---|---|
| E1 | Hạ tầng, import DAG, quyền Docker | 7 DAG, 0 lỗi import; scheduler (uid 50000, group 1001) gọi được Docker và thấy repo tại đường dẫn host; **webserver không có socket**; status trước mọi lần chạy = `EMPTY`, exit 1 | [run.txt](e2e/run.txt), [EMPTY](<e2e/E1 silver status before any run (EMPTY blocks).log>) |
| E2 | Đúng project | Project ngoài allowlist và file Compose ngoài repo → exit 64; 54/54 container job tạo ra đều thuộc `citibike-air01-itest` (G5) | checks.log† |
| E3 | Job thành công | Run success; stdout **và** stderr của job trong log Airflow; XCom = dòng `CITIBIKE_RESULT` | task log†, XCom† |
| E4 | Job lỗi | exit 1, **99**, 137 → task `failed` (99 không bị SKIPPED) | exit 99† |
| E5 | Month sai | `2026-1`, `2026-10;id`, job `download;id`, scenario `sleep $(id)` → exit 64; Airflow từ chối trigger `{"month":"2026-1"}` (Param), không tạo DAG run; **0 container được tạo** | checks.log† |
| E6a | Deadline launcher | Container dừng sau 14,6 s (deadline 15 s), `TIMEOUT_STOPPED` | launcher log† |
| E6b | `execution_timeout` Airflow (40 s) | `on_kill` → launcher nhận SIGTERM 11:19:04 → container chết 11:19:04,949 (sống 39,6 s); `CANCELLED_STOPPED`, ghi trọn vào file log dù pipe của task đã đóng | launcher log† |
| E6c | Dừng Spark job | App `citibike-trips-air01-probe` đăng ký trên master; hết deadline → shutdown hook `Successfully stopped SparkContext`; không còn active app | launcher log† |
| E7 | Mark failed trên UI | SIGTERM 11:22:05 → container chết 11:22:05,619; `CANCELLED_STOPPED` | launcher log† |
| E8 | Job phớt lờ SIGTERM | SIGKILL sau grace 20 s: sống 34,5 s, exit 137 | launcher log† |
| E9 | Scheduler bị kill khi job đang chạy | Container sống tiếp (orphan). Khi scheduler lên lại, Airflow **tự chạy lại task ("Starting attempt 2 of 1") dù `retries=0`**. Preflight của try 2 dừng container try 1 (chết 11:23:14,924) **rồi** mới chạy try 2 (start 11:23:15,856): không chồng nhau | try 2 log†, [timeline](e2e/job-timeline.jsonl) |
| E10 | Chạy tay chen vào | Container `air01-manual-writer` đang chạy → run Airflow `BLOCKED`, ghi rõ "not started by Airflow (manual run?)", 0 container được tạo; dừng bản chạy tay xong thì chạy được | task log† |
| E11 | Downloader lỗi tạm thời | Nguồn tắt → try 1 fail ("cannot list the tripdata bucket", sau retry HTTP của chính downloader) → `up_for_retry` → bật nguồn → try 2 success; đúng 2 lần thử | try 1†, try 2† |
| E12 | Chuỗi thật trên fixture | 2026-03 rồi 2026-11: Downloader → Bronze (`TRIP_START_MONTH=TRIP_END_MONTH`, "Bronze replaced: 10/7 rows") → Silver (8 rows, 7 conflict, 3 conflict ride id) → gate PASS | E12a†, E12b silver† |
| E13 | Silver PARTIAL | SIGKILL giữa 2 commit (exit 137) → gate `REJECTED: publication state is PARTIAL`; chạy lại chuỗi → COMPLETE | crash†, gate† |
| E14 | Silver UNKNOWN | Tắt `iceberg-rest` → `REJECTED: publication state is UNKNOWN: ... RESTException`; bật lại → cùng run PASS | gate† |
| E15 | COMPLETE cũ | Kết quả Silver của E12a so với publication hiện tại → `REJECTED: audit run_id ... (stale or foreign publication)`. Tháng 11 được stage lại upstream → chuỗi 2026-03 fail ở Silver ("FAILED before publishing"), gate `upstream_failed`, DAG run **failed**, trong khi publication COMPLETE cũ vẫn còn (E15c PASS với run cũ) | stale†, silver† |
| E16 | Chạy lại cùng input | Capture BAT-12 trước/sau giống nhau (`bat12_check.py compare` exit 0); run id Silver mới | trước†, sau† |
| E17 | Trigger đồng thời | Sau 20 s: E17a `running`, E17b `queued`; E17b bắt đầu 11:37:36 sau khi E17a kết thúc 11:37:35 | [runs](<e2e/E17 runs.json>) |
| E18 | Summary không che lỗi | E15b: `pipeline_summary` failed ("pipeline not successful") → DAG run failed | summary† |

**Kiểm tra toàn cục**

| # | Kiểm tra | Kết quả |
|---|---|---|
| G1 | Không có 2 container Batch job chạy cùng lúc | 57 container, 0 cặp chồng nhau ([job-intervals.json](e2e/job-intervals.json)) |
| G2 | `spark-master` không bị recreate/restart | Cùng container id và `StartedAt` trước/sau |
| G3 | Image job không bị build lại | `citibike/python:local`, `citibike/spark:3.5.6-local` giữ nguyên id |
| G4 | Mọi lần chạy đều có `--no-deps` | launcher-argv.log† |
| G5 | Mọi container job đều trong project cô lập | 54/54 |
| G6, G7 | Không còn container job hay Spark app Batch | Đạt |

## Phát hiện

1. **Airflow tự chạy lại task sau khi scheduler restart, dù `retries=0` (E9).** Với LocalExecutor, task đang chạy của scheduler cũ bị reset rồi xếp lịch lại. Không có preflight thì đây chính là một writer thứ hai chạy song song với container mồ côi. Quy tắc D5 (dừng attempt trước của cùng task rồi mới chạy) là điều kiện bắt buộc, không phải tùy chọn. Hệ quả cho AIR-02: Bronze và Silver có thể bị chạy lại tự động sau sự cố scheduler. Theo contract hiện có thì vẫn an toàn: Bronze thay thế nguyên tháng; Silver bị dừng giữa chừng để lại PARTIAL rồi được dựng lại toàn bảng; Downloader có thứ tự publish manifest.
2. **Pipe stdout bị đóng khi Airflow kill task (E6b, E7).** Sau `on_kill`, task process thoát; phần ghi nhận việc dừng container chỉ còn trong `/opt/airflow/logs/citibike-launcher/<job id>.log`. Launcher không được phép chết vì `BrokenPipeError`.
3. **BashOperator mặc định coi exit 99 là SKIPPED.** Đã chặn bằng `skip_on_exit_code=None` (E4).
4. **Downloader chấp nhận `2026-1`** (`strptime`), nên phải validate trước khi chạy (E5).
5. **Lần chạy Spark đầu tiên trên volume `spark-ivy` mới mất khoảng 3 phút** để tải jar từ Maven (phát hiện khi chạy thử, trước lượt chính thức). Deadline của task Spark phải tính phần này, hoặc làm nóng cache trước.
6. Thời gian trên fixture (17 bản ghi, không phải benchmark): Bronze khoảng 37 s, Silver khoảng 40 s, gate khoảng 9 s; mỗi chuỗi khoảng 1,5 phút.

## Chưa chứng minh

- Dữ liệu đầy đủ (tháng 2026-01..10) và giá trị timeout thật.
- Khe hở check-then-act khi có người chạy tay ngay sau preflight (giả định vận hành D9).
- Tiến trình chính của scheduler bị treo (khác với bị kill).

## File

- `e2e/`: log từng bước của script (tên file = tên bước), checks.log†, [job-timeline.jsonl](e2e/job-timeline.jsonl) (create/start/die/destroy của container job, rút từ `docker events`), [job-intervals.json](e2e/job-intervals.json).
- Các file thô không giữ trong repo (`docker-events.jsonl` 8,7 MB, `launcher-all.log`, `job-creates-all-projects.jsonl`): kích thước và sha256 ghi trong [environment.json](environment.json).
- [manifest.json](manifest.json): sha256 của các file có trong repo; sha256 của 93 log nằm ở [inventory.csv](inventory.csv).
