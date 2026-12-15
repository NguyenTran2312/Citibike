# AIR-01 — Cơ chế khởi chạy job từ Airflow (INF-03)

- **Issue:** [#34](https://github.com/NguyenTran2312/Citibike/issues/34) INF-03, work package AIR-01.
- **Trạng thái:** PoC hoàn tất trên project cô lập; các quyết định D1–D10 đã được Project Owner duyệt ngày 2026-12-15. AIR-02 (DAG Batch thật) **chưa** được duyệt.
- **Bằng chứng:** [docs/evidence/air01/2026-12-15/](evidence/air01/2026-12-15/README.md).
- **Baseline:** `main` @ 462259d (sau PR #45–#48).

## 1. Quyết định

Airflow chỉ điều phối. Mỗi task Batch là một `BashOperator` gọi **một lệnh cố định**:

```text
exec python3 /opt/airflow/launcher/citibike_job.py run <job> [--month YYYY-MM] --deadline-seconds N
```

Launcher ([infra/airflow/launcher/citibike_job.py](../infra/airflow/launcher/citibike_job.py), chỉ dùng thư viện chuẩn) chạy job như một container one-off của chính project Compose:

```text
docker compose -p <project> --project-directory <repo> -f docker-compose.yml -f infra/airflow/compose.launcher.yml \
  --profile tools run --no-deps -T --name <job id> --label org.citibike.airflow.*=... -e ... <service>
```

Lý do: dùng lại nguyên cấu hình Compose (image, env, mount, network, hostname, tham số `spark-submit`), nên lệnh Airflow chạy và lệnh chạy tay là một; không chép cấu hình Spark/Python vào Airflow. Phương án bị loại: DockerOperator (phải chép network, mount và lệnh `spark-submit` vào DAG), SparkSubmitOperator (phải cài Spark, Java và jar Iceberg vào Airflow; driver chạy trong scheduler; không chạy được Downloader), SSH vào host (quyền rộng hơn socket), sidecar hoặc socket proxy (phức tạp hơn nhưng vẫn phải cho tạo container, tức vẫn root-equivalent).

| # | Quyết định đã duyệt |
|---|---|
| D1 | Docker socket (rw) **chỉ** mount vào `airflow-scheduler`, kèm `group_add: [DOCKER_GID]` |
| D2 | Image `citibike/airflow:2.10.5-local` = Airflow 2.10.5 + Docker CLI 29.10.2/Compose 5.8.1 (bản tĩnh, pin digest), chỉ `airflow-init` build |
| D3 | Repo mount `:ro` vào scheduler **đúng đường dẫn host** (`CITIBIKE_HOST_REPO`); chỉ hỗ trợ repo nằm trong filesystem WSL/Linux |
| D4 | Mọi lần chạy dùng `--no-deps`; [infra/airflow/compose.launcher.yml](../infra/airflow/compose.launcher.yml) bỏ `build` của `trip-downloader`/`dbt`; `check-infra` chỉ đọc |
| D5 | Chỉ tự dừng container của **attempt trước của chính task đó** (cùng `dag_id`, `run_id`, `task_id`); mọi Batch job khác đang chạy → từ chối (exit 65) |
| D6 | Gate ràng buộc run id qua dòng `OK: {...}` của Silver, không sửa `batch/jobs/trips_silver.py` |
| D7 | Ràng buộc thêm Bronze snapshot với commit Bronze của run (qua Trino) để sang AIR-02, tùy chọn |
| D8 | PoC trên worktree `infra/air-01-poc` + project `citibike-air01-itest` |
| D9 | Không chạy Batch job bằng tay khi DAG đang chạy (giả định vận hành, không dựng lock) |
| D10 | Retry ban đầu: check-infra 3, downloader 1, Spark và gate 0 |

## 2. Interface của launcher

| Lệnh | Việc làm |
|---|---|
| `run <job> --deadline-seconds N [--month M] [--scenario S]` | Preflight → chạy job → dòng kết quả |
| `gate --deadline-seconds N` | Silver publication gate (mục 3) |
| `check-infra` | Chỉ đọc: `compose ps` (minio, iceberg-rest, spark-master healthy; spark-worker running), Spark master (ALIVE, ≥ 1 worker, ≥ 1 core trống) và preflight |
| `reconcile [--remove-exited]` | Liệt kê Batch job đang chạy/đã dừng, Spark app Batch; chỉ xóa container **đã dừng** do Airflow tạo |

| Job | Service | Env thêm | Vai trò |
|---|---|---|---|
| `download` | `trip-downloader` | `TRIP_START_MONTH=TRIP_END_MONTH=<month>` | writer |
| `bronze` | `spark-batch` | như trên | writer |
| `silver` | `spark-batch-silver` | — | writer |
| `silver-status` | `spark-batch-silver` | `SILVER_STATUS_ONLY=1` | reader |
| `probe`, `spark-probe`, `silver-crash` | chỉ khi `CITIBIKE_ENABLE_TEST_JOBS=1` (test) | | writer |

**Định danh.** Tên container `citibike-air-<task>-<sha256(dag_id\nrun_id)[:10]>-t<try>`; label `org.citibike.airflow.{dag_id,run_id,task_id,try_number}`, `org.citibike.role`, `org.citibike.job`. Compose tự gắn `com.docker.compose.{project,service,oneoff}`, nhờ đó nhận ra cả container chạy tay.

**Exit code** (mọi giá trị khác 0 làm task FAILED; DAG phải đặt `skip_on_exit_code=None` vì BashOperator mặc định coi 99 là SKIPPED):

| Exit | Ý nghĩa |
|---|---|
| 0 | Job exit 0 (với `silver`: kèm dòng `OK:` hợp lệ) |
| 1–255 | Exit code của container, đọc bằng `docker inspect` (không suy từ Compose client) |
| 64 | Tham số/cấu hình sai; không gọi Docker |
| 65 | Preflight chặn: có Batch job hoặc Spark app Batch khác, hoặc không kiểm tra được |
| 66 | Container không được tạo |
| 67 | Timeout/cancel; đã xác nhận container và Spark app đều dừng |
| 68 | Timeout/cancel; **không** xác nhận được → người vận hành phải xem trước khi chạy lại |
| 69 | `check-infra`: hạ tầng chưa sẵn sàng |
| 70 | Silver exit 0 nhưng không có `OK: {run_id, bronze_snapshot_id}` hợp lệ |
| 71 | Gate từ chối |

**Kết quả.** Dòng stdout cuối là `CITIBIKE_RESULT {json}` (BashOperator đẩy vào XCom): `job`, `job_id`, `project`, `service`, `month`, `exit_code`, `launcher_exit`, `classification`, `started_at`, `ended_at`, `notes`, và `silver` (run id, Bronze snapshot) hoặc `status`.

**Cấu hình** (env của scheduler): `CITIBIKE_HOST_REPO` (bắt buộc, tuyệt đối), `CITIBIKE_COMPOSE_PROJECT` (`citibike` hoặc `*-itest`), `CITIBIKE_COMPOSE_FILES` (đường dẫn tương đối trong repo, bắt đầu bằng `docker-compose.yml`), `CITIBIKE_STOP_GRACE_SECONDS` (30), `CITIBIKE_SPARK_CONFIRM_SECONDS` (90), `CITIBIKE_SPARK_MASTER_URL`, `CITIBIKE_LAUNCHER_LOG_DIR` (file log riêng cho từng job).

**Không có shell.** `bash_command` là hằng; giá trị (month, kết quả XCom) đi qua `env` của BashOperator và được launcher kiểm tra lại (regex ASCII `[0-9]{4}-(0[1-9]|1[0-2])`; downloader tự nó chấp nhận `2026-1`). Launcher chỉ gọi `subprocess` với argv list.

## 3. Silver publication gate

`gate` nhận kết quả của task `spark_silver` cùng DAG run (env `CITIBIKE_SILVER_RESULT="{{ ti.xcom_pull(task_ids='spark_silver') }}"`), chạy `silver-status`, và chỉ PASS khi **tất cả** đúng:

1. Task Silver báo `SUCCEEDED`, exit 0, có `run_id` (32 hex) và `bronze_snapshot_id`.
2. Lệnh status exit 0 và in `state == "COMPLETE"`.
3. `audit.run_id == silver.run_id ==` run id của task Silver.
4. `audit.bronze_snapshot_id == silver.bronze_snapshot_id ==` Bronze snapshot của task Silver.
5. Cả hai bảng có `snapshot_id`.

PARTIAL, UNKNOWN, UNMARKED, EMPTY đều chặn. Một COMPLETE cũ (run khác) bị từ chối vì run id lệch. Khi task Silver fail, gate không chạy (`all_success`) và task tổng kết làm DAG run FAILED.

## 4. Single writer

`max_active_runs=1` chỉ giới hạn trong một DAG. Launcher kiểm tra trước **mỗi** lần chạy:

- Container one-off đang chạy của `trip-downloader`, `spark-batch`, `spark-batch-silver`, `dbt` (và service test) trong project → nếu là attempt trước của chính task: `docker stop`, rồi xác nhận; ngược lại → exit 65, ghi rõ container, service, giờ chạy và chủ sở hữu ("not started by Airflow (manual run?)").
- Spark master `/json/`: còn app tên `citibike-trips-*` → exit 65; master không trả lời → exit 65.

Giới hạn đã chấp nhận: kiểm tra rồi mới chạy (check-then-act) nên vẫn có khe hở nếu ai đó chạy tay **ngay sau** preflight. Theo D9 đây là giả định vận hành. Trước khi chạy tay:

```bash
docker ps --filter label=com.docker.compose.oneoff=True --filter label=com.docker.compose.project=citibike
```

## 5. Timeout, cancel, orphan

Đã đối chiếu source Airflow 2.10.5: `SubprocessHook` chạy lệnh dưới `setsid`; `BashOperator.on_kill` gửi SIGTERM vào process group; khi `execution_timeout` hết, `taskinstance.py:764` gọi `on_kill()`; mark failed làm LocalTaskJob kết thúc task và `on_kill` được gọi.

| Lớp | Cơ chế |
|---|---|
| 1. Deadline của launcher | Hết `--deadline-seconds` → `docker stop -t <grace>` (SIGTERM qua tini tới job; SIGKILL sau grace) |
| 2. `execution_timeout` / mark failed / clear | `on_kill` → SIGTERM tới launcher → cùng chuỗi dừng như trên |
| 3. Launcher bị giết (scheduler chết) | Container sống tiếp (orphan) → preflight của lần chạy sau phát hiện |

Xác nhận "đã dừng" = `docker inspect` không còn running **và** Spark master không còn app Batch. Compose client chạy trong session riêng, để SIGTERM của Airflow chỉ tới launcher. Sau `on_kill`, Airflow thoát và đóng pipe stdout trong khi launcher còn đang dừng container; mọi lần ghi của launcher được bọc để không bao giờ ném lỗi, và cùng nội dung được ghi vào `/opt/airflow/logs/citibike-launcher/<job id>.log`.

Container không chạy với `--rm`: launcher lấy exit code rồi tự `docker rm`, nên một orphan đã dừng vẫn còn exit code và log để điều tra (`reconcile`).

## 6. Bảo mật

- Socket Docker là quyền root-equivalent trên host Docker (với Docker Desktop: VM `docker-desktop`, thấy được filesystem WSL qua đường dẫn bind). `:ro` trên socket không giới hạn API.
- Chỉ `airflow-scheduler` có socket (LocalExecutor chạy task trong container này); `airflow-webserver` và `airflow-init` không có (đã kiểm tra: E1).
- Ranh giới tin cậy không rộng hơn người dùng host vốn đã có Docker, **với điều kiện**: chỉ người dùng host sửa được DAG/repo; UI Airflow chỉ bind `127.0.0.1`; **đổi** mật khẩu admin mặc định trong `.env`; DAG không nhận lệnh tùy ý (job, month, project, file Compose đều theo allowlist).
- Rủi ro còn lại: tài khoản UI có quyền trigger chạy được các job trong allowlist; một lỗi trong Airflow hoặc provider chạy trong scheduler có quyền root trên host Docker.

## 7. Bật launcher trên stack dev

```bash
# .env
CITIBIKE_HOST_REPO=/home/<user>/Citibike     # pwd -P của repo
DOCKER_GID=1001                               # stat -c %g /var/run/docker.sock
CITIBIKE_COMPOSE_PROJECT=citibike
```

```bash
docker compose --profile airflow up -d --build
```

Image `citibike/python:local` và `citibike/spark:3.5.6-local` phải có sẵn (launcher không build).

## 8. Kết quả PoC

Unit test 45/45; e2e trên stack thật **127 PASS, 0 FAIL** (E1–E18, G1–G7). Chi tiết và log: [docs/evidence/air01/2026-12-15/README.md](evidence/air01/2026-12-15/README.md).

Phát hiện ảnh hưởng tới AIR-02: sau khi scheduler bị kill, Airflow (LocalExecutor) **tự chạy lại task đang dở dù `retries=0`** (E9). Preflight D5 đã dừng container của attempt trước rồi mới chạy attempt mới, nên không có hai writer cùng lúc (57 container job, 0 khoảng thời gian chồng nhau). Vì vậy, với Bronze và Silver trong AIR-02, D5 là bắt buộc; phải coi "chạy lại tự động sau sự cố scheduler" là hành vi bình thường, và contract hiện có (Bronze thay nguyên tháng, Silver dựng lại toàn bảng, PARTIAL được sửa bằng cách chạy lại) phải tiếp tục đảm bảo việc đó an toàn.

## 9. Chưa chứng minh / ngoài phạm vi AIR-01

- DAG Batch thật trong `infra/airflow/dags/` (AIR-02); giá trị timeout thật cho dữ liệu đầy đủ (chưa benchmark).
- Ràng buộc Bronze snapshot với commit Bronze của run (D7).
- Runtime Data Quality, dbt (chưa có `models/dbt/dbt_project.yml`), maintenance, reconciliation.
- Khe hở check-then-act với lệnh chạy tay (D9).
