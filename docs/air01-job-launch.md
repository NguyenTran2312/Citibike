# AIR-01 — Cơ chế khởi chạy job từ Airflow (INF-03)

- **Issue:** [#34](https://github.com/NguyenTran2312/Citibike/issues/34) INF-03, work package AIR-01.
- **Trạng thái:** đã merge qua [PR #51](https://github.com/NguyenTran2312/Citibike/pull/51). **D11 CLOSED** (Owner, 2026-12-20) và **D12 CLOSED** (Owner, 2026-12-19). [Decision record ngày 2026-12-19](air01-owner-decisions-20261219.md) và các evidence snapshots bên dưới giữ nguyên trạng thái lịch sử, nên còn ghi D11 PENDING. Pipeline Batch dùng launcher này: [AIR-02](air02-operations.md).
- **Bằng chứng:** [2026-12-18](evidence/air01/2026-12-18/README.md) (targeted remediation và các gate mới); [2026-12-16](evidence/air01/2026-12-16/README.md) (lịch sử remediation đầu); [2026-12-15](evidence/air01/2026-12-15/README.md) (lịch sử, launcher trước remediation).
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

| # | Quyết định (D11, D12 đã CLOSED) |
|---|---|
| D1 | Docker socket (rw) **chỉ** mount vào `airflow-scheduler`, kèm `group_add: [DOCKER_GID]` |
| D2 | Image `citibike/airflow:2.10.5-local` = Airflow 2.10.5 + Docker CLI 29.10.2/Compose 5.8.1 (bản tĩnh, pin digest), chỉ `airflow-init` build |
| D3 | Repo mount `:ro` vào scheduler **đúng đường dẫn host** (`CITIBIKE_HOST_REPO`); chỉ hỗ trợ repo nằm trong filesystem WSL/Linux |
| D4 | Mọi lần chạy dùng `--no-deps`; [infra/airflow/compose.launcher.yml](../infra/airflow/compose.launcher.yml) bỏ `build` của `trip-downloader`/`dbt`; `check-infra` chỉ đọc |
| D5 | Chỉ tự dừng container của **attempt trước của chính task đó** (cùng `dag_id`, `run_id`, `task_id`); mọi Batch job khác đang chạy → từ chối (exit 65) |
| D6 | Gate ràng buộc run id qua dòng `OK: {...}` của Silver, không sửa `batch/jobs/trips_silver.py` |
| D7 | Ràng buộc thêm Bronze snapshot với commit Bronze của run: để sang AIR-02, đã làm ở đó bằng receipt của Bronze |
| D8 | PoC trên worktree `infra/air-01-poc` + project `citibike-air01-itest` |
| D9 | Không chạy Batch job bằng tay khi DAG đang chạy (giả định vận hành; lock của D11 không bao phủ lệnh chạy tay) |
| D10 | Retry ban đầu: check-infra 3, downloader 1, Spark và gate 0 |
| D11 | *(remediation F3)* Khóa `flock` trong container scheduler, giữ từ preflight tới khi container mới đã chạy: các launcher của mọi DAG không thể cùng qua preflight. Không thêm hạ tầng |
| D12 | *(remediation F1/F2)* Fail closed: trạng thái Docker không xác định không bao giờ được coi là "không có container". Nó chặn launch và không bao giờ xác nhận đã dừng; không lỗi nào thoát ra thành traceback |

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
| 65 | Preflight chặn: có Batch job (đang chạy hoặc đang được tạo) hay Spark app Batch khác; trạng thái Docker hoặc Spark không xác định; launcher khác giữ khóa quá `CITIBIKE_LAUNCH_LOCK_WAIT_SECONDS`. Không có gì được chạy |
| 66 | Container không được tạo |
| 67 | Timeout/cancel; đã xác nhận container và Spark app đều dừng |
| 68 | Không xác nhận được job đã dừng: `STOP_UNCONFIRMED` (timeout/cancel), `STATE_UNKNOWN` (Compose đã thoát nhưng không đọc được trạng thái container), `LAUNCHER_ERROR`. Job **có thể vẫn chạy**; mọi launch khác vẫn bị chặn tới khi nó dừng (mục 5.1) |
| 69 | `check-infra`: hạ tầng chưa sẵn sàng |
| 70 | Silver exit 0 nhưng không có `OK: {run_id, bronze_snapshot_id}` hợp lệ |
| 71 | Gate từ chối |

**Kết quả.** Dòng stdout cuối là `CITIBIKE_RESULT {json}` (BashOperator đẩy vào XCom): `job`, `job_id`, `project`, `service`, `month`, `exit_code`, `launcher_exit`, `classification`, `started_at`, `ended_at`, `notes`, và `silver` (run id, Bronze snapshot) hoặc `status`.

**Cấu hình** (env của scheduler): `CITIBIKE_HOST_REPO` (bắt buộc, tuyệt đối), `CITIBIKE_COMPOSE_PROJECT` (`citibike` hoặc `*-itest`), `CITIBIKE_COMPOSE_FILES` (đường dẫn tương đối trong repo, bắt đầu bằng `docker-compose.yml`), `CITIBIKE_STOP_GRACE_SECONDS` (30), `CITIBIKE_SPARK_CONFIRM_SECONDS` (90), `CITIBIKE_SPARK_MASTER_URL`, `CITIBIKE_LAUNCHER_LOG_DIR` (file log riêng cho từng job), `CITIBIKE_DOCKER_TIMEOUT_SECONDS` (60; mỗi lệnh docker CLI; `docker stop` được grace + giá trị này), `CITIBIKE_LAUNCH_LOCK` (mặc định `<CITIBIKE_LAUNCHER_LOG_DIR>/citibike-job-launch.lock` khi log dir được cấu hình, ngược lại `/tmp/citibike-job-launch.lock`), `CITIBIKE_LAUNCH_LOCK_WAIT_SECONDS` (120).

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

`max_active_runs=1` và `max_active_tasks=1` chỉ giới hạn trong **một** DAG; chúng không ngăn hai DAG khác nhau (review F3). Launcher thực hiện, cho **mỗi** lần chạy:

1. **Khóa launch (D11).** `flock` loại trừ trên `CITIBIKE_LAUNCH_LOCK`, chờ tối đa `CITIBIKE_LAUNCH_LOCK_WAIT_SECONDS`, rồi exit 65. Hết thời gian chờ thì launch bị từ chối, không xếp hàng.
2. **Preflight**, khi đang giữ khóa:
   - Container one-off của `trip-downloader`, `spark-batch`, `spark-batch-silver`, `dbt` (và service test) trong project đang **chạy hoặc đang được tạo** (`created`): nếu là attempt trước của chính task và đang chạy thì `docker stop` rồi xác nhận đã dừng. Attempt trước ở trạng thái `created` vẫn có thể bắt đầu chạy: chỉ cho phép replacement sau khi `docker rm` thành công. Mọi lỗi/timeout cleanup đều chặn replacement (N1); retry sau có thể dùng lại đường stop-and-confirm hiện có. Ngược lại exit 65, ghi rõ container, service, giờ chạy và chủ sở hữu ("not started by Airflow (manual run?)").
   - Trạng thái Docker không xác định (D12) → exit 65.
   - Spark master `/json/` còn app tên `citibike-trips-*`, hoặc không trả lời → exit 65.
3. **Ghi launch intent trước khi dispatch** `compose run`. Chỉ nhả khóa sớm khi thấy đúng owned container đã start (hoặc đã chạy xong). Nếu timeout/cancel/client exit mà chưa có start witness, giữ khóa qua cleanup; intent chưa giải quyết vẫn chặn launch sau khi khóa được nhả. Không lấy việc client đã thoát, hết 120 s hoặc container vắng mặt làm bằng chứng an toàn.

Khóa do kernel giữ theo tiến trình. Launcher bị giết (kể cả SIGKILL) thì khóa được nhả ngay, nên không có chủ sở hữu "treo" cần dọn (đã kiểm tra: C10). Kernel lock được nhả khi tiến trình mất; lock file và pending intent ở volume log phải được giữ qua restart/recreation scheduler. Trạng thái "job có thể còn chạy" được bảo vệ bằng container visible hoặc pending intent bền vững khi start chưa được xác nhận; không chỉ dựa vào kernel lock.

**Ranh giới bảo vệ.**

| Được bảo vệ | Không được bảo vệ (giả định vận hành) |
|---|---|
| Mọi lần chạy qua launcher trong **một** container `airflow-scheduler`: task của LocalExecutor ở mọi DAG, `airflow tasks test` chạy qua `docker compose exec airflow-scheduler` | `docker compose run` chạy tay (D9). Preflight vẫn thấy job chạy tay nếu nó đã chạy hoặc đang được tạo, nhưng job chạy tay không tự kiểm tra gì |
| Retry hay chạy lại tự động của cùng task sau sự cố (D5) | Launcher chạy từ container khác hoặc từ host (dùng file khóa khác) |
| | Scheduler thứ hai, deployment Airflow thứ hai, hoặc executor nhiều máy trên cùng project (không hỗ trợ) |

Trước khi chạy tay:

```bash
docker ps --filter label=com.docker.compose.oneoff=True --filter label=com.docker.compose.project=citibike
```

## 5. Timeout, cancel, orphan

Đã đối chiếu source Airflow 2.10.5: `SubprocessHook` chạy lệnh dưới `setsid`; `BashOperator.on_kill` gửi SIGTERM vào process group; khi `execution_timeout` hết, `taskinstance.py:764` gọi `on_kill()`; mark failed làm LocalTaskJob kết thúc task và `on_kill` được gọi.

| Lớp | Cơ chế |
|---|---|
| 1. Deadline của launcher | Hết `--deadline-seconds` → `docker stop -t <grace>` (SIGTERM qua tini tới job; SIGKILL sau grace) |
| 2. `execution_timeout` / mark failed / clear | `on_kill` → SIGTERM tới launcher → cùng chuỗi dừng như trên |
| 3. Launcher bị giết (scheduler chết) | Container sống tiếp (orphan) → preflight của lần chạy sau phát hiện (đã kiểm tra: E9, C08) |

**Ba trạng thái (D12).** Mỗi lần đọc trạng thái Docker cho một trong ba kết quả:
- **đang chạy**;
- **đã dừng hoặc không tồn tại**: chỉ khi `docker inspect` trả lời đầy đủ, hoặc ghi rõ `No such container: <tên>`;
- **không xác định** (`DockerError`): mọi trường hợp khác, gồm daemon không trả lời (Docker 29 khi đó vẫn in `[]` ra stdout), timeout, CLI không chạy được, JSON hỏng hoặc thiếu trường, số container không khớp, `docker ps` trả về dữ liệu lạ.

Khi gặp trạng thái không xác định: preflight → exit 65; dừng job → không xác nhận (exit 68). `docker stop` và `docker rm` không bao giờ ném lỗi. `docker stop` cần đọc lại trạng thái để xác nhận; `docker rm` thành công xác nhận container đã bị xóa. Lỗi/timeout remove không được bỏ qua và luôn chặn replacement. Mọi exception trong lúc job chạy hoặc lúc dừng đều thành một kết quả có cấu trúc, không bao giờ thành traceback (review F2).

Xác nhận "đã dừng" = Docker trả lời rõ container không còn chạy **và** Spark master trả lời không còn app Batch. Compose client chạy trong session riêng, để SIGTERM của Airflow chỉ tới launcher. Sau `on_kill`, Airflow thoát và đóng pipe stdout trong khi launcher còn đang dừng container; mọi lần ghi của launcher được bọc để không bao giờ ném lỗi, và cùng nội dung được ghi vào `/opt/airflow/logs/citibike-launcher/<job id>.log`.

**Giới hạn thời gian.** Mọi lệnh Docker đều có timeout. Với mặc định (grace 30 s, Docker 60 s, Spark 90 s), ước lượng khoảng 9 phút áp dụng cho chuỗi `stop_job` ban đầu (stop, kết thúc client, stop lại, đọc trạng thái, chờ Spark), không bao gồm pump/post-stop observation, additional stop hoặc remove/rechecks của F1; xem budget bổ sung ở mục Focused F1/F2. Với daemon bị đóng băng thật và grace 2 s, Docker 5 s, Spark 1 s, đo được 34,6 s (D1). Dù vậy, **không thể bảo đảm job bị dừng khi Docker daemon hỏng**. Điều được bảo đảm là: khi chưa chắc chắn, không có writer thứ hai nào được chạy.

Container không chạy với `--rm`: launcher lấy exit code rồi tự `docker rm`, nên một orphan đã dừng vẫn còn exit code và log để điều tra (`reconcile`).

### 5.1 Khôi phục khi STOP_UNCONFIRMED

Exit 68 (`STOP_UNCONFIRMED`, `STATE_UNKNOWN`, `LAUNCHER_ERROR`) nghĩa là job có thể vẫn chạy. An toàn **không** phụ thuộc vào người vận hành: chừng nào container còn chạy, Docker chưa trả lời hoặc pending start intent chưa giải quyết, mọi launch khác đều exit 65. Để gỡ chặn:

1. Lấy `job_id` (tên container) và `project` từ dòng `CITIBIKE_RESULT` hoặc file `/opt/airflow/logs/citibike-launcher/<job id>.log`.
2. Bảo đảm Docker trả lời: `docker version`.
3. Kiểm tra:
   ```bash
   docker compose exec -T airflow-scheduler python3 /opt/airflow/launcher/citibike_job.py reconcile
   ```
   Exit 0 nghĩa là Docker và Spark master đều xác nhận không còn Batch job, và việc khôi phục xong ở bước này. Exit 65 thì xem danh sách `running` và `spark_batch_apps`.
4. Nếu container còn chạy, có hai cách:
   - clear task Airflow đó (attempt mới của **cùng task** tự dừng container cũ theo D5, rồi mới chạy);
   - hoặc dừng tay: `docker stop -t 30 <job_id>`.
5. Nếu Spark master vẫn liệt kê app `citibike-trips-*` sau khi container đã dừng: chờ master nhận ra driver đã mất, hoặc kill app trên Spark UI. Sau đó chạy lại `reconcile`.
6. Với Silver: trạng thái publication có thể là PARTIAL. Chạy lại chuỗi để dựng lại toàn bảng (contract PR #45); gate sẽ từ chối mọi thứ khác COMPLETE.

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

- DAG Batch thật và ràng buộc Bronze snapshot (D7): làm ở AIR-02, xem [air02-operations.md](air02-operations.md). Thời gian chạy thật mới đo cho tháng 1 và 2/2026; timeout chưa phải cận trên đã chứng minh.
- Runtime Data Quality, dbt (chưa có `models/dbt/dbt_project.yml`), maintenance, reconciliation.
- Khe hở check-then-act với lệnh chạy tay (D9).

### Cô lập image và tái lập các gate (targeted remediation 2026-12-18)

Harness `tests/integration/air01_launcher_e2e.sh` dùng các tag riêng theo project:
`<project>/python:air01`, `<project>/spark:air01`, `<project>/airflow:air01`.
Python được tag từ image đã chuẩn bị; Spark/Airflow chỉ build vào tag test. Scheduler truyền
ba biến `AIR01_*_IMAGE` cho Compose của job. Base development Compose không đổi.
G3 lưu inventory trước provisioning, lấy baseline job sau provisioning và kiểm tra cả
image job lẫn ba shared development image ID ở cuối. E8 đo trực tiếp SIGTERM→SIGKILL
20 s (dung sai trễ tối đa 10 s), giữ lifetime tối đa 55 s, xác nhận timeout/exit và container dừng.

N1 có probe tái lập riêng: `python3 -B tests/integration/air01_retry_race.py --out <fresh-dir>
--project <unique-name>-itest`. N2 dùng cidfile riêng của lượt chạy; refusal không cleanup,
partial setup chỉ cleanup đúng container ID do Docker ghi. Không chạy helper daemon nếu có lượt khác đang dùng tên/port đó.
D12 được Owner chấp thuận đóng ngày 2026-12-19; D11 được Owner đóng ngày 2026-12-20 sau review F1/F2.

## R1 — unconfirmed start exclusion (D11 CLOSED)

`<CITIBIKE_LAUNCH_LOCK>.pending` được tạo exclusive + fsync trước `Popen`. Intent gắn project/service/job/task/run/attempt; chỉ tự clear khi thấy đúng owned container có start witness. Running/paused/restarting hoặc exited/dead với `StartedAt` RFC3339/RFC3339Nano hợp lệ và khác Docker zero-time là witness; `created`, absent, malformed metadata và Docker unknown không đủ.

Default scheduler có `CITIBIKE_LAUNCHER_LOG_DIR=/opt/airflow/logs/citibike-launcher` trên volume `airflow-logs`, nên default lock + intent ở volume bền qua scheduler recreation. Nếu override lock path, operator phải dùng cùng một **persistent** path và config cho mọi launcher. Không chạy trộn old/new launcher: rollout chỉ trong cửa sổ quiescent, không có launch pending/Batch writer; chưa activate shared stack theo candidate này.

Khi start chưa xác nhận, cleanup không được trả STOPPED chỉ dựa vào container absent. Return 68, giữ intent; `run`, read-only `check-infra` và `reconcile` phải báo BLOCKED/65 khi intent chưa giải quyết. Mỗi `run` chỉ resolve intent dưới launch lock khi quan sát được exact owned start, rồi vẫn chạy normal preflight/ownership/retry safety. Không TTL, PID-death heuristic hoặc tự xóa file hỏng.

### Recovery khi pending intent không có start witness

1. Dừng trigger/clear mới; giữ record, source identity và logs. Read-only reconcile cho biết đường dẫn intent/job ID; không sửa record để né gate.
2. Nếu delayed job đã start, giữ nguyên intent và dùng same-task retry: launcher dưới khóa có thể xác minh owned start, rồi stop/reap bằng D5 trước replacement. DAG khác vẫn bị active-job preflight chặn.
3. Nếu job vẫn `created`/absent hoặc record hỏng, không suy daemon đã quiescent từ `ps` rỗng hay client chết. Không có force-clear CLI tự động trong candidate này. Operator phải có cửa sổ recovery được cấp quyền, bảo đảm không còn launcher/request đang chạy hoặc chờ. Nếu không chứng minh được, giữ BLOCKED; có thể cần **restart đúng Docker daemon trong maintenance window được cấp quyền riêng** để chấm dứt request cũ, rồi kiểm tra/stop owned containers và Spark state.
4. Chỉ sau khi request cũ chắc chắn không còn khả năng create/start, lưu bản sao/hash record và ghi nhận bằng chứng recovery trước khi operator archive/remove **đúng file intent**. Không xóa volume, raw data, snapshot hay record của project khác. Read-only reconcile phải sạch trước trigger lại.

Đây là availability tradeoff có chủ đích cho tình huống cực đoan: fail closed có thể cần operator recovery. Candidate chưa được duyệt không tự cấp quyền restart shared daemon hoặc xóa shared intent. Existing business jobs, publisher order, test nits và runtime dependency versions giữ nguyên.

### Focused F1/F2 correction (2026-12-20, D11 CLOSED)

`_stop_outcome` không giữ stop confirmation khi observation mới thấy RUNNING/starting hoặc unknown. Khi còn đủ budget, tối đa một lệnh stop bổ sung được thực hiện rồi inspect và xác nhận Spark idle; không chắc chắn trả 68. Sau `docker rm` thất bại, bắt buộc inspect lại và xác nhận Spark; không bỏ qua lỗi remove. Remove thất bại nhưng Docker và Spark xác nhận stopped/idle có thể trả 67, kèm diagnostic, vì stopped không đồng nghĩa removed.

Budget chọn additional retry sau `stop_job`: grace + 3×Docker timeout + Spark-confirm + 10s; chỉ retry khi còn reserve grace + 2×Docker timeout + Spark-confirm + 10s. Mỗi Docker call vẫn bounded theo timeout hiện có. Đây là budget để quyết định một lượt reconfirm, không phải hard wall-clock bound cho toàn bộ cleanup (gồm initial stop, pump và final removal/rechecks). Runbook timeout phải tính thêm đường recovery này trước deployment; chưa triển khai shared stack.

Terminal start witness phải parse timestamp Docker với calendar/timezone hợp lệ; hỗ trợ 1–9 chữ số fractional seconds. Missing, whitespace, format sai, date/time không tồn tại và Docker zero-time không gỡ pending intent. Valid timestamp vẫn cho phép normal owned recovery qua resolve rồi normal preflight.
