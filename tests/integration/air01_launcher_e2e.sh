#!/usr/bin/env bash
# AIR-01 (INF-03): Airflow job launcher experiments E1-E19 on an isolated Compose project.
# Design and acceptance criteria: docs/air01-job-launch.md.
#
#   COMPOSE_PROJECT_NAME=citibike-air01-itest bash tests/integration/air01_launcher_e2e.sh
#
# Refuses to run unless COMPOSE_PROJECT_NAME ends in -itest. Own volumes and host ports
# (MinIO 59000/59001, Iceberg REST 58181, Spark UI 58081/58082, Airflow 58083). Airflow runs the
# test DAGs of tests/integration/air01_dags; airflow-scheduler gets the Docker socket and launches
# jobs into this project only. Deletes nothing at the end; clean up with
#   BAT_FIXTURE_DIR=. docker compose -p citibike-air01-itest -f docker-compose.yml \
#     -f infra/airflow/compose.launcher.yml -f tests/integration/bat-fixture.compose.yml \
#     -f tests/integration/air01.compose.yml --profile tools --profile airflow down -v
# Requires prepared shared local images (read-only sources). Uses project-specific image tags and
# Internet on the first run (Airflow image build, Spark jars).
set -uo pipefail
cd "$(dirname "$0")/../.."
PROJECT_ROOT=$(pwd -P)
host_python() { (cd "$PROJECT_ROOT" && python3 "$@"); }

case "${COMPOSE_PROJECT_NAME:-}" in
  *-itest) ;;
  *) echo "refusing to run: set COMPOSE_PROJECT_NAME to a name ending in -itest (e.g. citibike-air01-itest)"; exit 2 ;;
esac
P=$COMPOSE_PROJECT_NAME
# All Compose consumers, including nested scheduler launches, use this project's tags.
export AIR01_PYTHON_IMAGE="$P/python:air01"
export AIR01_SPARK_IMAGE="$P/spark:air01"
export AIR01_AIRFLOW_IMAGE="$P/airflow:air01"
export MINIO_API_PORT=${MINIO_API_PORT:-59000} MINIO_CONSOLE_PORT=${MINIO_CONSOLE_PORT:-59001}
export ICEBERG_REST_PORT=${ICEBERG_REST_PORT:-58181} TRINO_PORT=${TRINO_PORT:-58080}
export SPARK_UI_PORT=${SPARK_UI_PORT:-58081} SPARK_WORKER_UI_PORT=${SPARK_WORKER_UI_PORT:-58082}
export AIRFLOW_PORT=${AIRFLOW_PORT:-58083}
# One worker core (spark.cores.max 1); memory for the default 2g executor of the real jobs.
export SPARK_WORKER_CORES=${SPARK_WORKER_CORES:-1} SPARK_WORKER_MEMORY=${SPARK_WORKER_MEMORY:-2304m}
export CITIBIKE_HOST_REPO=$PROJECT_ROOT CITIBIKE_COMPOSE_PROJECT=$P
export DOCKER_GID=${DOCKER_GID:-$(stat -c %g /var/run/docker.sock)}
LOG_DIR=${AIR01_LOG_DIR:-$(mktemp -d /tmp/air01-e2e.XXXXXX)}
mkdir -p "$LOG_DIR"
export BAT_FIXTURE_DIR="$LOG_DIR/fixture"
echo "project=$P logs=$LOG_DIR"

DC=(docker compose -f docker-compose.yml -f infra/airflow/compose.launcher.yml
    -f tests/integration/bat-fixture.compose.yml -f tests/integration/air01.compose.yml
    --profile tools --profile airflow)
dc() { "${DC[@]}" "$@"; }
AF() { dc exec -T airflow-scheduler airflow "$@"; }
APY() { dc exec -T airflow-scheduler python3 "$PROJECT_ROOT/tests/integration/air01_af.py" "$@"; }
EV() { host_python tests/integration/air01_events.py "$@"; }
EVENTS="$LOG_DIR/docker-events.jsonl"
EMPTY='{}'

PASS=0
FAIL=0
result() { if [ "$1" = 0 ]; then echo "[PASS] $2"; PASS=$((PASS + 1)); else echo "[FAIL] $2"; FAIL=$((FAIL + 1)); fi; }
expect() {  # expect <exit code|nonzero> <name> <command...>
  local want=$1 name=$2; shift 2
  "$@" > "$LOG_DIR/$name.log" 2>&1
  local got=$?
  if [ "$want" = nonzero ]; then [ "$got" != 0 ]; else [ "$got" = "$want" ]; fi
  result $? "$name (exit $got, expected $want)"
}
check() { local name=$1; shift; "$@" >> "$LOG_DIR/checks.log" 2>&1; result $? "$name"; }
logged() { grep -q -- "$2" "$LOG_DIR/$1.log"; result $? "$1: log contains '$2'"; }

# Launcher called directly in the scheduler with a made-up task identity (argument checks).
direct() {  # direct <run id> <launcher args...>; extra docker exec options in DIRECT_ENV
  local run=$1; shift
  # shellcheck disable=SC2086
  dc exec -T -e AIRFLOW_CTX_DAG_ID=air01_direct -e AIRFLOW_CTX_DAG_RUN_ID="$run" \
    -e AIRFLOW_CTX_TASK_ID=direct -e AIRFLOW_CTX_TRY_NUMBER=1 ${DIRECT_ENV:-} \
    airflow-scheduler python3 /opt/airflow/launcher/citibike_job.py "$@"
}
run_dag() {  # run_dag <dag> <run id> [conf] [timeout s]: trigger, wait, print the final state
  AF dags trigger -r "$2" -c "${3:-$EMPTY}" "$1" > "$LOG_DIR/trigger-$2.log" 2>&1 || { echo "trigger failed"; return 1; }
  APY wait-run "$1" "$2" "${4:-1800}"
}
expect_run() {  # expect_run <success|failed> <name> <dag> <run id> [conf] [timeout]
  local want=$1 name=$2; shift 2
  local got
  got=$(run_dag "$@" | tail -1)
  [ "$got" = "$want" ]
  result $? "$name (DAG run $2: $got, expected $want)"
}
ti_state() { APY ti "$1" "$2" "$3" | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"])'; }
ti_try() { APY ti "$1" "$2" "$3" | python3 -c 'import json,sys; print(json.load(sys.stdin)["try_number"])'; }
expect_ti() {  # expect_ti <state> <dag> <run id> <task>
  local got
  got=$(ti_state "$2" "$3" "$4")
  [ "$got" = "$1" ]
  result $? "$3/$4 is $got (expected $1)"
}
save_tlog() {  # save_tlog <dag> <run id> <task> <try> <name>: Airflow task log -> $LOG_DIR/<name>.log
  dc exec -T airflow-scheduler cat "/opt/airflow/logs/dag_id=$1/run_id=$2/task_id=$3/attempt=$4.log" > "$LOG_DIR/$5.log" 2>&1
}
save_llog() {  # save_llog <dag> <run id> <task> <try> <name>: launcher file log
  local name
  name=$(EV name "$1" "$2" "$3" "$4")
  dc exec -T airflow-scheduler cat "/opt/airflow/logs/citibike-launcher/$name.log" > "$LOG_DIR/$5.log" 2>&1
}
xcom() { APY xcom "$1" "$2" "$3"; }
job_containers() {  # running Batch one-off containers of this project
  docker ps --filter "label=com.docker.compose.project=$P" --filter label=com.docker.compose.oneoff=True --format '{{.Names}}'
}
wait_running() {  # wait_running <run id> <task> <timeout s>: name of the task's running container
  local i name
  for i in $(seq 1 "$3"); do
    name=$(docker ps --filter "label=org.citibike.airflow.run_id=$1" --filter "label=org.citibike.airflow.task_id=$2" \
      --filter status=running --format '{{.Names}}' | head -1)
    [ -n "$name" ] && { echo "$name"; return 0; }
    sleep 1
  done
  return 1
}
wait_gone() {  # wait_gone <container> <timeout s>
  local i
  for i in $(seq 1 "$2"); do
    [ -z "$(docker ps -q --filter "name=^$1\$")" ] && return 0
    sleep 1
  done
  return 1
}
spark_apps() { curl -s "http://127.0.0.1:$SPARK_UI_PORT/json/" | python3 -c 'import json,sys; print(" ".join(a["name"] for a in json.load(sys.stdin)["activeapps"]))'; }
lifetime_between() {  # lifetime_between <container> <min s> <max s>
  local t
  t=$(EV lifetime "$EVENTS" "$1")
  echo "$1 lifetime ${t}s (expected $2..$3)" >> "$LOG_DIR/checks.log"
  python3 -c "import sys; t=float('$t') if '$t' != 'unknown' else -1; sys.exit(0 if $2 <= t <= $3 else 1)"
}
capture_quality() {  # BAT-12 capture of the published Silver tables (fixture only), sequential reader
  dc run --rm --no-deps spark-batch-silver --master spark://spark-master:7077 --deploy-mode client \
    --conf spark.driver.host=spark-batch-silver --conf spark.driver.bindAddress=0.0.0.0 \
    /opt/project/tests/integration/bat12_check.py
}

# --- evidence streams -------------------------------------------------------------
docker events --filter "label=com.docker.compose.project=$P" --filter type=container --format '{{json .}}' > "$EVENTS" &
EVENTS_PID=$!
docker events --filter label=org.citibike.job --filter event=create --format '{{json .}}' > "$LOG_DIR/job-creates-all-projects.jsonl" &
CREATES_PID=$!
trap 'kill $EVENTS_PID $CREATES_PID 2>/dev/null' EXIT
shared_image_ids() { docker image inspect --format '{{.Id}}' citibike/python:local citibike/spark:3.5.6-local citibike/airflow:2.10.5-local; }
image_ids() { docker image inspect --format '{{.Id}}' "$AIR01_PYTHON_IMAGE" "$AIR01_SPARK_IMAGE" "$AIR01_AIRFLOW_IMAGE"; }
shared_image_ids > "$LOG_DIR/shared-images-before.txt" || exit 2
# Missing test tags are expected before the first provisioning; retain that inventory too.
image_ids > "$LOG_DIR/images-before-setup.txt" 2> "$LOG_DIR/images-before-setup.stderr.txt" || true
# Reuse the prepared Python image by adding a project tag, without replacing its shared tag.
docker image tag citibike/python:local "$AIR01_PYTHON_IMAGE" || exit 2

# === E1: infrastructure, DAG import, Docker access ====================================
host_python tests/integration/bat_silver_fixture.py build "$BAT_FIXTURE_DIR" v1 > "$LOG_DIR/fixture-v1.log"
expect 0 "E1 stack up" dc up -d --wait minio iceberg-rest spark-master spark-worker trip-fixture
expect 0 "E1 airflow up" dc up -d --wait airflow-scheduler airflow-webserver
# G3 measures the job phase, after intentional isolated provisioning builds.
image_ids > "$LOG_DIR/images-before.txt" || exit 2
shared_image_ids > "$LOG_DIR/shared-images-after-setup.txt" || exit 2
check "G3 setup preserves shared development image IDs" cmp "$LOG_DIR/shared-images-before.txt" "$LOG_DIR/shared-images-after-setup.txt"
SM_BEFORE=$(docker inspect --format '{{.Id}} {{.State.StartedAt}}' "$(dc ps -q spark-master)")
expect 0 "E1 dag import" AF dags list-import-errors
logged "E1 dag import" "No data found"
expect 0 "E1 dags listed" AF dags list -o plain
for d in air01_probe air01_probe_peer air01_probe_airflow_timeout air01_spark_probe air01_silver_crash air01_gate_check \
         air01_downloader_retry air01_batch_chain; do
  AF dags unpause "$d" >> "$LOG_DIR/unpause.log" 2>&1
  logged "E1 dags listed" "$d"
done
expect 0 "E1 scheduler reaches the Docker daemon" dc exec -T airflow-scheduler docker version
expect 0 "E1 scheduler sees the repository at its host path" dc exec -T airflow-scheduler test -f "$PROJECT_ROOT/docker-compose.yml"
expect 0 "E1 webserver has no Docker socket" dc exec -T airflow-webserver sh -c '! test -e /var/run/docker.sock'
expect 1 "E1 silver status before any run (EMPTY blocks)" direct E1-status run silver-status --deadline-seconds 1200
logged "E1 silver status before any run (EMPTY blocks)" '"state": "EMPTY"'

# === E2 / E5: arguments are validated before any Docker call ===========================
SINCE=$(date +%s%N)
DIRECT_ENV="-e CITIBIKE_COMPOSE_PROJECT=citibike-dev" expect 64 "E2 project outside the allowlist" direct E2a run probe --scenario exit0 --deadline-seconds 60
DIRECT_ENV="-e CITIBIKE_COMPOSE_FILES=docker-compose.yml,../x.yml" expect 64 "E2 Compose file outside the repository" direct E2b run probe --scenario exit0 --deadline-seconds 60
expect 64 "E5 month 2026-1 (accepted by the downloader) refused" direct E5a run download --month 2026-1 --deadline-seconds 60
expect 64 "E5 month with shell text refused" direct E5b run download --month '2026-10;id' --deadline-seconds 60
expect 64 "E5 unknown job refused" direct E5c run 'download;id' --deadline-seconds 60
expect 64 "E5 probe scenario outside the allowlist" direct E5d run probe --scenario 'sleep $(id)' --deadline-seconds 60
expect nonzero "E5 Airflow refuses month 2026-1 at trigger" AF dags trigger -r E5e -c '{"month":"2026-1"}' air01_batch_chain
sleep 3
check "E2/E5 no container created by refused requests" test "$(EV creates "$EVENTS" "$SINCE")" = 0
check "E5 no DAG run created for the refused month" test "$(APY run-state air01_batch_chain E5e)" = None

# === E3 / E4: exit codes and logs =====================================================
expect_run success "E3 successful job" air01_probe E3 '{"scenario": "exit0", "deadline": 60}' 300
save_tlog air01_probe E3 probe 1 "E3 task log"
logged "E3 task log" "AIR01_PROBE start scenario=exit0"
logged "E3 task log" "AIR01_PROBE stderr line"
logged "E3 task log" 'CITIBIKE_RESULT {"classification": "SUCCEEDED"'
xcom air01_probe E3 probe > "$LOG_DIR/E3 xcom.log" 2>&1
logged "E3 xcom" "^CITIBIKE_RESULT "
for code in 1 99 137; do
  expect_run failed "E4 job exit $code fails the run" air01_probe "E4-$code" "{\"scenario\": \"exit$code\", \"deadline\": 60}" 300
  expect_ti failed air01_probe "E4-$code" probe
  save_tlog air01_probe "E4-$code" probe 1 "E4-$code task log"
  logged "E4-$code task log" "Command exited with return code $code"
done

# === E6 / E8: timeouts stop the container ============================================
expect_run failed "E6a launcher deadline" air01_probe E6a '{"scenario": "sleep", "deadline": 15}' 300
save_llog air01_probe E6a probe 1 "E6a launcher log"
logged "E6a launcher log" "deadline of 15s reached"
logged "E6a launcher log" '"classification": "TIMEOUT_STOPPED"'
check "E6a container stopped 15-45 s after start" lifetime_between "$(EV name air01_probe E6a probe 1)" 14 45
expect_run failed "E8 job ignoring SIGTERM is killed after the grace period" air01_probe E8 '{"scenario": "ignore-term", "deadline": 15}' 300
save_llog air01_probe E8 probe 1 "E8 launcher log"
logged "E8 launcher log" "AIR01_PROBE SIGTERM ignored"
logged "E8 launcher log" '"exit_code": 137'
logged "E8 launcher log" "deadline of 15s reached"
logged "E8 launcher log" '"classification": "TIMEOUT_STOPPED"'
logged "E8 launcher log" '"launcher_exit": 67'
check "E8 SIGKILL follows SIGTERM after configured 20 s grace; stopped within 55 s" \
  EV grace "$EVENTS" "$(EV name air01_probe E8 probe 1)" 20 55
check "E8 underlying container is stopped" wait_gone "$(EV name air01_probe E8 probe 1)" 5
expect_run failed "E6b Airflow execution_timeout" air01_probe_airflow_timeout E6b "$EMPTY" 300
save_llog air01_probe_airflow_timeout E6b probe 1 "E6b launcher log"
logged "E6b launcher log" "received signal 15"
logged "E6b launcher log" '"classification": "CANCELLED_STOPPED"'
check "E6b container stopped within 40 s timeout + grace" lifetime_between "$(EV name air01_probe_airflow_timeout E6b probe 1)" 30 70
AF dags trigger -r E6c -c '{"deadline": 150}' air01_spark_probe > "$LOG_DIR/trigger-E6c.log" 2>&1
for i in $(seq 1 60); do [ -n "$(spark_apps)" ] && break; sleep 3; done
echo "E6c active apps during run: $(spark_apps)" >> "$LOG_DIR/checks.log"
check "E6c Spark application registered" test "$(spark_apps)" = citibike-trips-air01-probe
check "E6c run failed" test "$(APY wait-run air01_spark_probe E6c 600)" = failed
save_llog air01_spark_probe E6c spark_probe 1 "E6c launcher log"
logged "E6c launcher log" '"classification": "TIMEOUT_STOPPED"'
logged "E6c launcher log" "Successfully stopped SparkContext"
logged "E6c launcher log" "no Batch Spark application active"
check "E6c no Spark application left" test -z "$(spark_apps)"

# === E7: cancellation from the UI ("Mark failed") ======================================
AF dags trigger -r E7 -c '{"scenario": "sleep", "deadline": 600}' air01_probe > "$LOG_DIR/trigger-E7.log" 2>&1
E7_NAME=$(wait_running E7 probe 120)
check "E7 job running" test -n "$E7_NAME"
sleep 5
expect 0 "E7 mark failed" APY mark-failed air01_probe E7 probe
check "E7 container gone within 40 s of mark failed" wait_gone "$E7_NAME" 40
check "E7 run failed" test "$(APY wait-run air01_probe E7 120)" = failed
sleep 5
save_llog air01_probe E7 probe 1 "E7 launcher log"
logged "E7 launcher log" "received signal 15"
logged "E7 launcher log" '"classification": "CANCELLED_STOPPED"'

# === E10: a manual Batch run blocks Airflow ===========================================
expect 0 "E10 manual run started" dc run -d --no-deps --name air01-manual-writer -e AIR01_SCENARIO=sleep air01-probe
SINCE=$(date +%s%N)
expect_run failed "E10 Airflow run refused while a manual writer runs" air01_probe E10 '{"scenario": "exit0", "deadline": 60}' 300
save_tlog air01_probe E10 probe 1 "E10 task log"
logged "E10 task log" '"classification": "BLOCKED"'
logged "E10 task log" "air01-manual-writer service=air01-probe status=running"
logged "E10 task log" "not started by Airflow"
check "E10 refused run created no container" test "$(EV creates "$EVENTS" "$SINCE")" = 0
docker stop -t 5 air01-manual-writer > /dev/null && docker rm air01-manual-writer > /dev/null
expect_run success "E10 runs once the manual writer is gone" air01_probe E10b '{"scenario": "exit0", "deadline": 60}' 300

# === E9: scheduler interruption ========================================================
AF dags trigger -r E9 -c '{"scenario": "sleep", "deadline": 300}' air01_probe > "$LOG_DIR/trigger-E9.log" 2>&1
E9_NAME=$(wait_running E9 probe 120)
check "E9 job running" test -n "$E9_NAME"
sleep 5
docker kill "$(dc ps -q airflow-scheduler)" > "$LOG_DIR/E9 scheduler kill.log" 2>&1
sleep 10
check "E9 job container survives the scheduler (orphan)" test -n "$(docker ps -q --filter "name=^$E9_NAME\$")"
expect 0 "E9 scheduler back" dc up -d --wait airflow-scheduler
E9_STATE=$(APY wait-run air01_probe E9 600 | tail -1)
E9_TRY=$(ti_try air01_probe E9 probe)
echo "E9: run $E9_STATE, task try $E9_TRY, orphan running: $(docker ps -q --filter "name=^$E9_NAME\$")" | tee -a "$LOG_DIR/checks.log"
if [ -n "$(docker ps -q --filter "name=^$E9_NAME\$")" ]; then
  # Airflow gave up on the task (zombie) while its container still runs: the next writer must refuse.
  expect_run failed "E9 next run refused while the orphan runs" air01_probe E9b '{"scenario": "exit0", "deadline": 60}' 300
  save_tlog air01_probe E9b probe 1 "E9b task log"
  logged "E9b task log" "$E9_NAME"
  logged "E9b task log" '"classification": "BLOCKED"'
  expect 65 "E9 reconcile reports the orphan" direct E9-reconcile reconcile
  logged "E9 reconcile reports the orphan" "RUNNING $E9_NAME"
  docker stop -t 20 "$E9_NAME" > "$LOG_DIR/E9 operator stop.log" 2>&1  # runbook: operator stops the orphan
else
  # Airflow reset and reran the task: the new attempt must have stopped the old container first.
  save_tlog air01_probe E9 probe "$E9_TRY" "E9 retry task log"
  logged "E9 retry task log" "stopping a container left by an earlier attempt of this task: $E9_NAME"
fi
expect 0 "E9 reconcile removes exited Airflow containers" direct E9-cleanup reconcile --remove-exited
expect_run success "E9 runs after the orphan is gone" air01_probe E9c '{"scenario": "exit0", "deadline": 60}' 300

# === E11: downloader temporary failure, Airflow retry ==================================
dc stop trip-fixture > "$LOG_DIR/E11 fixture stop.log" 2>&1
AF dags trigger -r E11 -c '{"month": "2026-03"}' air01_downloader_retry > "$LOG_DIR/trigger-E11.log" 2>&1
expect 0 "E11 first attempt fails, task up for retry" APY wait-ti air01_downloader_retry E11 download_trip_history up_for_retry 600
expect 0 "E11 source back" dc up -d --wait --no-deps trip-fixture
check "E11 run succeeds on the retry" test "$(APY wait-run air01_downloader_retry E11 900 | tail -1)" = success
check "E11 task needed exactly 2 tries" test "$(ti_try air01_downloader_retry E11 download_trip_history)" = 2
save_tlog air01_downloader_retry E11 download_trip_history 1 "E11 try 1"
save_tlog air01_downloader_retry E11 download_trip_history 2 "E11 try 2"
logged "E11 try 1" "cannot list the tripdata bucket"
logged "E11 try 2" '"classification": "SUCCEEDED"'

# === E12 / E16: the real Batch chain on the fixture, rerun ==============================
expect_run success "E12a chain 2026-03" air01_batch_chain E12a '{"month": "2026-03"}' 3600
for t in validate_parameters check_infrastructure download_trip_history spark_bronze spark_silver verify_silver_publication pipeline_summary; do
  save_tlog air01_batch_chain E12a "$t" 1 "E12a $t"
done
logged "E12a spark_bronze" "TRIP_START_MONTH=2026-03"
logged "E12a spark_bronze" "\[2026-03\] Bronze replaced: 10 rows from 2 files"
logged "E12a verify_silver_publication" "PASS: COMPLETE publication of the expected Silver run"
expect_run success "E12b chain 2026-11" air01_batch_chain E12b '{"month": "2026-11"}' 3600
save_tlog air01_batch_chain E12b spark_bronze 1 "E12b spark_bronze"
save_tlog air01_batch_chain E12b spark_silver 1 "E12b spark_silver"
save_tlog air01_batch_chain E12b verify_silver_publication 1 "E12b gate"
logged "E12b spark_bronze" "\[2026-11\] Bronze replaced: 7 rows from 1 files"
logged "E12b spark_silver" '"silver_rows": 8, "conflict_records": 7, "conflict_ride_ids": 3'
logged "E12b gate" "PASS: COMPLETE publication of the expected Silver run"
expect 0 "E16 quality capture after E12b" capture_quality
expect_run success "E16 same-input rerun 2026-11" air01_batch_chain E16 '{"month": "2026-11"}' 3600
expect 0 "E16 quality capture after the rerun" capture_quality
expect 0 "E16 business content unchanged" host_python tests/integration/bat12_check.py compare \
  "$LOG_DIR/E16 quality capture after E12b.log" "$LOG_DIR/E16 quality capture after the rerun.log"
check "E16 rerun published a new Silver run id" test "$(xcom air01_batch_chain E12b spark_silver | python3 -c 'import json,sys; print(json.loads(sys.stdin.read()[16:])["silver"]["run_id"])')" != \
  "$(xcom air01_batch_chain E16 spark_silver | python3 -c 'import json,sys; print(json.loads(sys.stdin.read()[16:])["silver"]["run_id"])')"

# === E17: concurrent triggers ===========================================================
AF dags trigger -r E17a -c '{"month": "2026-03"}' air01_batch_chain > "$LOG_DIR/trigger-E17a.log" 2>&1
AF dags trigger -r E17b -c '{"month": "2026-11"}' air01_batch_chain > "$LOG_DIR/trigger-E17b.log" 2>&1
sleep 20
echo "E17 after 20 s: E17a $(APY run-state air01_batch_chain E17a), E17b $(APY run-state air01_batch_chain E17b)" | tee -a "$LOG_DIR/checks.log"
check "E17 second run queued while the first runs" test "$(APY run-state air01_batch_chain E17b)" = queued
check "E17a succeeds" test "$(APY wait-run air01_batch_chain E17a 3600 | tail -1)" = success
check "E17b succeeds" test "$(APY wait-run air01_batch_chain E17b 3600 | tail -1)" = success
APY runs air01_batch_chain > "$LOG_DIR/E17 runs.json"
check "E17 runs did not overlap" python3 -c "
import json; r = {x['run_id']: x for x in json.load(open('$LOG_DIR/E17 runs.json'))}
print(r['E17a'], r['E17b']); assert r['E17b']['start'] >= r['E17a']['end']"

# === E19: two different DAGs at once (review F3) =======================================
# Per-DAG limits do not serialize them: the launcher's lock + preflight must. Exactly one job
# runs (stopped at its 30 s deadline); the other is BLOCKED, or (if the scheduler started them
# more than 30 s apart) both ran one after the other. G1 checks the intervals from docker events.
AF dags trigger -r E19a -c '{"scenario": "sleep", "deadline": 30}' air01_probe > "$LOG_DIR/trigger-E19a.log" 2>&1 &
E19A_PID=$!
AF dags trigger -r E19b -c '{"scenario": "sleep", "deadline": 30}' air01_probe_peer > "$LOG_DIR/trigger-E19b.log" 2>&1 &
E19B_PID=$!
wait "$E19A_PID" "$E19B_PID"   # only the triggers: the docker events collectors run until the end
APY wait-run air01_probe E19a 900 > /dev/null; APY wait-run air01_probe_peer E19b 900 > /dev/null
save_tlog air01_probe E19a probe 1 "E19a task log"
save_tlog air01_probe_peer E19b probe 1 "E19b task log"
check "E19 two DAGs at once: one job ran, the other was BLOCKED (never both at once)" python3 -c "
import json, sys
def cls(f):
    lines = [l for l in open(f) if 'CITIBIKE_RESULT ' in l]
    return json.loads(lines[-1].split('CITIBIKE_RESULT ', 1)[1])['classification'] if lines else None
got = sorted([cls('$LOG_DIR/E19a task log.log'), cls('$LOG_DIR/E19b task log.log')])
print('E19 classifications:', got)
assert got in (['BLOCKED', 'TIMEOUT_STOPPED'], ['TIMEOUT_STOPPED', 'TIMEOUT_STOPPED']), got"

# === E13: Silver PARTIAL blocks downstream; rerun recovers =============================
expect_run failed "E13 Silver killed between its two commits" air01_silver_crash E13 "$EMPTY" 2400
save_tlog air01_silver_crash E13 silver_crash 1 "E13 crash"
logged "E13 crash" "killing the driver before the silver.trips commit"
E17B_RESULT=$(xcom air01_batch_chain E17b spark_silver)
expect_run failed "E13 gate rejects PARTIAL" air01_gate_check E13g "$(python3 -c 'import json,sys; print(json.dumps({"silver_result": sys.argv[1]}))' "$E17B_RESULT")" 1800
save_tlog air01_gate_check E13g verify_silver_publication 1 "E13 gate"
logged "E13 gate" "REJECTED: publication state is PARTIAL"
expect_run success "E13 chain rerun recovers COMPLETE" air01_batch_chain E13r '{"month": "2026-11"}' 3600
E13R_RESULT=$(xcom air01_batch_chain E13r spark_silver)

# === E14: catalog unavailable -> UNKNOWN blocks =======================================
dc stop iceberg-rest > "$LOG_DIR/E14 catalog stop.log" 2>&1
expect_run failed "E14 gate rejects UNKNOWN" air01_gate_check E14 "$(python3 -c 'import json,sys; print(json.dumps({"silver_result": sys.argv[1]}))' "$E13R_RESULT")" 1800
save_tlog air01_gate_check E14 verify_silver_publication 1 "E14 gate"
logged "E14 gate" "REJECTED: publication state is UNKNOWN"
expect 0 "E14 catalog back" dc up -d --wait --no-deps iceberg-rest
expect_run success "E14 gate passes again for the same run" air01_gate_check E14b "$(python3 -c 'import json,sys; print(json.dumps({"silver_result": sys.argv[1]}))' "$E13R_RESULT")" 1800

# === E15: stale COMPLETE ================================================================
E12A_RESULT=$(xcom air01_batch_chain E12a spark_silver)
expect_run failed "E15a gate rejects an older run's publication" air01_gate_check E15a "$(python3 -c 'import json,sys; print(json.dumps({"silver_result": sys.argv[1]}))' "$E12A_RESULT")" 1800
save_tlog air01_gate_check E15a verify_silver_publication 1 "E15a gate"
logged "E15a gate" "stale or foreign publication"
# November re-staged upstream; a chain for March then fails in Silver (provenance check) while
# the previous COMPLETE publication stays in place: the failed run must not look successful.
host_python tests/integration/bat_silver_fixture.py build "$BAT_FIXTURE_DIR" v2 > "$LOG_DIR/fixture-v2.log"
expect_run success "E15 November re-staged upstream" air01_downloader_retry E15d '{"month": "2026-11"}' 900
save_tlog air01_downloader_retry E15d download_trip_history 1 "E15d download"
logged "E15d download" "upstream ETag changed"
expect_run failed "E15b/E18 chain with a failing Silver is a failed run" air01_batch_chain E15b '{"month": "2026-03"}' 3600
save_tlog air01_batch_chain E15b spark_silver 1 "E15b spark_silver"
save_tlog air01_batch_chain E15b pipeline_summary 1 "E15b summary"
logged "E15b spark_silver" "FAILED before publishing; both Silver tables unchanged"
expect_ti upstream_failed air01_batch_chain E15b verify_silver_publication
expect_ti failed air01_batch_chain E15b pipeline_summary
logged "E15b summary" "pipeline not successful"
expect_run success "E15 the older COMPLETE publication is still in place" air01_gate_check E15c "$(python3 -c 'import json,sys; print(json.dumps({"silver_result": sys.argv[1]}))' "$E13R_RESULT")" 1800
expect_run success "E15 chain for the re-staged month recovers" air01_batch_chain E15r '{"month": "2026-11"}' 3600

# === global checks =======================================================================
sleep 5
kill $EVENTS_PID $CREATES_PID 2>/dev/null
check "G1 no two Batch job containers ever ran at once" EV overlap "$EVENTS"
EV intervals "$EVENTS" > "$LOG_DIR/job-intervals.json"
check "G2 spark-master never recreated or restarted" test "$(docker inspect --format '{{.Id}} {{.State.StartedAt}}' "$(dc ps -q spark-master)")" = "$SM_BEFORE"
image_ids > "$LOG_DIR/images-after.txt"
check "G3 job images never rebuilt" cmp "$LOG_DIR/images-before.txt" "$LOG_DIR/images-after.txt"
shared_image_ids > "$LOG_DIR/shared-images-after.txt"
check "G3 entire run preserves shared development image IDs" cmp "$LOG_DIR/shared-images-before.txt" "$LOG_DIR/shared-images-after.txt"
dc exec -T airflow-scheduler sh -c 'grep -h "\] argv: " /opt/airflow/logs/citibike-launcher/*.log' > "$LOG_DIR/launcher-argv.log"
check "G4 every launch used --no-deps" sh -c "test -s '$LOG_DIR/launcher-argv.log' && ! grep -v -- '\"--no-deps\"' '$LOG_DIR/launcher-argv.log'"
check "G5 every job container was created in $P" EV single-project "$LOG_DIR/job-creates-all-projects.jsonl" "$P"
check "G6 no Batch job container left running" test -z "$(job_containers)"
check "G7 no Batch Spark application left" test -z "$(spark_apps)"
dc exec -T airflow-scheduler sh -c 'cat /opt/airflow/logs/citibike-launcher/*.log' > "$LOG_DIR/launcher-all.log" 2>&1

echo "AIR-01 e2e: $PASS passed, $FAIL failed (logs: $LOG_DIR)"
printf '{"project": "%s", "passed": %d, "failed": %d}\n' "$P" "$PASS" "$FAIL" > "$LOG_DIR/summary.json"
[ "$FAIL" = 0 ]
