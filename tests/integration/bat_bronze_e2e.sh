#!/usr/bin/env bash
# BAT-01..06 end to end on an isolated Compose project: fixture HTTP source ->
# trip-downloader -> MinIO (raw + staging + manifest) -> spark-batch on the real
# spark-master/spark-worker -> Iceberg REST -> Trino.
#
#   COMPOSE_PROJECT_NAME=citibike-bat-itest bash tests/integration/bat_bronze_e2e.sh
#
# Refuses to run unless COMPOSE_PROJECT_NAME ends in -itest (docker-compose.yml
# sets name: citibike, the dev stack). Uses its own volumes and host ports
# (59000/59001/58181/58081/58082/58080 by default), so the dev stack can keep
# running. Deletes nothing at the end; clean up with
#   BAT_FIXTURE_DIR=. docker compose -p citibike-bat-itest -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools down -v
# Spark and Trino do not run at the same time (memory).
set -uo pipefail
cd "$(dirname "$0")/../.."

case "${COMPOSE_PROJECT_NAME:-}" in
  *-itest) ;;
  *) echo "refusing to run: set COMPOSE_PROJECT_NAME to a name ending in -itest (e.g. citibike-bat-itest)"; exit 2 ;;
esac
export MINIO_API_PORT=${MINIO_API_PORT:-59000} MINIO_CONSOLE_PORT=${MINIO_CONSOLE_PORT:-59001}
export ICEBERG_REST_PORT=${ICEBERG_REST_PORT:-58181} TRINO_PORT=${TRINO_PORT:-58080}
export SPARK_UI_PORT=${SPARK_UI_PORT:-58081} SPARK_WORKER_UI_PORT=${SPARK_WORKER_UI_PORT:-58082}
export SPARK_WORKER_CORES=${SPARK_WORKER_CORES:-1} SPARK_WORKER_MEMORY=${SPARK_WORKER_MEMORY:-1536m}
LOG_DIR=${BAT_LOG_DIR:-$(mktemp -d /tmp/bat-e2e.XXXXXX)}
mkdir -p "$LOG_DIR"
export BAT_FIXTURE_DIR="$LOG_DIR/fixture"
echo "project=$COMPOSE_PROJECT_NAME logs=$LOG_DIR"

dc() { docker compose -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools "$@"; }
PASS=0
FAIL=0
result() { if [ "$1" = 0 ]; then echo "[PASS] $2"; PASS=$((PASS + 1)); else echo "[FAIL] $2"; FAIL=$((FAIL + 1)); fi; }
# expect <exit code> <name> <command...>: run, log to $LOG_DIR/<name>.log, compare exit status
expect() {
  local want=$1 name=$2; shift 2
  "$@" > "$LOG_DIR/$name.log" 2>&1
  local got=$?
  [ "$got" = "$want" ]; result $? "$name (exit $got, expected $want)"
}
logged() { grep -q -- "$2" "$LOG_DIR/$1.log"; result $? "$1: log contains '$2'"; }

downloader() {  # start end [args...]
  local start=$1 end=$2; shift 2
  timeout 600 docker compose -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools \
    run --rm -e TRIP_START_MONTH="$start" -e TRIP_END_MONTH="$end" trip-downloader \
    python -m ingestion.trip_history.downloader "$@"
}
staging() { dc run --rm --no-deps trip-downloader python -m tests.integration.bat_e2e_check staging "$1"; }
# The compose spark-batch command, plus executor/driver memory that fits a 1.5 GB worker.
# --use-aliases: executors on spark-worker connect back to the driver as spark-batch.
spark_batch() {  # start end
  timeout 900 docker compose -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools \
    run --rm --use-aliases -e TRIP_START_MONTH="$1" -e TRIP_END_MONTH="$2" spark-batch \
    --master spark://spark-master:7077 --deploy-mode client \
    --conf spark.driver.host=spark-batch --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.executor.memory=768m --conf spark.driver.memory=768m \
    /opt/project/batch/jobs/trips_bronze.py
}
trino_json() { dc exec -T trino trino --output-format JSON --execute "$1"; }

python3 tests/integration/bat_fixture.py build "$BAT_FIXTURE_DIR" v1 > "$LOG_DIR/fixture-v1.log"
dc build trip-downloader > "$LOG_DIR/build.log" 2>&1 || true
expect 0 "stack up" dc up -d --wait minio iceberg-rest spark-master spark-worker trip-fixture

# --- BAT-01..03: download, verify, stage, publish ----------------------------
expect 0 "01 downloader 2026-01..02" downloader 2026-01 2026-02
logged "01 downloader 2026-01..02" "Published ready manifest"
expect 0 "02 staging 2026-01 == manifest" staging 2026-01
expect 0 "02 staging 2026-02 == manifest" staging 2026-02
grep -q '"files": \["202601-citibike-tripdata_1.csv", "202601-citibike-tripdata_2.csv"\]' "$LOG_DIR/02 staging 2026-01 == manifest.log"
result $? "02 __MACOSX member not staged; nested member staged by file name"
grep -q '"total_records": 5' "$LOG_DIR/02 staging 2026-01 == manifest.log"
result $? "02 manifest counts 5 logical records (one multiline)"
expect 1 "03 downloader 2026-01..03 (03 is JC only)" downloader 2026-01 2026-03
logged "03 downloader 2026-01..03 (03 is JC only)" "No NYC archive 202603"
logged "03 downloader 2026-01..03 (03 is JC only)" "\[2026-01\] reused"

# --- BAT-04/05: Bronze on the real master/worker -----------------------------
expect 0 "04 spark-batch 2026-01..02" spark_batch 2026-01 2026-02
logged "04 spark-batch 2026-01..02" "Granted executor ID"
logged "04 spark-batch 2026-01..02" "\[2026-01\] Bronze replaced: 5 rows from 2 files"
logged "04 spark-batch 2026-01..02" "\[2026-02\] Bronze replaced: 2 rows from 1 files"
expect 0 "05 spark-batch rerun 2026-01..02" spark_batch 2026-01 2026-02
logged "05 spark-batch rerun 2026-01..02" "\[2026-01\] Bronze replaced: 5 rows"
expect 1 "06 spark-batch 2026-03 without manifest" spark_batch 2026-03 2026-03
logged "06 spark-batch 2026-03 without manifest" "no manifest"

# Corrupted staged object: Bronze refuses, downloader repairs, Bronze succeeds.
expect 0 "07 corrupt staged CSV of 2026-01" dc run --rm --no-deps trip-downloader python -m tests.integration.bat_e2e_check corrupt 2026-01
expect 1 "07 spark-batch refuses corrupted 2026-01" spark_batch 2026-01 2026-01
logged "07 spark-batch refuses corrupted 2026-01" "staged objects do not match the manifest"
expect 0 "08 downloader repairs 2026-01" downloader 2026-01 2026-01
logged "08 downloader repairs 2026-01" "Stored objects do not verify"
expect 0 "08 staging 2026-01 repaired" staging 2026-01

# Changed upstream archive: member changed, renamed, removed.
python3 tests/integration/bat_fixture.py build "$BAT_FIXTURE_DIR" v2 > "$LOG_DIR/fixture-v2.log"
expect 0 "09 downloader 2026-01 changed source" downloader 2026-01 2026-02
logged "09 downloader 2026-01 changed source" "upstream ETag changed"
logged "09 downloader 2026-01 changed source" "Removed 2 staged objects not in the manifest"
logged "09 downloader 2026-01 changed source" "\[2026-02\] reused"
expect 0 "09 staging 2026-01 is exactly the new inventory" staging 2026-01
expect 0 "10 spark-batch 2026-01 after refresh" spark_batch 2026-01 2026-01
logged "10 spark-batch 2026-01 after refresh" "\[2026-01\] Bronze replaced: 3 rows from 2 files"
expect 0 "10 downloader --refresh unchanged" downloader 2026-01 2026-02 --refresh
logged "10 downloader --refresh unchanged" "byte-identical"

# --- Trino reads what Spark wrote --------------------------------------------
dc stop spark-worker spark-master > "$LOG_DIR/spark-stop.log" 2>&1
expect 0 "11 trino up" dc up -d --wait --no-deps trino
trino_json "SELECT source_month, count(*) AS n FROM iceberg.bronze.citibike_trips GROUP BY 1 ORDER BY 1" > "$LOG_DIR/trino-counts.json" 2>&1
grep -q '"source_month":"2026-01","n":3' "$LOG_DIR/trino-counts.json" && grep -q '"source_month":"2026-02","n":2' "$LOG_DIR/trino-counts.json" \
  && [ "$(grep -c source_month "$LOG_DIR/trino-counts.json")" = 2 ]
result $? "12 Trino counts == Spark committed counts == manifests (01: 3, 02: 2, no 03)"
for ym in 2026-01 2026-02; do
  trino_json "SELECT * FROM iceberg.bronze.citibike_trips WHERE source_month = '$ym'" > "$LOG_DIR/trino-$ym.json" 2>&1
  expect 0 "13 Trino content $ym == source CSVs" python3 tests/integration/bat_fixture.py compare "$BAT_FIXTURE_DIR/expected-$ym.json" "$LOG_DIR/trino-$ym.json"
done
trino_json "SELECT operation, summary['citibike.source-month'] AS month, summary['deleted-records'] AS deleted, summary['added-records'] AS added FROM iceberg.bronze.\"citibike_trips\$snapshots\" ORDER BY committed_at" > "$LOG_DIR/trino-snapshots.json" 2>&1
! grep -q '"operation":"delete"' "$LOG_DIR/trino-snapshots.json" \
  && [ "$(grep -c '"operation":"overwrite"' "$LOG_DIR/trino-snapshots.json")" -ge 3 ]
result $? "14 no separate DELETE snapshots; each replacement is one overwrite (>= 3)"
trino_json "SELECT count(*) AS n FROM iceberg.bronze.\"citibike_trips\$files\" WHERE partition.source_month = '2026-02'" > "$LOG_DIR/trino-feb-files.json" 2>&1
trino_json "SHOW CREATE TABLE iceberg.bronze.citibike_trips" > "$LOG_DIR/trino-ddl.json" 2>&1
grep -q "partitioning = ARRAY\['source_month'\]" "$LOG_DIR/trino-ddl.json"
result $? "15 table partitioned by identity source_month"

echo "PASS=$PASS FAIL=$FAIL logs=$LOG_DIR"
[ "$FAIL" = 0 ]
