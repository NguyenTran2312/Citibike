#!/usr/bin/env bash
# BAT-07..11 Silver trips end to end on an isolated Compose project: fixture HTTP source ->
# trip-downloader -> MinIO -> Bronze and Silver on the real spark-master/spark-worker ->
# Iceberg REST -> Trino. Same isolation rules as bat_bronze_e2e.sh:
#
#   COMPOSE_PROJECT_NAME=citibike-silver-itest bash tests/integration/bat_silver_e2e.sh
#
# Refuses to run unless COMPOSE_PROJECT_NAME ends in -itest. Own volumes and host ports
# (59000/59001/58181/58081/58082/58080 by default). Deletes nothing at the end; clean up with
#   BAT_FIXTURE_DIR=. docker compose -p citibike-silver-itest -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools down -v
#
# Checks: Silver counts and audit with logical row numbers (quoted CRLF/LF, blank line);
# both commits marked with one run id; a driver SIGKILL between the two commits leaves the
# audit new and silver.trips old (state PARTIAL) and a rerun recovers; a re-staged month is
# refused until Bronze reloads it; Trino sees local columns as timestamp(6) and UTC columns
# as timestamp(6) with time zone, with the same values under two session time zones.
set -uo pipefail
cd "$(dirname "$0")/../.."
PROJECT_ROOT=$(pwd -P)
# Docker Desktop can invalidate a WSL cwd on a Windows bind mount. Re-enter the
# repository for host Python so imports resolve from the current mount.
host_python() { (cd "$PROJECT_ROOT" && python3 "$@"); }

case "${COMPOSE_PROJECT_NAME:-}" in
  *-itest) ;;
  *) echo "refusing to run: set COMPOSE_PROJECT_NAME to a name ending in -itest (e.g. citibike-silver-itest)"; exit 2 ;;
esac
export MINIO_API_PORT=${MINIO_API_PORT:-59000} MINIO_CONSOLE_PORT=${MINIO_CONSOLE_PORT:-59001}
export ICEBERG_REST_PORT=${ICEBERG_REST_PORT:-58181} TRINO_PORT=${TRINO_PORT:-58080}
export SPARK_UI_PORT=${SPARK_UI_PORT:-58081} SPARK_WORKER_UI_PORT=${SPARK_WORKER_UI_PORT:-58082}
export SPARK_WORKER_CORES=${SPARK_WORKER_CORES:-1} SPARK_WORKER_MEMORY=${SPARK_WORKER_MEMORY:-1536m}
LOG_DIR=${BAT_LOG_DIR:-$(mktemp -d /tmp/bat-silver-e2e.XXXXXX)}
mkdir -p "$LOG_DIR"
export BAT_FIXTURE_DIR="$LOG_DIR/fixture"
echo "project=$COMPOSE_PROJECT_NAME logs=$LOG_DIR"

DC=(docker compose -f docker-compose.yml -f tests/integration/bat-fixture.compose.yml --profile tools)
dc() { "${DC[@]}" "$@"; }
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
logged() { grep -q -- "$2" "$LOG_DIR/$1.log"; result $? "$1: log contains '$2'"; }

downloader() {  # month
  timeout 600 "${DC[@]}" run --rm -e TRIP_START_MONTH="$1" -e TRIP_END_MONTH="$1" trip-downloader \
    python -m ingestion.trip_history.downloader
}
submit() {  # service script [args...] ; extra env through SUBMIT_ENV (e.g. "-e SILVER_STATUS_ONLY=1")
  local service=$1; shift
  # shellcheck disable=SC2086
  timeout 900 "${DC[@]}" run --rm ${SUBMIT_ENV:-} "$service" \
    --master spark://spark-master:7077 --deploy-mode client \
    --conf spark.driver.host="$service" --conf spark.driver.bindAddress=0.0.0.0 \
    --conf spark.executor.memory=768m --conf spark.driver.memory=768m "$@"
}
bronze() { SUBMIT_ENV="-e TRIP_START_MONTH=$1 -e TRIP_END_MONTH=$1" submit spark-batch /opt/project/batch/jobs/trips_bronze.py; }
silver() { submit spark-batch-silver /opt/project/batch/jobs/trips_silver.py; }
silver_status() { SUBMIT_ENV="-e SILVER_STATUS_ONLY=1" submit spark-batch-silver /opt/project/batch/jobs/trips_silver.py; }
silver_crash() { submit spark-batch-silver /opt/project/tests/integration/silver_crash.py "$1"; }
capture_quality() { submit spark-batch-silver /opt/project/tests/integration/bat12_check.py; }
trino_json() { dc exec -T trino trino --output-format JSON --execute "$1"; }
trino_tz() { dc exec -T trino trino --output-format JSON --timezone "$1" --execute "$2"; }

host_python tests/integration/bat_silver_fixture.py build "$BAT_FIXTURE_DIR" v1 > "$LOG_DIR/fixture-v1.log"
dc stop trino > "$LOG_DIR/trino-stop.log" 2>&1  # Spark and Trino do not run at the same time (memory)
expect 0 "stack up" dc up -d --wait minio iceberg-rest spark-master spark-worker trip-fixture

# --- Bronze: March, then November (the latest Bronze snapshot is November's) --
expect 0 "01 downloader 2026-03" downloader 2026-03
expect 0 "01 downloader 2026-11" downloader 2026-11
expect 0 "02 bronze 2026-03" bronze 2026-03
logged "02 bronze 2026-03" "\[2026-03\] Bronze replaced: 10 rows from 2 files"
expect 0 "02 bronze 2026-11" bronze 2026-11
logged "02 bronze 2026-11" "\[2026-11\] Bronze replaced: 7 rows from 1 files"

# --- Silver: complete run, status, deterministic rerun -------------------------
expect 0 "03 silver" silver
logged "03 silver" '"silver_rows": 8, "conflict_records": 7, "conflict_ride_ids": 3'
logged "03 silver" '"rejected_without_ride_id": 1'
expect 0 "04 silver status" silver_status
logged "04 silver status" '"state": "COMPLETE"'
expect 0 "04 quality capture" capture_quality
expect 0 "05 silver rerun" silver
logged "05 silver rerun" '"silver_rows": 8, "conflict_records": 7'
expect 0 "05 quality capture" capture_quality
expect 0 "05 business content unchanged" host_python tests/integration/bat12_check.py compare \
  "$LOG_DIR/04 quality capture.log" "$LOG_DIR/05 quality capture.log"

# --- K1: SIGKILL between the two commits, then recovery by rerun ---------------
expect nonzero "06 silver killed after the audit commit" silver_crash crash-run
logged "06 silver killed after the audit commit" "killing the driver before the silver.trips commit"
! grep -q "NOT REACHED" "$LOG_DIR/06 silver killed after the audit commit.log"
result $? "06 driver died before the silver.trips commit"
expect 1 "07 silver status after the crash" silver_status
logged "07 silver status after the crash" '"state": "PARTIAL"'
logged "07 silver status after the crash" '"audit": {"snapshot_id": [0-9]*, "run_id": "crash-run"'
expect 0 "08 silver rerun recovers" silver
expect 0 "08 silver status after rerun" silver_status
logged "08 silver status after rerun" '"state": "COMPLETE"'
expect 0 "08 quality capture after recovery" capture_quality
expect 0 "08 recovered business content unchanged" host_python tests/integration/bat12_check.py compare \
  "$LOG_DIR/04 quality capture.log" "$LOG_DIR/08 quality capture after recovery.log"

# --- F1: November re-staged upstream; Silver refuses until Bronze reloads it ---
host_python tests/integration/bat_silver_fixture.py build "$BAT_FIXTURE_DIR" v2 > "$LOG_DIR/fixture-v2.log"
expect 0 "09 downloader 2026-11 changed source" downloader 2026-11
logged "09 downloader 2026-11 changed source" "upstream ETag changed"
expect 1 "10 silver refuses the re-staged month" silver
logged "10 silver refuses the re-staged month" "FAILED before publishing; both Silver tables unchanged"
logged "10 silver refuses the re-staged month" "2026-11: Bronze was loaded from generation"
expect 0 "10 silver status unchanged" silver_status
expect 0 "10 quality capture after refusal" capture_quality
expect 0 "10 refused run preserves publication" host_python tests/integration/bat12_check.py compare \
  "$LOG_DIR/08 quality capture after recovery.log" "$LOG_DIR/10 quality capture after refusal.log" --same-publication
expect 0 "11 bronze 2026-11 reload" bronze 2026-11
expect 0 "11 silver after the Bronze reload" silver
logged "11 silver after the Bronze reload" '"silver_rows": 8, "conflict_records": 7'

# --- Trino reads what Spark wrote ----------------------------------------------
dc stop spark-worker spark-master > "$LOG_DIR/spark-stop.log" 2>&1
expect 0 "12 trino up" dc up -d --wait --no-deps trino
trino_json "DESCRIBE iceberg.silver.trips" > "$LOG_DIR/trino-describe.json" 2>&1
for col in started_at_local ended_at_local; do
  grep -q "\"Column\":\"$col\",\"Type\":\"timestamp(6)\"" "$LOG_DIR/trino-describe.json"
  result $? "12 Trino: $col is timestamp(6) (no time zone)"
done
for col in started_at_utc ended_at_utc silver_processed_at; do
  grep -q "\"Column\":\"$col\",\"Type\":\"timestamp(6) with time zone\"" "$LOG_DIR/trino-describe.json"
  result $? "12 Trino: $col is timestamp(6) with time zone"
done
Q="SELECT CAST(started_at_local AS varchar) AS local, to_unixtime(started_at_utc) AS epoch, started_tz_status AS s FROM iceberg.silver.trips WHERE ride_id IN ('C1', 'G1', 'A1') ORDER BY ride_id"
trino_tz UTC "$Q" > "$LOG_DIR/trino-utc.json" 2>&1
trino_tz America/New_York "$Q" > "$LOG_DIR/trino-ny.json" 2>&1
cmp -s "$LOG_DIR/trino-utc.json" "$LOG_DIR/trino-ny.json"
result $? "13 Trino: same wall clock and instant under UTC and America/New_York sessions"
host_python - "$LOG_DIR/trino-utc.json" <<'PY'
import json, sys
rows = {r["local"][:19]: (r["epoch"], r["s"]) for r in (json.loads(l) for l in open(sys.argv[1]) if l.strip())}
print(rows)
sys.exit(0 if rows == {"2026-03-08 01:30:00": (1772951400.0, "OK"),      # C1: EST, 06:30Z
                       "2026-03-08 02:30:00": (None, "NONEXISTENT"),     # G1: DST gap
                       "2026-11-01 01:30:00": (None, "AMBIGUOUS")} else 1)  # A1: DST overlap
PY
result $? "13 Trino: wall clock kept; instant only outside the DST gap/overlap"
trino_json "SELECT ride_id, source_month, source_file, row_number, conflict_fields FROM iceberg.silver.trips_conflict_audit ORDER BY 1, 2, 3, 4" > "$LOG_DIR/trino-audit.json" 2>&1
host_python - "$LOG_DIR/trino-audit.json" <<'EOF'
import json, sys
sys.path.insert(0, ".")
from tests.batch.silver_fixtures import FULL_AUDIT
rows = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
got = sorted((r["ride_id"], r["source_month"], r["source_file"], r["row_number"], r["conflict_fields"]) for r in rows)
print("audit:", got)
sys.exit(0 if got == FULL_AUDIT else 1)
EOF
result $? "14 Trino: conflict audit == expected (logical row numbers, conflict fields)"
for t in trips trips_conflict_audit; do
  trino_json "SELECT element_at(summary, 'citibike.silver-run-id') AS run FROM iceberg.silver.\"$t\$snapshots\" ORDER BY committed_at DESC LIMIT 1" > "$LOG_DIR/trino-run-$t.json" 2>&1
done
[ -s "$LOG_DIR/trino-run-trips.json" ] && cmp -s "$LOG_DIR/trino-run-trips.json" "$LOG_DIR/trino-run-trips_conflict_audit.json" \
  && ! grep -q crash-run "$LOG_DIR/trino-run-trips.json"
result $? "15 Trino: both tables' latest snapshots carry the same run id"

echo "PASS=$PASS FAIL=$FAIL logs=$LOG_DIR"
[ "$FAIL" = 0 ]
