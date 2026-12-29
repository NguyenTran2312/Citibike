"""Fixed AIR-02 Gold build. No DagRun-controlled command, selector, path or SQL.

Caller owns the single-writer lock and physical resource admission. Consumers
wait for this task AND the final current-lineage summary; dbt tables publish
sequentially and are not a multi-table transaction.
"""
import json
import os
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "infra/airflow/launcher"))
import air02_contracts as contracts
from air02_trino import TrinoClient, check_readiness

OUTPUTS = contracts.GOLD_OUTPUTS
REQUIRED_NODES = frozenset({
    "model.citibike.station_hourly_metrics", "model.citibike.station_id_bridge_current",
    "model.citibike.gbfs_station_information_current", "snapshot.citibike.station_mapping_snapshot",
} | {"test.citibike." + name for name in (
    "station_id_bridge_current_no_ambiguous", "station_id_bridge_current_status_consistent",
    "gbfs_station_information_current_not_empty", "gbfs_station_information_current_is_newest_poll",
    "station_id_bridge_current_keeps_all_ids", "station_hourly_metrics_grain_unique",
    "station_id_bridge_current_match_rate", "station_hourly_metrics_reconciles_silver_trips",
    "station_mapping_snapshot_scd2_valid", "station_mapping_snapshot_no_overlap")} | {
    "unit_test.citibike.station_hourly_metrics.station_hourly_metrics_matches_silver_fixture",
    "unit_test.citibike.station_hourly_metrics.station_hourly_metrics_excludes_dst_ends_per_direction",
})
WARN_NODES = {"test.citibike.station_mapping_snapshot_no_overlap", "test.citibike.station_id_bridge_current_match_rate"}


def verify_artifacts(manifest, result):
    """Require the entire fixed project build and every enabled model/test/snapshot.

    Counting tests alone would accept debug, --select subsets or skipped nodes.
    Unique fresh target paths prevent reuse of older successful artifacts.
    """
    invocation = contracts.validate_execution_id(result["metadata"]["invocation_id"])
    if manifest["metadata"]["invocation_id"] != invocation:
        raise ValueError("dbt artifact invocation mismatch")
    nodes = {key: node for key, node in manifest["nodes"].items()
             if node["resource_type"] in ("model", "snapshot", "test")}
    nodes.update(manifest.get("unit_tests", {}))
    if not REQUIRED_NODES.issubset(nodes):
        raise ValueError("dbt manifest is missing required project nodes")
    results = result["results"]
    if len(results) != len(nodes) or {r["unique_id"] for r in results} != set(nodes):
        raise ValueError("dbt build omitted or duplicated nodes")
    counts = dict(models=0, snapshots=0, test_pass=0, test_warn=0)
    for row in results:
        kind, status = nodes[row["unique_id"]]["resource_type"], row["status"]
        if kind in ("test", "unit_test"):
            if status not in ("pass", "warn") or (status == "warn" and row["unique_id"] not in WARN_NODES):
                raise ValueError("dbt test did not pass or have an accepted policy warning")
            counts["test_" + status] += 1
        else:
            if status != "success":
                raise ValueError("dbt model/snapshot did not succeed")
            counts["models" if kind == "model" else "snapshots"] += 1
    if counts["models"] != 3 or counts["snapshots"] != 1:
        raise ValueError("unexpected dbt project build scope")
    return dict(invocation_id=invocation, status="PASS", **counts)


def _read(name):
    text = os.environ.get(name, "")
    if not text or len(text.encode("utf-8")) > contracts.MAX_BYTES:
        raise ValueError("missing/oversized current lineage: " + name)
    return json.loads(text)


def run():
    from models import station_mapping
    execution = contracts.validate_execution_id(os.environ.get("AIR02_EXECUTION_ID"))
    ready = _read("AIR02_GOLD_INPUT")
    # Reuse exact readiness shape validation, then reread actual Iceberg state.
    contracts._result("check_trino_readiness", ready)
    publication, bronze = _read("AIR02_PUBLICATION_RESULT"), _read("AIR02_BRONZE_RECEIPT")
    expected = {field: ready[field] for field in contracts.GOLD_INPUTS}
    client = TrinoClient(os.getenv("AIR02_TRINO_ENDPOINT", "http://trino:8080"), "citibike-air02-gold")

    def current():
        actual = check_readiness(publication, bronze, client=client, deadline=time.monotonic() + 120)
        if {field: actual[field] for field in contracts.GOLD_INPUTS} != expected:
            raise ValueError("Gold current publication differs from upstream readiness")

    current()
    # Temporary artifacts are container-local; never reuse or rewrite dev dbt targets.
    with tempfile.TemporaryDirectory(prefix="air02-gold-") as directory:
        target = Path(directory) / "target"
        status = station_mapping.main([
            "build", "--project-dir", str(ROOT / "models/dbt"),
            "--profiles-dir", str(ROOT / "infra/dbt"),
            "--target-path", str(target), "--log-path", str(Path(directory) / "logs"),
            "--no-partial-parse",
        ])
        if status != 0:
            raise ValueError("guarded dbt build failed/refused")
        build = verify_artifacts(json.loads((target / "manifest.json").read_text()),
                                 json.loads((target / "run_results.json").read_text()))
        current()
        outputs = {}
        for name in OUTPUTS:
            schema, table = name.split(".")
            rows, _ = client.query('SELECT snapshot_id FROM iceberg.' + schema + '."' + table +
                                   '$refs" WHERE name = \'main\'', time.monotonic() + 60)
            if len(rows) != 1 or len(rows[0]) != 1:
                raise ValueError("Gold output has no unique current snapshot")
            outputs[name] = contracts.snapshot_id(rows[0][0])
        current()
        return contracts.validate_gold_receipt({
            "contract_version": 1, "execution_id": execution, "inputs": expected,
            "outputs": outputs, "build": build,
            "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }, execution)


def main():
    try:
        result = run()
        print("AIR02_GOLD_RESULT " + contracts.canonical_bytes(result).decode("utf-8"))
        return 0
    except Exception as exc:
        print("AIR02_GOLD_REFUSED: " + type(exc).__name__ + ": " + str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
