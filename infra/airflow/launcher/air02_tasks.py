"""AIR-02 execution wrappers and read-only operational commands.

All metadata DB, filesystem and service access happens inside runtime functions.
The scheduler supplies trusted deployment environment; DagRun config supplies
only the month validated by air02_contracts.
"""
import argparse
import io
import json
import os
import sys
import time
import uuid
from contextlib import redirect_stdout
from datetime import timezone

from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator

import air02_contracts as contracts


DAG_ID = "citibike_batch_pipeline"
EXECUTION_KEY = "air02_execution"
WRITERS = {"download_trip_history": "download", "spark_bronze": "bronze-receipt",
           "spark_silver": "silver-bound", "verify_silver_publication": "gate",
           "dbt_gold_and_quality": "gold-build"}
SERVICES = {"download_trip_history": "trip-downloader", "spark_bronze": "spark-batch",
            "spark_silver": "spark-batch-silver", "verify_silver_publication": "spark-batch-silver",
            "dbt_gold_and_quality": "dbt"}


def _require(condition, reason):
    if not condition:
        raise contracts.ContractError(reason)


def _utc(value):
    _require(value is not None and value.tzinfo is not None, "TaskInstance start_date must be aware")
    return value.astimezone(timezone.utc).isoformat()


def _identity(ti, execution_id):
    # Airflow 2.10.5 stores the executed attempt in public try_number.
    # Read it unchanged for RUNNING and SUCCESS; no state-dependent arithmetic.
    number = ti.try_number
    _require(type(number) is int and number >= 1, "missing persisted TaskInstance attempt")
    result = {"dag_id": ti.dag_id, "run_id": ti.run_id, "task_id": ti.task_id,
              "map_index": ti.map_index, "try_number": number,
              "ti_start_date": _utc(ti.start_date),
              "execution_id": contracts.validate_execution_id(execution_id)}
    _require(result["task_id"] in contracts.PRODUCER_DEPENDENCIES, "unexpected AIR-02 task")
    return result


def begin_execution(context):
    """Clear only this task's XCom and persist a new execution UUID."""
    ti = context["ti"]
    identity = _identity(ti, str(uuid.uuid4()))
    _require(identity["dag_id"] == DAG_ID, "unexpected DAG")
    ti.clear_xcom_data()
    ti.xcom_push(key=EXECUTION_KEY, value=identity)
    return identity


def _read_xcom(ti, key):
    from airflow.models.xcom import XCom
    return XCom.get_one(dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id,
                        map_index=ti.map_index, key=key, include_prior_dates=False)


def _trusted_child(task_id, result, identity):
    import citibike_job as launcher
    cfg = launcher.load_config(dict(os.environ))
    if task_id in WRITERS:
        expected_name = launcher.container_name(launcher.TaskContext(
            identity["dag_id"], identity["run_id"], task_id, identity["try_number"]))
        _require(result.get("project") == cfg.project, "launcher project mismatch")
        _require(result.get("job_id") == expected_name, "launcher job ownership mismatch")
        _require(result.get("service") == SERVICES[task_id], "launcher service mismatch")
    elif task_id == "check_infrastructure":
        _require(result["launcher"].get("project") == cfg.project, "infrastructure project mismatch")


def _current(context, task_id, cache, visiting):
    if task_id in cache:
        return cache[task_id]
    _require(task_id not in visiting, "dependency cycle")
    _require(task_id in contracts.PRODUCER_DEPENDENCIES, "unknown producer task")
    visiting.add(task_id)
    run = context["dag_run"]
    ti = run.get_task_instance(task_id=task_id, map_index=-1)
    _require(ti is not None, "missing producer TaskInstance: " + task_id)
    _require(ti.dag_id == DAG_ID and ti.dag_id == run.dag_id and ti.run_id == run.run_id
             and ti.task_id == task_id and ti.map_index == -1, "foreign TaskInstance")
    _require(ti.state == "success", "producer is not SUCCESS: " + task_id)
    record = _read_xcom(ti, EXECUTION_KEY)
    _require(type(record) is dict, "missing producer execution record")
    identity = _identity(ti, record.get("execution_id"))
    result = _read_xcom(ti, "return_value")
    dependencies = {dep: _current(context, dep, cache, visiting)
                    for dep in contracts.PRODUCER_DEPENDENCIES[task_id]}
    contracts.validate_execution_envelope(result, dict(identity, state=ti.state), record, dependencies)
    if task_id in WRITERS or task_id == "check_infrastructure":
        _trusted_child(task_id, result["result"], identity)
    if task_id in WRITERS:
        _require("admission" in result, "missing current AIR-02 admission")
    visiting.remove(task_id)
    cache[task_id] = result
    return result


def validate_dependencies(context, task_ids):
    """Read current-run TaskInstances and recursively validate current lineage."""
    cache = {}
    return {task: _current(context, task, cache, set()) for task in task_ids}


def _references(dependencies):
    return {task: contracts.result_ref(envelope) for task, envelope in dependencies.items()}


def _unchanged(context, dependencies):
    fresh = validate_dependencies(context, tuple(dependencies))
    _require(_references(fresh) == _references(dependencies), "producer changed during execution")


def _own_current(context, identity):
    current = context["dag_run"].get_task_instance(
        task_id=identity["task_id"], map_index=identity["map_index"])
    _require(current is not None and current.state in ("running", "success"),
             "current task was cleared or failed during execution")
    record = _read_xcom(current, EXECUTION_KEY)
    _require(record == identity and _identity(current, identity["execution_id"]) == identity,
             "current task execution changed")


def _envelope(identity, result, dependencies, admission=None):
    value = {"contract_version": 2, "producer": identity,
             "consumes": _references(dependencies), "result": result}
    if admission is not None:
        value["admission"] = admission
    # Validate our prospective return value without changing the TI state.
    return contracts.validate_execution_envelope(
        value, dict(identity, state="success"), identity, dependencies)


def validate_parameters(**context):
    run = context["dag_run"]
    result = contracts.validate_run_conf(run.conf, run.dag_id, run.run_id)
    identity = begin_execution(context)
    _own_current(context, identity)
    return _envelope(identity, result, {})


def pipeline_summary(**context):
    try:
        identity = begin_execution(context)
        dependencies = validate_dependencies(
            context, contracts.PRODUCER_DEPENDENCIES["pipeline_summary"])
        result = {"verdict": "PASS", "month": dependencies["validate_parameters"]["result"]["month"],
                  "tasks": {task: "success" for task in dependencies}}
        _unchanged(context, dependencies)
        _own_current(context, identity)
        return _envelope(identity, result, dependencies)
    except (contracts.ContractError, KeyError, TypeError) as exc:
        raise AirflowException("AIR-02 summary failed: " + str(exc)) from exc


def _pairs(pairs):
    value = {}
    for key, item in pairs:
        _require(key not in value, "duplicate result JSON key")
        value[key] = item
    return value


def _strict_line(line, prefix):
    _require(type(line) is str and line.startswith(prefix), "missing final child result line")
    _require("\n" not in line and "\r" not in line, "unexpected multiline child output")
    _require(len(line.encode("utf-8")) <= contracts.MAX_BYTES, "child output exceeds metadata limit")

    def nonfinite(value):
        raise contracts.ContractError("nonfinite result JSON")
    try:
        value = json.loads(line[len(prefix):], object_pairs_hook=_pairs, parse_constant=nonfinite)
    except (ValueError, RecursionError) as exc:
        raise contracts.ContractError("invalid child JSON") from exc
    _require(type(value) is dict, "child result must be an object")
    _require(len(contracts.canonical_bytes(value)) <= contracts.MAX_BYTES, "oversize child result")
    return value


def _child_result(task_id, line, identity):
    admission = None
    if task_id in WRITERS:
        raw = _strict_line(line, "CITIBIKE_RESULT ")
        transport = raw.pop("air02_admission", None)
        _require(type(transport) is dict and set(transport) == {"execution_id", "proof"},
                 "missing AIR-02 launcher admission transport")
        _require(transport["execution_id"] == identity["execution_id"],
                 "launcher admission execution mismatch")
        admission = transport["proof"]
        _require(type(admission) is dict and admission.get("stage") in (task_id, WRITERS[task_id]),
                 "launcher admission stage mismatch")
        line = "CITIBIKE_RESULT " + contracts.canonical_bytes(raw).decode("utf-8")
    result = contracts.parse_child_result(task_id, line)
    return result, admission


def _task_env(task_id, identity, dependencies):
    values = {"AIR02_EXECUTION_ID": identity["execution_id"],
              "AIR02_MONTH": dependencies["validate_parameters"]["result"]["month"]}
    if task_id in WRITERS:
        values["AIR02_RESOURCE_REQUIRED"] = "1"
    if task_id in ("spark_silver", "verify_silver_publication"):
        values["AIR02_BRONZE_ID"] = contracts.snapshot_id(
            dependencies["spark_bronze"]["result"]["bronze"]["snapshot_id"])
    if task_id == "verify_silver_publication":
        values["CITIBIKE_SILVER_RESULT"] = contracts.canonical_bytes(
            dependencies["spark_silver"]["result"]).decode("utf-8")
    if task_id in ("check_trino_readiness", "dbt_gold_and_quality"):
        values["AIR02_PUBLICATION_RESULT"] = contracts.canonical_bytes(
            dependencies["verify_silver_publication"]["result"]).decode("utf-8")
        values["AIR02_BRONZE_RECEIPT"] = contracts.canonical_bytes(
            dependencies["spark_bronze"]["result"]["bronze"]).decode("utf-8")
    if task_id == "dbt_gold_and_quality":
        values["AIR02_GOLD_INPUT"] = contracts.canonical_bytes(
            dependencies["check_trino_readiness"]["result"]).decode("utf-8")
    return values


class AttemptAwareBashOperator(BashOperator):
    """Keep BashOperator cancellation and nonzero-exit behavior unchanged."""
    def execute(self, context):
        try:
            identity = begin_execution(context)
            dependencies = validate_dependencies(
                context, contracts.PRODUCER_DEPENDENCIES[self.task_id])
            original_env = self.env
            self.env = dict(original_env or {})
            self.env.update(_task_env(self.task_id, identity, dependencies))
            try:
                line = super().execute(context)
            finally:
                self.env = original_env
            result, admission = _child_result(self.task_id, line, identity)
            if self.task_id in WRITERS or self.task_id == "check_infrastructure":
                _trusted_child(self.task_id, result, identity)
            _unchanged(context, dependencies)
            _own_current(context, identity)
            return _envelope(identity, result, dependencies, admission)
        except contracts.ContractError as exc:
            raise AirflowException("AIR-02 task contract failed: " + str(exc)) from exc


class _BoundedOutput(io.StringIO):
    def __init__(self):
        super().__init__()
        self.byte_count = 0

    def write(self, text):
        self.byte_count += len(text.encode("utf-8"))
        _require(self.byte_count <= 65536, "infrastructure diagnostics exceed 64 KiB")
        return super().write(text)


def infrastructure():
    """Read-only service, catalog/domain and resource probes."""
    import citibike_job as launcher
    import air02_resources as resources
    import air02_trino as trino

    env = {key: value for key, value in os.environ.items() if not key.startswith("AIRFLOW_CTX_")}
    cfg = launcher.load_config(env)
    month = contracts.validate_run_conf(
        {"month": env.get("AIR02_MONTH")}, DAG_ID, "infrastructure")["month"]
    captured = _BoundedOutput()
    observed, reader = launcher._air02_execution(launcher.Docker(timeout=cfg.docker_timeout))
    with redirect_stdout(captured):
        status = launcher.cmd_check_infra(
            argparse.Namespace(), env, observed, launcher.StopFlag(), fetch=reader)
    print(captured.getvalue(), end="")
    _require(status == 0, "accepted launcher infrastructure probe failed")
    lines = captured.getvalue().splitlines()
    _require(bool(lines), "missing launcher infrastructure result")
    accepted = _strict_line(lines[-1], "CITIBIKE_RESULT ")
    _require(accepted.get("project") == cfg.project, "infrastructure project mismatch")
    connection = trino.check_infrastructure(
        time.monotonic() + 120,
        client=trino.TrinoClient(env.get("AIR02_TRINO_ENDPOINT", "http://trino:8080"),
                                 env.get("AIR02_TRINO_USER", "citibike-air02")))
    _require(connection.get("verdict") == "PASS", "Trino infrastructure probe failed")
    observed = resources.observe_identity(
        launcher._air02_support("air02_launch").observation_config(cfg))
    report = resources.read_report(env.get(
        "AIR02_RESOURCE_REPORT", "/opt/airflow/air02-resource/attestation.json"))
    proof = resources.validate_report(report, observed, "check_infrastructure", month)
    result = {"verdict": "PASS", "launcher": accepted, "trino": {"verdict": "PASS"},
              "bronze_domain": {"verdict": connection["bronze_domain"]["verdict"]},
              "resource_report": {key: proof[key] for key in
                                  ("report_id", "report_sha256", "observed_at")}}
    return contracts.parse_child_result(
        "check_infrastructure", "AIR02_INFRA_RESULT " + contracts.canonical_bytes(result).decode("utf-8"))


def status(run_id):
    """Check current records only; never clear tasks or write XCom."""
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session
    _require(isinstance(run_id, str) and run_id and len(run_id) <= 250, "invalid run_id")
    with create_session() as session:
        run = session.query(DagRun).filter(
            DagRun.dag_id == DAG_ID, DagRun.run_id == run_id).one_or_none()
        _require(run is not None, "DagRun does not exist")
        envelope = validate_dependencies({"dag_run": run}, ("pipeline_summary",))["pipeline_summary"]
        # Repeat after the full traversal to detect clear/retry races.
        fresh = validate_dependencies({"dag_run": run}, ("pipeline_summary",))["pipeline_summary"]
        _require(contracts.result_ref(fresh) == contracts.result_ref(envelope), "lineage changed")
    return {"verdict": "PASS", "dag_id": DAG_ID, "run_id": run_id,
            "month": envelope["result"]["month"]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("infrastructure")
    backfill = commands.add_parser("backfill-plan")
    backfill.add_argument("--months", required=True)
    current = commands.add_parser("status")
    current.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    prefix = {"infrastructure": "AIR02_INFRA_RESULT ", "backfill-plan": "AIR02_BACKFILL_PLAN ",
              "status": "AIR02_STATUS_RESULT "}[args.command]
    try:
        if args.command == "infrastructure":
            result = infrastructure()
        elif args.command == "backfill-plan":
            months = contracts.validate_backfill_months(args.months.split(","))
            result = {"verdict": "PASS", "dag_id": DAG_ID, "months": list(months)}
        else:
            result = status(args.run_id)
        code = 0
    except Exception as exc:
        result = {"verdict": "STALE" if args.command == "status" else "FAIL", "error": str(exc)[:512]}
        code = 1
    print(prefix + json.dumps(result, separators=(",", ":"), allow_nan=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
