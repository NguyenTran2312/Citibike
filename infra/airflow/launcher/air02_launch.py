"""AIR-02-only launcher metadata and read-only resource admission."""
import dataclasses
import copy
import os
import time


def prepare_job(job, expected_bronze_id, execution_id, support):
    contracts = support("air02_contracts")
    if job.name not in ("bronze-receipt", "silver-bound"):
        raise ValueError("AIR-02 metadata requires a bound alias")
    token = contracts.validate_execution_id(execution_id)
    extra = [("AIR02_EXECUTION_ID", token)]
    if job.name == "silver-bound":
        extra.append(("AIR02_EXPECTED_BRONZE_ID", contracts.snapshot_id(expected_bronze_id)))
    elif expected_bronze_id is not None:
        raise ValueError("Bronze does not accept an expected snapshot")
    return dataclasses.replace(job, env=job.env + tuple(extra))


def observation_config(cfg):
    """Copy the read-only observer budget; never alter lifecycle configuration."""
    seconds = min(10, cfg.docker_timeout)
    if dataclasses.is_dataclass(cfg):
        return dataclasses.replace(cfg, docker_timeout=seconds)
    result = copy.copy(cfg)
    result.docker_timeout = seconds
    return result


def resource_admission(cfg, ctx, env, month, support):
    if env.get("AIR02_RESOURCE_REQUIRED") != "1":
        raise ValueError("AIR02_RESOURCE_REQUIRED must be 0 or 1")
    contracts = support("air02_contracts")
    token = contracts.validate_execution_id(env.get("AIR02_EXECUTION_ID"))
    month = contracts.validate_run_conf(
        {"month": month if month is not None else env.get("AIR02_MONTH")},
        ctx.dag_id, ctx.run_id)["month"]
    if not cfg.log_dir or not cfg.lock_path.startswith(cfg.log_dir.rstrip("/") + "/"):
        raise ValueError("AIR-02 requires lock/intent in the persistent launcher log directory")
    path = env.get("AIR02_RESOURCE_REPORT", "/opt/airflow/air02-resource/attestation.json")
    if not os.path.isabs(path):
        raise ValueError("resource report must be a trusted absolute deployment path")
    captured, validity = {}, {}

    def guard():
        if not validity or time.monotonic() > validity["expires_monotonic"]:
            raise ValueError("resource admission expired before dispatch")
        resources = validity["resources"]
        captured["proof"] = resources.validate_report(
            validity["report"], validity["expected"], ctx.task_id, month, now=resources.utc_now())
        return True

    def admit():
        if env.get("AIR02_MONTH", month) != month:
            raise ValueError("resource admission month disagrees with the dispatched CLI month")
        resources = support("air02_resources")
        expected = resources.observe_identity(observation_config(cfg))
        if ctx.task_id in ("spark_silver", "dbt_gold_and_quality"):
            trino = support("air02_trino")
            client = trino.TrinoClient(env.get("AIR02_TRINO_ENDPOINT", "http://trino:8080"),
                                       env.get("AIR02_TRINO_USER", "citibike-air02"))
            sql = ('SELECT partition.source_month FROM iceberg.bronze."citibike_trips$partitions"'
                   if ctx.task_id == "spark_silver" else 'SELECT DISTINCT source_month FROM iceberg.silver.trips')
            rows, _ = client.query(sql, time.monotonic() + 120)
            months = {month}
            for row in rows:
                if len(row) != 1:
                    raise ValueError("unknown full Bronze month domain")
                months.add(contracts.validate_run_conf({"month": row[0]}, ctx.dag_id, ctx.run_id)["month"])
            expected["required_dataset_months"] = sorted(months)
        report = resources.read_report(path)
        origin_monotonic = time.monotonic()
        checked = resources.utc_now()
        proof = resources.validate_report(report, expected, ctx.task_id, month, now=checked)
        observations = [report["observed_at"]]
        observations += [domain["quota_observed_at"] for domain in report["domains"].values()
                         if "quota_observed_at" in domain]
        remaining = min(300 - max(0, (checked - resources.timestamp(value)).total_seconds())
                        for value in observations)
        validity.update(resources=resources, report=report, expected=expected,
                        expires_monotonic=origin_monotonic + remaining)
        captured.update(execution_id=token, proof=proof)
        return True, ["resource admission PASS report=" + proof["report_id"]]
    admit.dispatch_guard = guard
    return admit, captured
