"""AIR-02 pure metadata contracts (stdlib only; Python 3.8 compatible).

These validators establish transport and lineage integrity. They do not establish
that a job ran, a snapshot exists, or a resource report describes the live host.
Callers must supply freshly read TaskInstance state and validated dependencies.
"""
import datetime as dt
import hashlib
import json
import re
import uuid

MAX_BYTES = 16384
MONTHS = tuple("2026-%02d" % month for month in range(1, 11))
BRONZE_TABLE = "lakehouse.bronze.citibike_trips"
IDENTITY_FIELDS = ("dag_id", "run_id", "task_id", "map_index", "try_number",
                   "ti_start_date", "execution_id")
PRODUCER_DEPENDENCIES = {
    "validate_parameters": (),
    "check_infrastructure": ("validate_parameters",),
    "download_trip_history": ("validate_parameters", "check_infrastructure"),
    "spark_bronze": ("validate_parameters", "download_trip_history"),
    "spark_silver": ("validate_parameters", "spark_bronze"),
    "verify_silver_publication": ("validate_parameters", "spark_bronze", "spark_silver"),
    "check_trino_readiness": ("validate_parameters", "spark_bronze", "verify_silver_publication"),
    "dbt_gold_and_quality": ("validate_parameters", "spark_bronze", "verify_silver_publication", "check_trino_readiness"),
    "pipeline_summary": ("validate_parameters", "check_infrastructure", "download_trip_history",
                         "spark_bronze", "spark_silver", "verify_silver_publication",
                         "check_trino_readiness", "dbt_gold_and_quality"),
}
_HEX64 = re.compile(r"\A[0-9a-f]{64}\Z")
_HEX16 = re.compile(r"\A[0-9a-f]{16}\Z")
_SILVER_RUN = re.compile(r"\A[0-9a-f]{32}\Z")
_UTC = re.compile(r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)\Z")


class ContractError(ValueError):
    """Missing, malformed, unsuccessful or stale contract metadata."""


def _require(condition, message):
    if not condition:
        raise ContractError(message)


def _dict(value, label):
    _require(type(value) is dict, label + " must be an object")
    return value


def _text(value, label):
    _require(isinstance(value, str) and bool(value) and value == value.strip()
             and not any(ord(char) < 32 for char in value), label + " must be nonempty text")
    return value


def _zero(value, label):
    _require(type(value) is int and value == 0, label + " must be integer zero")


def _month(value):
    _require(type(value) is str and value in MONTHS, "month must be in 2026-01..2026-10")
    return value


def _time(value, label):
    _require(isinstance(value, str) and _UTC.fullmatch(value) is not None,
             label + " must be UTC ISO8601 text")
    try:
        return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ContractError(label + " is not a valid timestamp") from exc


def validate_run_conf(conf, dag_id, run_id):
    _dict(conf, "run conf")
    _require(set(conf) == {"month"}, "run conf must contain only month")
    return {"month": _month(conf["month"]), "dag_id": _text(dag_id, "dag_id"),
            "run_id": _text(run_id, "run_id")}


def validate_backfill_months(months):
    _require(type(months) in (list, tuple) and len(months) > 0,
             "backfill months must be a nonempty list or tuple")
    return tuple(_month(month) for month in months)


def snapshot_id(value, allow_none=False):
    if value is None and allow_none:
        return None
    _require(type(value) is int or (type(value) is str and
             re.fullmatch(r"(?:0|[1-9][0-9]*)", value) is not None),
             "snapshot ID must be an unsigned decimal integer")
    try:
        number = int(value)
    except (ValueError, TypeError) as exc:
        raise ContractError("invalid snapshot ID") from exc
    _require(0 <= number <= 9223372036854775807, "snapshot ID outside signed 64-bit range")
    return str(number)


def validate_execution_id(value):
    _require(type(value) is str, "execution ID must be UUID text")
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError) as exc:
        raise ContractError("invalid execution UUID") from exc
    _require(str(parsed) == value, "UUID must use canonical lowercase hyphenated form")
    return value


def _json_types(value):
    if type(value) is dict:
        _require(all(type(key) is str for key in value), "JSON object keys must be strings")
        for child in value.values():
            _json_types(child)
    elif type(value) in (list, tuple):
        _require(type(value) is list, "JSON arrays must be lists")
        for child in value:
            _json_types(child)
    else:
        _require(value is None or type(value) in (str, int, float, bool),
                 "metadata must contain only JSON values")


def canonical_bytes(value):
    try:
        _json_types(value)
        return json.dumps(value, sort_keys=True, separators=(",", ":"),
                          ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise ContractError("metadata is not strict UTF-8 JSON") from exc


def _bounded(value):
    _require(len(canonical_bytes(value)) <= MAX_BYTES, "metadata exceeds 16384 UTF-8 bytes")


def result_ref(envelope):
    _dict(envelope, "envelope")
    _dict(envelope.get("producer"), "producer")
    # Digest the entire envelope, including consumes and historical admission.
    return {"producer": dict(envelope["producer"]),
            "sha256": hashlib.sha256(canonical_bytes(envelope)).hexdigest()}


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def _load_line(text, prefix):
    _require(type(text) is str and text.startswith(prefix), "missing expected result prefix")
    _require("\n" not in text and "\r" not in text, "result must be exactly one stdout line")
    try:
        _require(len(text.encode("utf-8")) <= MAX_BYTES, "printed result exceeds 16384 bytes")
        value = json.loads(text[len(prefix):], object_pairs_hook=_pairs,
                           parse_constant=lambda value: (_ for _ in ()).throw(ContractError("nonfinite JSON")))
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise ContractError("invalid result JSON") from exc
    _dict(value, "result")
    _bounded(value)
    return value


def _receipt(value, expected_job_id, expected_month, expected_execution_id):
    _dict(value, "Bronze receipt")
    fields = {"receipt_version", "job_id", "execution_id", "month", "table", "table_uuid",
              "ref", "before_snapshot_id", "snapshot_id", "parent_snapshot_id", "operation",
              "archive_sha256", "staging_generation"}
    _require(set(value) == fields, "Bronze receipt has missing or unexpected fields")
    _require(type(value["receipt_version"]) is int and value["receipt_version"] == 2,
             "receipt_version must be 2")
    _require(_text(value["job_id"], "receipt job_id") == _text(expected_job_id, "expected job_id"),
             "receipt job_id mismatch")
    _require(_month(value["month"]) == _month(expected_month), "receipt month mismatch")
    _require(validate_execution_id(value["execution_id"]) == validate_execution_id(expected_execution_id),
             "receipt execution mismatch")
    _require(value["table"] == BRONZE_TABLE, "wrong Bronze table")
    validate_execution_id(value["table_uuid"])
    _require(value["ref"] == "main" and value["operation"] == "overwrite",
             "receipt must prove an overwrite on main")
    before = snapshot_id(value["before_snapshot_id"], allow_none=True)
    after = snapshot_id(value["snapshot_id"])
    parent = snapshot_id(value["parent_snapshot_id"], allow_none=True)
    _require(after != before and parent == before, "receipt does not prove B0 -> B1 parent edge")
    _require(type(value["archive_sha256"]) is str and _HEX64.fullmatch(value["archive_sha256"]),
             "invalid archive SHA256")
    _require(type(value["staging_generation"]) is str and _HEX16.fullmatch(value["staging_generation"]),
             "invalid staging generation")
    _require(value["archive_sha256"].startswith(value["staging_generation"]),
             "generation must match archive SHA256 prefix")
    result = dict(value, before_snapshot_id=before, snapshot_id=after, parent_snapshot_id=parent)
    _bounded(result)
    return result


def parse_bronze_receipt(lines, expected_job_id, expected_month, expected_execution_id):
    _require(not isinstance(lines, (str, bytes)), "receipt lines must be an iterable of lines")
    try:
        found = [line for line in lines if isinstance(line, str) and line.startswith("AIR02_BRONZE_RECEIPT")]
    except TypeError as exc:
        raise ContractError("invalid receipt lines") from exc
    _require(len(found) == 1, "expected exactly one Bronze receipt")
    value = _load_line(found[0], "AIR02_BRONZE_RECEIPT ")
    return _receipt(value, expected_job_id, expected_month, expected_execution_id)


def _silver_run(value):
    _require(type(value) is str and _SILVER_RUN.fullmatch(value), "invalid Silver run ID")
    return value


def _keys(value, required, optional=()):
    _require(set(required).issubset(value) and set(value).issubset(set(required) | set(optional)),
             "missing or unexpected payload fields")


def _notes(value):
    _require(type(value) is list and len(value) <= 10, "notes must be at most ten metadata strings")
    for note in value:
        _text(note, "note")


def _writer(producer, value):
    common = {"job", "job_id", "project", "month", "exit_code", "launcher_exit", "classification"}
    optional = {"service", "started_at", "ended_at", "notes"}
    specific = {"download_trip_history": set(), "spark_bronze": {"bronze"},
                "spark_silver": {"silver"},
                "verify_silver_publication": {"expected", "status", "verdict", "reason"},
                "dbt_gold_and_quality": {"gold"}}[producer]
    # reason is present in the accepted launcher gate, but is diagnostic only.
    required_specific = specific - {"reason"}
    _keys(value, common | required_specific, optional | (specific - required_specific))
    if "notes" in value:
        _notes(value["notes"])
    if "reason" in value:
        _text(value["reason"], "reason")
    for field in ("started_at", "ended_at"):
        if field in value:
            _time(value[field], field)
    if "service" in value:
        service = {"download_trip_history": "trip-downloader", "spark_bronze": "spark-batch",
                   "spark_silver": "spark-batch-silver",
                   "verify_silver_publication": "spark-batch-silver", "dbt_gold_and_quality": "dbt"}[producer]
        _require(value["service"] == service, "wrong launcher service")
    job = {"download_trip_history": "download", "spark_bronze": "bronze-receipt",
           "spark_silver": "silver-bound", "verify_silver_publication": "gate",
           "dbt_gold_and_quality": "gold-build"}[producer]
    _require(value.get("job") == job, "unexpected launcher job")
    _text(value.get("job_id"), "job_id")
    _text(value.get("project"), "project")
    _zero(value.get("launcher_exit"), "launcher_exit")
    _zero(value.get("exit_code"), "exit_code")
    if producer == "verify_silver_publication":
        _require(value.get("classification") == "GATE_PASSED" and value.get("verdict") == "PASS",
                 "publication gate did not pass")
    else:
        _require(value.get("classification") == "SUCCEEDED", "launcher job did not succeed")
    if producer in ("download_trip_history", "spark_bronze"):
        _month(value.get("month"))
    else:
        _require("month" in value and value["month"] is None, "legacy Silver/gate month must be null")
    if producer == "dbt_gold_and_quality":
        validate_gold_receipt(value.get("gold"))
    elif producer == "spark_bronze":
        receipt = _dict(value.get("bronze"), "Bronze receipt")
        _receipt(receipt, value["job_id"], value["month"], receipt.get("execution_id"))
    elif producer == "spark_silver":
        silver = _dict(value.get("silver"), "Silver marks")
        _keys(silver, {"run_id", "bronze_snapshot_id"})
        _silver_run(silver.get("run_id"))
        snapshot_id(silver.get("bronze_snapshot_id"))
    elif producer == "verify_silver_publication":
        expected = _dict(value.get("expected"), "gate expected")
        _keys(expected, {"run_id", "bronze_snapshot_id"})
        run_id = _silver_run(expected.get("run_id"))
        bronze = snapshot_id(expected.get("bronze_snapshot_id"))
        status = _dict(value.get("status"), "publication status")
        _keys(status, {"state", "audit", "silver"})
        _require(status.get("state") == "COMPLETE", "publication is not COMPLETE")
        for table in ("audit", "silver"):
            mark = _dict(status.get(table), "publication " + table)
            _keys(mark, {"run_id", "bronze_snapshot_id", "snapshot_id"})
            _require(mark.get("run_id") == run_id, "publication run mismatch")
            _require(snapshot_id(mark.get("bronze_snapshot_id")) == bronze,
                     "publication Bronze mismatch")
            snapshot_id(mark.get("snapshot_id"))


def _result(producer, value):
    _require(producer in PRODUCER_DEPENDENCIES, "unknown producer task")
    _dict(value, "stage result")
    _bounded(value)
    if producer in ("download_trip_history", "spark_bronze", "spark_silver", "verify_silver_publication", "dbt_gold_and_quality"):
        _writer(producer, value)
    elif producer == "validate_parameters":
        _require(set(value) == {"month", "dag_id", "run_id"}, "invalid Validate payload")
        validate_run_conf({"month": value["month"]}, value["dag_id"], value["run_id"])
    elif producer == "check_infrastructure":
        _keys(value, {"verdict", "launcher", "trino", "bronze_domain", "resource_report"})
        _require(value.get("verdict") == "PASS", "infrastructure did not pass")
        launcher = _dict(value.get("launcher"), "infrastructure launcher")
        _keys(launcher, {"classification", "launcher_exit"},
              {"job", "project", "problems", "preflight_ok", "notes"})
        if "job" in launcher:
            _require(launcher["job"] == "check-infra", "wrong infrastructure launcher job")
        if "project" in launcher:
            _text(launcher["project"], "project")
        if "problems" in launcher:
            _require(launcher["problems"] == [], "infrastructure has unresolved problems")
        if "preflight_ok" in launcher:
            _require(launcher["preflight_ok"] is True, "infrastructure preflight failed")
        if "notes" in launcher:
            _notes(launcher["notes"])
        _keys(_dict(value.get("trino"), "Trino connectivity"), {"verdict"})
        _keys(_dict(value.get("bronze_domain"), "Bronze domain"), {"verdict"})
        _require(launcher.get("classification") == "READY", "launcher is not READY")
        _zero(launcher.get("launcher_exit"), "launcher_exit")
        _require(_dict(value.get("trino"), "Trino connectivity").get("verdict") == "PASS",
                 "Trino connectivity did not pass")
        _require(_dict(value.get("bronze_domain"), "Bronze domain").get("verdict")
                 in ("ABSENT_ALLOWED", "IN_SCOPE"), "Bronze domain is invalid")
        report = _dict(value.get("resource_report"), "resource report")
        _keys(report, {"report_id", "report_sha256", "observed_at"})
        _report(report)
    elif producer == "check_trino_readiness":
        _keys(value, {"contract_version", "verdict", "expected_run_id", "bronze_snapshot_id",
                      "silver_snapshot_id", "audit_snapshot_id", "checked_at", "query_ids"})
        _require(type(value.get("contract_version")) is int and value["contract_version"] == 1,
                 "invalid Trino contract version")
        _require(value.get("verdict") == "PASS", "Trino readiness did not pass")
        _silver_run(value.get("expected_run_id"))
        for field in ("bronze_snapshot_id", "silver_snapshot_id", "audit_snapshot_id"):
            snapshot_id(value.get(field))
        _time(value.get("checked_at"), "checked_at")
        queries = value.get("query_ids")
        _require(type(queries) is list and bool(queries), "query_ids must be a nonempty list")
        for query in queries:
            _text(query, "query ID")
    else:
        _keys(value, {"verdict", "month", "tasks"})
        _month(value["month"])
        states = _dict(value["tasks"], "summary task states")
        _require(set(states) == set(PRODUCER_DEPENDENCIES["pipeline_summary"]),
                 "summary requires all eight producer task states")
        _require(all(state == "success" for state in states.values()),
                 "summary contains an unsuccessful task")
        _require(value.get("verdict") == "PASS", "summary did not pass")
    return value


def parse_child_result(producer, last_line):
    _require(producer in PRODUCER_DEPENDENCIES and producer not in ("validate_parameters", "pipeline_summary"),
             "producer has no child result")
    prefix = {"check_infrastructure": "AIR02_INFRA_RESULT ",
              "check_trino_readiness": "AIR02_TRINO_RESULT "}.get(producer, "CITIBIKE_RESULT ")
    return _result(producer, _load_line(last_line, prefix))


def _report(value):
    _text(value.get("report_id"), "report_id")
    digest = value.get("report_sha256")
    _require(type(digest) is str and _HEX64.fullmatch(digest), "invalid report SHA256")
    _time(value.get("observed_at"), "observed_at")


def _identity(value):
    _dict(value, "execution identity")
    _require(set(value) == set(IDENTITY_FIELDS), "execution identity fields mismatch")
    for field in ("dag_id", "run_id", "task_id"):
        _text(value[field], field)
    _require(value["task_id"] in PRODUCER_DEPENDENCIES, "unknown task_id")
    _require(type(value["map_index"]) is int and value["map_index"] >= -1, "invalid map_index")
    _require(type(value["try_number"]) is int and value["try_number"] >= 1, "invalid try_number")
    _time(value["ti_start_date"], "ti_start_date")
    validate_execution_id(value["execution_id"])
    return value


def validate_bronze_result(result, context, current_execution, dependency_refs):
    _result("spark_bronze", result)
    _dict(context, "context")
    execution = _identity(current_execution)
    _require(execution["task_id"] == "spark_bronze", "wrong Bronze task")
    _require(result["month"] == _month(context.get("month")), "Bronze context month mismatch")
    for field in ("dag_id", "run_id"):
        _require(execution[field] == context.get(field), "Bronze context identity mismatch")
    for field in ("job_id", "project"):
        if field in context:
            _require(result[field] == _text(context[field], field), "Bronze " + field + " mismatch")
    _dict(dependency_refs, "dependency refs")
    _receipt(result["bronze"], result["job_id"], result["month"], execution["execution_id"])
    return result


def _lineage(producer, result, dependencies, identity):
    if producer == "dbt_gold_and_quality":
        marks = result["gold"]
        _require(marks["execution_id"] == identity["execution_id"], "Gold execution mismatch")
        ready = dependencies["check_trino_readiness"]["result"]
        for field, value in marks["inputs"].items():
            _require(value == ready[field], "Gold input differs from current Trino readiness: " + field)
    validate = dependencies.get("validate_parameters")
    if validate is not None:
        context = validate["result"]
        _require(context["dag_id"] == identity["dag_id"] and context["run_id"] == identity["run_id"],
                 "Validate belongs to another run")
        if producer in ("download_trip_history", "spark_bronze", "pipeline_summary"):
            _require(result["month"] == context["month"], "writer month differs from Validate")
    if producer == "validate_parameters":
        _require(result["dag_id"] == identity["dag_id"] and result["run_id"] == identity["run_id"],
                 "Validate identity mismatch")
    if producer == "spark_bronze":
        _receipt(result["bronze"], result["job_id"], result["month"], identity["execution_id"])
    bronze = dependencies.get("spark_bronze")
    gate = dependencies.get("verify_silver_publication")
    silver = dependencies.get("spark_silver")
    if bronze is not None:
        expected_bronze = snapshot_id(bronze["result"]["bronze"]["snapshot_id"])
        if producer == "spark_silver":
            _require(snapshot_id(result["silver"]["bronze_snapshot_id"]) == expected_bronze,
                     "Silver consumed another Bronze")
        elif producer == "verify_silver_publication":
            _require(snapshot_id(result["expected"]["bronze_snapshot_id"]) == expected_bronze,
                     "gate consumed another Bronze")
        elif producer == "check_trino_readiness":
            _require(snapshot_id(result["bronze_snapshot_id"]) == expected_bronze,
                     "Trino consumed another Bronze")
    if producer == "verify_silver_publication" and silver is not None:
        expected = result["expected"]
        marks = silver["result"]["silver"]
        _require(expected["run_id"] == marks["run_id"] and
                 snapshot_id(expected["bronze_snapshot_id"]) == snapshot_id(marks["bronze_snapshot_id"]),
                 "gate does not match current Silver")
    if producer == "check_trino_readiness" and gate is not None:
        publication = gate["result"]
        _require(result["expected_run_id"] == publication["expected"]["run_id"], "Trino run mismatch")
        for table in ("silver", "audit"):
            _require(snapshot_id(result[table + "_snapshot_id"]) ==
                     snapshot_id(publication["status"][table]["snapshot_id"]), "Trino snapshot mismatch")


def validate_execution_envelope(payload, current_ti, execution_record, dependencies):
    _dict(payload, "execution envelope")
    _bounded(payload)
    _require(set(payload) in ({"contract_version", "producer", "consumes", "result"},
                             {"contract_version", "producer", "consumes", "result", "admission"}),
             "unexpected execution envelope fields")
    _require(type(payload["contract_version"]) is int and payload["contract_version"] == 2,
             "execution contract_version must be 2")
    producer = _identity(payload["producer"])
    record = _identity(execution_record)
    _dict(current_ti, "current TaskInstance")
    _require(current_ti.get("state") in ("success", "SUCCESS"), "producer TaskInstance is not SUCCESS")
    ti_identity = {field: current_ti.get(field) for field in IDENTITY_FIELDS}
    _identity(ti_identity)
    _require(producer == record == ti_identity, "stale or foreign execution identity")
    _dict(dependencies, "dependencies")
    consumes = _dict(payload["consumes"], "consumes")
    _require(set(consumes) == set(dependencies), "dependency keys mismatch")
    for task, dependency in dependencies.items():
        _dict(dependency, "dependency")
        upstream = _identity(dependency.get("producer"))
        _require(upstream["task_id"] == task and upstream["dag_id"] == producer["dag_id"]
                 and upstream["run_id"] == producer["run_id"], "foreign dependency")
        reference = _dict(consumes[task], "dependency reference")
        _require(set(reference) == {"producer", "sha256"}, "invalid dependency reference fields")
        _identity(reference["producer"])
        _require(type(reference["sha256"]) is str and _HEX64.fullmatch(reference["sha256"]),
                 "invalid dependency reference SHA256")
        _require(reference == result_ref(dependency), "stale dependency reference")
    task = producer["task_id"]
    result = _result(task, payload["result"])
    if "admission" in payload:
        proof = _dict(payload["admission"], "admission")
        _require(set(proof) == {"report_id", "report_sha256", "observed_at", "checked_at", "stage", "verdict"},
                 "invalid admission fields")
        _report(proof)
        _require(proof["verdict"] == "PASS", "resource admission did not pass")
        _text(proof["stage"], "admission stage")
        aliases = {"download_trip_history": "download", "spark_bronze": "bronze-receipt",
                   "spark_silver": "silver-bound", "dbt_gold_and_quality": "gold-build"}
        _require(proof["stage"] in (task, aliases.get(task)), "wrong resource admission stage")
        elapsed = (_time(proof["checked_at"], "checked_at") -
                   _time(proof["observed_at"], "observed_at")).total_seconds()
        _require(-5 <= elapsed <= 300, "resource report was not fresh at recorded admission")
    _lineage(task, result, dependencies, producer)
    return payload


GOLD_OUTPUTS = ("gold.station_hourly_metrics", "gold.station_id_bridge_current",
                "gold.gbfs_station_information_current", "gold.station_mapping_snapshot")
GOLD_INPUTS = ("expected_run_id", "bronze_snapshot_id", "silver_snapshot_id", "audit_snapshot_id")


def validate_gold_receipt(value, execution_id=None):
    _keys(_dict(value, "Gold receipt"), {"contract_version", "execution_id", "inputs", "outputs", "build", "checked_at"})
    _require(type(value["contract_version"]) is int and value["contract_version"] == 1, "invalid Gold version")
    validate_execution_id(value["execution_id"])
    if execution_id is not None:
        _require(value["execution_id"] == execution_id, "Gold execution mismatch")
    inputs = _dict(value["inputs"], "Gold inputs")
    _keys(inputs, set(GOLD_INPUTS))
    _silver_run(inputs["expected_run_id"])
    for field in GOLD_INPUTS[1:]:
        snapshot_id(inputs[field])
    outputs = _dict(value["outputs"], "Gold outputs")
    _keys(outputs, set(GOLD_OUTPUTS))
    for sid in outputs.values():
        snapshot_id(sid)
    build = _dict(value["build"], "dbt build")
    _keys(build, {"invocation_id", "status", "models", "snapshots", "test_pass", "test_warn"})
    validate_execution_id(build["invocation_id"])
    _require(build["status"] == "PASS", "dbt build failed")
    for field in ("models", "snapshots", "test_pass", "test_warn"):
        _require(type(build[field]) is int and build[field] >= 0, "invalid dbt count")
    _require(build["models"] == 3 and build["snapshots"] == 1 and
             build["test_pass"] + build["test_warn"] >= 10, "incomplete dbt build/test coverage")
    _time(value["checked_at"], "Gold checked_at")
    _bounded(value)
    return value


def parse_gold_receipt(lines, execution_id):
    found = [line for line in lines if line.startswith("AIR02_GOLD_RESULT ")]
    _require(len(found) == 1, "exactly one Gold result required")
    return validate_gold_receipt(_load_line(found[0], "AIR02_GOLD_RESULT "), execution_id)
