"""Pure AIR-02 metadata contracts: no Airflow, Spark, filesystem or network."""
import copy
import hashlib
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "infra/airflow/launcher"))
import air02_contracts as c

UUID = "12345678-1234-4234-8234-123456789abc"


def identity(task="spark_bronze", **changes):
    value = dict(dag_id="citibike_batch_pipeline", run_id="manual__one", task_id=task,
                 map_index=-1, try_number=1, ti_start_date="2026-12-20T00:00:00Z",
                 execution_id=UUID)
    value.update(changes)
    return value


def receipt(**changes):
    value = dict(receipt_version=2, job_id="owned-job", execution_id=UUID,
                 month="2026-01", table="lakehouse.bronze.citibike_trips",
                 table_uuid=UUID, ref="main", before_snapshot_id=None,
                 snapshot_id="9007199254740993", parent_snapshot_id=None,
                 operation="overwrite", archive_sha256="a" * 64,
                 staging_generation="a" * 16)
    value.update(changes)
    return value


def writer(task="spark_bronze", **changes):
    jobs = {"spark_bronze": "bronze-receipt", "spark_silver": "silver-bound",
            "download_trip_history": "download", "verify_silver_publication": "gate"}
    value = dict(job=jobs[task], job_id="owned-job", project="owned-project",
                 month=None if task in ("spark_silver", "verify_silver_publication") else "2026-01",
                 classification="SUCCEEDED", launcher_exit=0, exit_code=0)
    if task == "spark_bronze":
        value["bronze"] = receipt()
    if task == "spark_silver":
        value["silver"] = dict(run_id="abcdef123456abcdef123456abcdef12", bronze_snapshot_id="9007199254740993")
    value.update(changes)
    return value


def envelope(task="spark_bronze", result=None, deps=None):
    return dict(contract_version=2, producer=identity(task),
                consumes={k: c.result_ref(v) for k, v in (deps or {}).items()},
                result=writer(task) if result is None else result)


class PrimitiveContracts(unittest.TestCase):
    def test_scope_and_backfill_order(self):
        self.assertEqual(c.validate_run_conf({"month": "2026-10"}, "dag", "run"),
                         {"month": "2026-10", "dag_id": "dag", "run_id": "run"})
        self.assertEqual(c.validate_backfill_months(["2026-01", "2026-02", "2026-01"]),
                         ("2026-01", "2026-02", "2026-01"))

    def test_conf_fails_closed(self):
        for value in (None, {}, {"month": None}, {"month": True}, {"month": "2026-11"},
                      {"month": "２０２６-01"}, {"month": "2026-01\n"},
                      {"month": "2026-01", "job": "shell"}):
            with self.subTest(value=value), self.assertRaises(c.ContractError):
                c.validate_run_conf(value, "dag", "run")

    def test_backfill_whole_list(self):
        for value in (None, [], "", "2026-01", ["2026-01", ""], ["2026-01", "2026-11"]):
            with self.subTest(value=value), self.assertRaises(c.ContractError):
                c.validate_backfill_months(value)

    def test_snapshot_exact_signed64_and_null(self):
        self.assertEqual(c.snapshot_id(9007199254740993), "9007199254740993")
        self.assertEqual(c.snapshot_id("9223372036854775807"), "9223372036854775807")
        self.assertIsNone(c.snapshot_id(None, allow_none=True))
        for value in (None, True, 1.0, -1, "-1", "", " 1", "+1", "01", "١", 2 ** 63):
            with self.subTest(value=value), self.assertRaises(c.ContractError):
                c.snapshot_id(value)

    def test_uuid_and_strict_json(self):
        self.assertEqual(c.validate_execution_id(UUID), UUID)
        for value in (None, True, "", "bad", UUID + "\n"):
            with self.subTest(value=value), self.assertRaises(c.ContractError):
                c.validate_execution_id(value)
        self.assertEqual(c.canonical_bytes({"é": 1, "a": 2}), '{"a":2,"é":1}'.encode())
        for value in ({"a": float("nan")}, {"a": float("inf")}, {1: "numeric key"}, {"a": object()}):
            with self.assertRaises(c.ContractError):
                c.canonical_bytes(value)

    def test_digest_covers_full_envelope(self):
        value = envelope()
        ref = c.result_ref(value)
        self.assertEqual(ref, dict(producer=value["producer"],
                                  sha256=hashlib.sha256(c.canonical_bytes(value)).hexdigest()))
        changed = copy.deepcopy(value)
        changed["admission"] = {"proof": "changed"}
        self.assertNotEqual(c.result_ref(changed)["sha256"], ref["sha256"])


class ReceiptContracts(unittest.TestCase):
    def parse(self, value):
        return c.parse_bronze_receipt(["diagnostic", "AIR02_BRONZE_RECEIPT " + json.dumps(value)],
                                     "owned-job", "2026-01", UUID)

    def test_first_and_rerun_commit(self):
        self.assertEqual(self.parse(receipt())["snapshot_id"], "9007199254740993")
        self.assertEqual(self.parse(receipt(before_snapshot_id=3, parent_snapshot_id=3))["before_snapshot_id"], "3")

    def test_rejects_wrong_proof(self):
        for changes in (dict(receipt_version=True), dict(snapshot_id=None), dict(snapshot_id=-1),
                        dict(before_snapshot_id="9007199254740993"),
                        dict(parent_snapshot_id="3"), dict(operation="append"),
                        dict(ref="branch"), dict(table="other"), dict(table_uuid="bad"),
                        dict(execution_id="bad"), dict(job_id="foreign"), dict(month="2026-02"),
                        dict(archive_sha256="A" * 64), dict(staging_generation="b" * 16)):
            with self.subTest(changes=changes), self.assertRaises(c.ContractError):
                self.parse(receipt(**changes))

    def test_receipt_exactly_once_and_strict_json(self):
        line = "AIR02_BRONZE_RECEIPT " + json.dumps(receipt())
        for lines in ([], [line, line], ["AIR02_BRONZE_RECEIPT {}"],
                      [line.replace('"receipt_version": 2', '"receipt_version": 2, "receipt_version": 2')]):
            with self.subTest(lines=lines), self.assertRaises(c.ContractError):
                c.parse_bronze_receipt(lines, "owned-job", "2026-01", UUID)


class TransportContracts(unittest.TestCase):
    def test_printed_launcher_line_round_trip(self):
        result = writer()
        parsed = c.parse_child_result("spark_bronze", "CITIBIKE_RESULT " + json.dumps(result))
        payload = envelope(result=parsed)
        ti = dict(identity(), state="success")
        self.assertEqual(c.validate_execution_envelope(payload, ti, identity(), {})["result"], parsed)

    def test_last_line_must_be_exact(self):
        line = "CITIBIKE_RESULT " + json.dumps(writer())
        for text in (None, "", json.dumps(writer()), line + "\ntrailing", line + "\n", " " + line,
                     line.replace('"launcher_exit": 0', '"launcher_exit": 0, "launcher_exit": 0')):
            with self.subTest(text=text), self.assertRaises(c.ContractError):
                c.parse_child_result("spark_bronze", text)

    def test_writer_predicates(self):
        for field, value in (("launcher_exit", True), ("launcher_exit", 99), ("exit_code", False),
                             ("classification", "FAILED"), ("job", "bronze"), ("project", ""),
                             ("month", "2026-11")):
            with self.subTest(field=field), self.assertRaises(c.ContractError):
                c.parse_child_result("spark_bronze", "CITIBIKE_RESULT " + json.dumps(writer(**{field: value})))

    def test_silver_legacy_null_month(self):
        result = writer("spark_silver")
        self.assertEqual(c.parse_child_result("spark_silver", "CITIBIKE_RESULT " + json.dumps(result)), result)

    def test_gate_has_distinct_success_predicate(self):
        run = "abcdef123456abcdef123456abcdef12"
        result = writer("verify_silver_publication", classification="GATE_PASSED", verdict="PASS",
                        expected=dict(run_id=run, bronze_snapshot_id=7),
                        status=dict(state="COMPLETE",
                                    audit=dict(run_id=run, bronze_snapshot_id=7, snapshot_id=8),
                                    silver=dict(run_id=run, bronze_snapshot_id=7, snapshot_id=9)))
        self.assertEqual(c.parse_child_result("verify_silver_publication", "CITIBIKE_RESULT " + json.dumps(result)), result)
        for changes in (dict(classification="SUCCEEDED"), dict(verdict="REJECTED")):
            with self.assertRaises(c.ContractError):
                c.parse_child_result("verify_silver_publication", "CITIBIKE_RESULT " + json.dumps(dict(result, **changes)))

    def test_stale_current_identity_and_states(self):
        payload = envelope()
        for changes in (dict(try_number=2), dict(execution_id="22345678-1234-4234-8234-123456789abc"),
                        dict(ti_start_date="2026-12-20T00:00:01Z"),
                        dict(state="running"), dict(map_index=True)):
            ti = dict(identity(), state="success")
            ti.update(changes)
            with self.subTest(changes=changes), self.assertRaises(c.ContractError):
                c.validate_execution_envelope(payload, ti, identity(), {})

    def test_dependency_digest_and_keys(self):
        upstream = envelope("validate_parameters", dict(month="2026-01", dag_id="citibike_batch_pipeline", run_id="manual__one"))
        deps = {"validate_parameters": upstream}
        payload = envelope(deps=deps)
        ti = dict(identity(), state="success")
        self.assertEqual(c.validate_execution_envelope(payload, ti, identity(), deps), payload)
        for mutation in ("digest", "missing", "extra"):
            changed = copy.deepcopy(payload)
            if mutation == "digest":
                changed["consumes"]["validate_parameters"]["sha256"] = "0" * 64
            elif mutation == "missing":
                changed["consumes"] = {}
            else:
                changed["consumes"]["foreign"] = c.result_ref(upstream)
            with self.assertRaises(c.ContractError):
                c.validate_execution_envelope(changed, ti, identity(), deps)

    def test_bronze_context_binding(self):
        context = dict(month="2026-01", dag_id="citibike_batch_pipeline", run_id="manual__one",
                       job_id="owned-job", project="owned-project")
        self.assertEqual(c.validate_bronze_result(writer(), context, identity(), {}), writer())
        for changes in (dict(month="2026-02"), dict(project="foreign"), dict(job_id="foreign")):
            with self.assertRaises(c.ContractError):
                c.validate_bronze_result(writer(), dict(context, **changes), identity(), {})

    def test_oversize_bytes_rejected(self):
        value = writer(notes="é" * 9000)
        with self.assertRaises(c.ContractError):
            c.parse_child_result("spark_bronze", "CITIBIKE_RESULT " + json.dumps(value, ensure_ascii=False))

    def test_admission_uses_recorded_time(self):
        value = envelope()
        value["admission"] = dict(report_id="report-one", report_sha256="a" * 64,
                                 observed_at="2026-01-01T00:00:00Z", checked_at="2026-01-01T00:05:00Z",
                                 stage="spark_bronze", verdict="PASS")
        ti = dict(identity(), state="success")
        self.assertEqual(c.validate_execution_envelope(value, ti, identity(), {}), value)
        for checked in ("2026-01-01T00:05:01Z", "2025-12-31T23:59:54Z", "not-a-date"):
            value["admission"]["checked_at"] = checked
            with self.assertRaises(c.ContractError):
                c.validate_execution_envelope(value, ti, identity(), {})


class StageAndLineageContracts(unittest.TestCase):
    def validate(self, value, deps=None):
        task = value["producer"].get("task_id", "spark_bronze")
        return c.validate_execution_envelope(value, dict(identity(task), state="SUCCESS"),
                                             identity(task), deps or {})

    def infra(self):
        return dict(verdict="PASS", launcher=dict(classification="READY", launcher_exit=0),
                    trino=dict(verdict="PASS"), bronze_domain=dict(verdict="ABSENT_ALLOWED"),
                    resource_report=dict(report_id="report-one", report_sha256="a" * 64,
                                         observed_at="2026-01-01T00:00:00Z"))

    def gate(self):
        run = "abcdef123456abcdef123456abcdef12"
        return writer("verify_silver_publication", classification="GATE_PASSED", verdict="PASS",
                      expected=dict(run_id=run, bronze_snapshot_id="9007199254740993"),
                      status=dict(state="COMPLETE",
                                  audit=dict(run_id=run, bronze_snapshot_id="9007199254740993", snapshot_id=8),
                                  silver=dict(run_id=run, bronze_snapshot_id="9007199254740993", snapshot_id=9)))

    def trino(self):
        return dict(contract_version=1, verdict="PASS", expected_run_id="abcdef123456abcdef123456abcdef12",
                    bronze_snapshot_id="9007199254740993", silver_snapshot_id="9", audit_snapshot_id="8",
                    checked_at="2026-01-01T00:00:00Z", query_ids=["20260101_query"])

    def test_helper_prefixes_and_schemas(self):
        for task, prefix, result in (("check_infrastructure", "AIR02_INFRA_RESULT ", self.infra()),
                                     ("check_trino_readiness", "AIR02_TRINO_RESULT ", self.trino())):
            with self.subTest(task=task):
                self.assertEqual(c.parse_child_result(task, prefix + json.dumps(result)), result)
                with self.assertRaises(c.ContractError):
                    c.parse_child_result(task, "CITIBIKE_RESULT " + json.dumps(result))

    def test_infra_failures(self):
        for key, change in (("launcher", dict(classification="READY", launcher_exit=True)),
                            ("launcher", dict(classification="BLOCKED", launcher_exit=0)),
                            ("trino", dict(verdict="FAIL")),
                            ("bronze_domain", dict(verdict="UNKNOWN")),
                            ("resource_report", dict(report_id="r", report_sha256="a" * 64,
                                                     observed_at="2026-02-30T00:00:00Z"))):
            value = self.infra()
            value[key] = change
            with self.subTest(key=key), self.assertRaises(c.ContractError):
                c.parse_child_result("check_infrastructure", "AIR02_INFRA_RESULT " + json.dumps(value))

    def test_trino_failures(self):
        for key, change in (("contract_version", True), ("expected_run_id", "bad"),
                            ("query_ids", []), ("query_ids", [None]),
                            ("checked_at", "2026-01-01T00:00:00"), ("silver_snapshot_id", True)):
            value = self.trino()
            value[key] = change
            with self.subTest(key=key), self.assertRaises(c.ContractError):
                c.parse_child_result("check_trino_readiness", "AIR02_TRINO_RESULT " + json.dumps(value))

    def test_gate_marks_must_match(self):
        for table in ("audit", "silver"):
            for key, change in (("run_id", "b" * 32), ("bronze_snapshot_id", 2),
                                ("snapshot_id", None), ("snapshot_id", True)):
                value = self.gate()
                value["status"][table][key] = change
                with self.subTest(table=table, key=key), self.assertRaises(c.ContractError):
                    c.parse_child_result("verify_silver_publication", "CITIBIKE_RESULT " + json.dumps(value))

    def test_silver_binds_current_bronze_snapshot(self):
        bronze = envelope()
        deps = {"spark_bronze": bronze}
        result = writer("spark_silver")
        value = envelope("spark_silver", result, deps)
        self.assertEqual(self.validate(value, deps), value)
        result["silver"]["bronze_snapshot_id"] = "9007199254740992"
        with self.assertRaises(c.ContractError):
            self.validate(value, deps)

    def test_gate_binds_current_silver_run(self):
        deps = {"spark_bronze": envelope(), "spark_silver": envelope("spark_silver", writer("spark_silver"))}
        value = envelope("verify_silver_publication", self.gate(), deps)
        self.assertEqual(self.validate(value, deps), value)
        deps["spark_silver"]["result"]["silver"]["run_id"] = "b" * 32
        value["consumes"]["spark_silver"] = c.result_ref(deps["spark_silver"])
        with self.assertRaises(c.ContractError):
            self.validate(value, deps)

    def test_trino_binds_current_publication_marks(self):
        deps = {"spark_bronze": envelope(),
                "verify_silver_publication": envelope("verify_silver_publication", self.gate())}
        value = envelope("check_trino_readiness", self.trino(), deps)
        self.assertEqual(self.validate(value, deps), value)
        value["result"]["audit_snapshot_id"] = "9"
        with self.assertRaises(c.ContractError):
            self.validate(value, deps)

    def test_writer_month_binds_validate_lineage(self):
        validate = envelope("validate_parameters", dict(month="2026-02", dag_id="citibike_batch_pipeline", run_id="manual__one"))
        deps = {"validate_parameters": validate}
        with self.assertRaises(c.ContractError):
            self.validate(envelope(deps=deps), deps)

    def test_envelope_requires_all_identity_and_version_fields(self):
        for key in c.IDENTITY_FIELDS:
            value = envelope()
            del value["producer"][key]
            with self.subTest(key=key), self.assertRaises(c.ContractError):
                self.validate(value)
        for change in (True, 1, "2", None):
            value = envelope()
            value["contract_version"] = change
            with self.assertRaises(c.ContractError):
                self.validate(value)

    def test_foreign_dependency_and_unknown_fields(self):
        upstream = envelope("spark_silver", writer("spark_silver"))
        deps = {"spark_silver": upstream}
        value = envelope("verify_silver_publication", self.gate(), deps)
        upstream["producer"]["run_id"] = "foreign"
        value["consumes"]["spark_silver"] = c.result_ref(upstream)
        with self.assertRaises(c.ContractError):
            self.validate(value, deps)
        value = envelope()
        value["extra"] = "untrusted"
        with self.assertRaises(c.ContractError):
            self.validate(value)

    def test_dependency_reference_identity_bool_is_not_an_integer(self):
        upstream = envelope("validate_parameters", dict(month="2026-01", dag_id="citibike_batch_pipeline", run_id="manual__one"))
        deps = {"validate_parameters": upstream}
        value = envelope(deps=deps)
        value["consumes"]["validate_parameters"]["producer"]["try_number"] = True
        with self.assertRaises(c.ContractError):
            self.validate(value, deps)


class StrictPayloadContracts(unittest.TestCase):
    def test_child_rejects_uncontracted_fields(self):
        for key in ("password", "credentials", "rows", "logs", "admission"):
            value = writer()
            value[key] = "uncontracted"
            with self.subTest(key=key), self.assertRaises(c.ContractError):
                c.parse_child_result("spark_bronze", "CITIBIKE_RESULT " + json.dumps(value))

    def test_nested_payload_rejects_uncontracted_fields(self):
        value = writer("spark_silver")
        value["silver"]["rows"] = []
        with self.assertRaises(c.ContractError):
            c.parse_child_result("spark_silver", "CITIBIKE_RESULT " + json.dumps(value))

    def test_notes_are_bounded_metadata(self):
        for notes in ("full log", [None], ["line"] * 11):
            value = writer(notes=notes)
            with self.subTest(notes=notes), self.assertRaises(c.ContractError):
                c.parse_child_result("spark_bronze", "CITIBIKE_RESULT " + json.dumps(value))

    def test_summary_requires_all_successes_and_scoped_month(self):
        result = dict(verdict="PASS", month="2026-01",
                      tasks={task: "success" for task in c.PRODUCER_DEPENDENCIES["pipeline_summary"]})
        value = envelope("pipeline_summary", result)
        ti = dict(identity("pipeline_summary"), state="success")
        self.assertEqual(c.validate_execution_envelope(value, ti, identity("pipeline_summary"), {}), value)
        for change in (dict(tasks={}), dict(month="2026-11"),
                       dict(tasks=dict(result["tasks"], spark_silver="failed"))):
            changed = envelope("pipeline_summary", dict(result, **change))
            with self.assertRaises(c.ContractError):
                c.validate_execution_envelope(changed, ti, identity("pipeline_summary"), {})


if __name__ == "__main__":
    unittest.main()
