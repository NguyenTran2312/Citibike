"""Focused AIR-02 wrappers with real Airflow classes, no DB or service access.

Run in the pinned Airflow image. Missing Airflow is an import failure, never a
skip; mocks model metadata snapshots, not replacement Airflow packages.
"""
import copy
import io
import json
import sys
import unittest
import uuid
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "infra/airflow/launcher"))
import air02_contracts as c
import air02_tasks as tasks
import citibike_job as launcher


OBSERVED = "2026-12-20T00:00:00+00:00"
RUN = "manual__one"
SILVER_RUN = "a" * 32
PROJECT = "citibike-itest"


def ti(task):
    return SimpleNamespace(
        dag_id=tasks.DAG_ID, run_id=RUN, task_id=task, map_index=-1,
        try_number=1, start_date=datetime(2026, 12, 20, tzinfo=timezone.utc),
        state="success", clear_xcom_data=Mock(), xcom_push=Mock())


def identity(task):
    obj = ti(task)
    return tasks._identity(obj, str(uuid.uuid5(uuid.NAMESPACE_DNS, task)))


def proof(task):
    return dict(report_id=str(uuid.UUID(int=1)), report_sha256="b" * 64,
                observed_at=OBSERVED, checked_at=OBSERVED, stage=task, verdict="PASS")


def result(task):
    if task == "validate_parameters":
        return dict(month="2026-01", dag_id=tasks.DAG_ID, run_id=RUN)
    if task == "check_infrastructure":
        return dict(verdict="PASS", launcher=dict(
            job="check-infra", project=PROJECT, classification="READY", launcher_exit=0,
            preflight_ok=True, problems=[], notes=[]),
            trino=dict(verdict="PASS"), bronze_domain=dict(verdict="IN_SCOPE"),
            resource_report={key: proof(task)[key] for key in
                             ("report_id", "report_sha256", "observed_at")})
    if task in tasks.WRITERS:
        ident = identity(task)
        value = dict(job=tasks.WRITERS[task], project=PROJECT,
                     job_id=launcher.container_name(launcher.TaskContext(
                         tasks.DAG_ID, RUN, task, 1)), service=tasks.SERVICES[task],
                     month="2026-01" if task in ("download_trip_history", "spark_bronze") else None,
                     launcher_exit=0, exit_code=0, classification="SUCCEEDED")
        if task == "dbt_gold_and_quality":
            value["gold"] = dict(contract_version=1, execution_id=ident["execution_id"],
                inputs={key: result("check_trino_readiness")[key] for key in c.GOLD_INPUTS},
                outputs={key: "201" for key in c.GOLD_OUTPUTS},
                build=dict(invocation_id=str(uuid.UUID(int=5)),status="PASS",models=3,snapshots=1,test_pass=16,test_warn=0),
                checked_at=OBSERVED)
        elif task == "spark_bronze":
            value["bronze"] = dict(
                receipt_version=2, job_id=value["job_id"], execution_id=ident["execution_id"],
                month="2026-01", table=c.BRONZE_TABLE, table_uuid=str(uuid.UUID(int=2)),
                ref="main", before_snapshot_id=None, snapshot_id="101", parent_snapshot_id=None,
                operation="overwrite", archive_sha256="a" * 64, staging_generation="a" * 16)
        elif task == "spark_silver":
            value["silver"] = dict(run_id=SILVER_RUN, bronze_snapshot_id="101")
        elif task == "verify_silver_publication":
            value.update(classification="GATE_PASSED", verdict="PASS",
                         expected=dict(run_id=SILVER_RUN, bronze_snapshot_id="101"),
                         status=dict(state="COMPLETE", silver=dict(
                             run_id=SILVER_RUN, bronze_snapshot_id="101", snapshot_id="102"),
                             audit=dict(run_id=SILVER_RUN, bronze_snapshot_id="101", snapshot_id="103")))
        return value
    if task == "check_trino_readiness":
        return dict(contract_version=1, verdict="PASS", expected_run_id=SILVER_RUN,
                    bronze_snapshot_id="101", silver_snapshot_id="102", audit_snapshot_id="103",
                    checked_at=OBSERVED, query_ids=["owned-query"])
    return dict(verdict="PASS", month="2026-01",
                tasks={task: "success" for task in c.PRODUCER_DEPENDENCIES["pipeline_summary"]})


def metadata():
    envelopes, records, tis = {}, {}, {}
    for task, dep_ids in c.PRODUCER_DEPENDENCIES.items():
        ident = identity(task)
        deps = {dep: envelopes[dep] for dep in dep_ids}
        admission = proof(task) if task in tasks.WRITERS else None
        envelope = tasks._envelope(ident, result(task), deps, admission)
        tis[task] = ti(task)
        records[(task, tasks.EXECUTION_KEY)] = ident
        records[(task, "return_value")] = envelope
        envelopes[task] = envelope
    run = SimpleNamespace(dag_id=tasks.DAG_ID, run_id=RUN, conf={"month": "2026-01"})
    run.get_task_instance = Mock(side_effect=lambda task_id, map_index=-1: tis.get(task_id))
    return run, tis, records, envelopes


class MetadataFixture(unittest.TestCase):
    def setUp(self):
        self.run, self.tis, self.records, self.envelopes = metadata()
        self.context = {"dag_run": self.run}
        self.xcom = patch.object(tasks, "_read_xcom",
                                 side_effect=lambda obj, key: self.records.get((obj.task_id, key)))
        self.xcom.start()
        self.config = patch.object(launcher, "load_config", return_value=SimpleNamespace(project=PROJECT))
        self.config.start()
        self.addCleanup(self.xcom.stop)
        self.addCleanup(self.config.stop)
        for task, obj in self.tis.items():
            def push(key, value, task=task):
                self.records[(task, key)] = value
            def clear(task=task):
                for stored in list(self.records):
                    if stored[0] == task:
                        del self.records[stored]
            obj.xcom_push.side_effect = push
            obj.clear_xcom_data.side_effect = clear

class MetadataTests(MetadataFixture):
    def test_real_taskinstance_success_retains_stored_attempt(self):
        from airflow import DAG
        from airflow.models.taskinstance import TaskInstance
        with DAG(tasks.DAG_ID, schedule=None,
                 start_date=datetime(2026, 1, 1, tzinfo=timezone.utc)):
            op = BashOperator(task_id="validate_parameters", bash_command="true")
        actual = TaskInstance(task=op, run_id=RUN)
        actual.try_number = 3
        actual.state = "success"
        actual.start_date = datetime(2026, 12, 20, tzinfo=timezone.utc)
        self.assertEqual(actual.try_number, 3)
        self.assertEqual(tasks._identity(actual, str(uuid.uuid4()))["try_number"], 3)

    def test_begin_execution_clears_only_own_and_uses_persisted_try(self):
        obj = self.tis["validate_parameters"]
        ident = tasks.begin_execution(dict(self.context, ti=obj))
        self.assertEqual(ident["try_number"], 1)
        self.assertEqual(c.validate_execution_id(ident["execution_id"]), ident["execution_id"])
        obj.clear_xcom_data.assert_called_once_with()
        obj.xcom_push.assert_called_once_with(key=tasks.EXECUTION_KEY, value=ident)
        for task, other in self.tis.items():
            if task != obj.task_id:
                other.clear_xcom_data.assert_not_called()

    def test_valid_recursive_current_lineage(self):
        deps = tasks.validate_dependencies(self.context, ("pipeline_summary",))
        self.assertEqual(deps["pipeline_summary"], self.envelopes["pipeline_summary"])
        self.assertEqual(self.run.get_task_instance.call_count, 9)

    def test_cleared_retry_uuid_and_old_return_cannot_pass_success(self):
        for case in ("cleared", "retry", "uuid", "start", "missing"):
            with self.subTest(case=case):
                obj = self.tis["spark_silver"]
                old = copy.copy(obj)
                record = self.records[("spark_silver", tasks.EXECUTION_KEY)]
                old_record = copy.deepcopy(record)
                if case == "cleared":
                    obj.state = None
                elif case == "retry":
                    obj.try_number += 1
                elif case == "uuid":
                    record["execution_id"] = str(uuid.uuid4())
                elif case == "start":
                    obj.start_date = datetime(2026, 12, 21, tzinfo=timezone.utc)
                else:
                    self.records[("spark_silver", tasks.EXECUTION_KEY)] = None
                with self.assertRaises(c.ContractError):
                    tasks.validate_dependencies(self.context, ("check_trino_readiness",))
                self.tis["spark_silver"] = old
                self.records[("spark_silver", tasks.EXECUTION_KEY)] = old_record

    def test_trusted_project_job_id_service_required(self):
        for field in ("project", "job_id", "service"):
            original = self.envelopes["download_trip_history"]["result"][field]
            self.envelopes["download_trip_history"]["result"][field] = "foreign"
            # Request the child itself so this tests ownership rather than an
            # already-recorded downstream digest mismatch.
            with self.subTest(field=field), self.assertRaises(c.ContractError):
                tasks.validate_dependencies(self.context, ("download_trip_history",))
            self.envelopes["download_trip_history"]["result"][field] = original

    def test_required_dependencies_are_recomputed_not_consumer_claimed(self):
        old = self.envelopes["spark_silver"]["consumes"]
        self.envelopes["spark_silver"]["consumes"] = {}
        with self.assertRaises(c.ContractError):
            tasks.validate_dependencies(self.context, ("spark_silver",))
        self.envelopes["spark_silver"]["consumes"] = old

    def test_summary_all_done_fails_any_unsuccessful_required_producer(self):
        for state in ("failed", "upstream_failed", "skipped", None):
            self.tis["spark_silver"].state = state
            context = dict(self.context, ti=self.tis["pipeline_summary"])
            with self.subTest(state=state), self.assertRaises(AirflowException):
                tasks.pipeline_summary(**context)
        self.tis["spark_silver"].state = "success"
        actual = tasks.pipeline_summary(**dict(self.context, ti=self.tis["pipeline_summary"]))
        self.assertEqual(actual["result"]["tasks"], {task: "success" for task in
                         c.PRODUCER_DEPENDENCIES["pipeline_summary"]})

    def test_gold_and_trino_clear_retry_or_failure_invalidates_summary(self):
        for task in ("dbt_gold_and_quality", "check_trino_readiness"):
            for state in ("failed", "skipped", "upstream_failed", None):
                original = self.tis[task].state
                self.tis[task].state = state
                with self.subTest(task=task,state=state), self.assertRaises(AirflowException):
                    tasks.pipeline_summary(**dict(self.context, ti=self.tis["pipeline_summary"]))
                self.tis[task].state = original
            self.tis[task].try_number += 1
            with self.assertRaises(c.ContractError):
                tasks.validate_dependencies(self.context, ("pipeline_summary",))
            self.tis[task].try_number -= 1

    def test_invalid_conf_is_rejected_before_taskinstance_access(self):
        for conf in ({}, {"month": "2026-11"}, {"month": "2026-01", "sql": "SELECT 1"}):
            run = SimpleNamespace(conf=conf, dag_id=tasks.DAG_ID, run_id=RUN)
            with self.subTest(conf=conf), self.assertRaises(c.ContractError):
                tasks.validate_parameters(dag_run=run)

    def test_valid_parameters_return_execution_envelope(self):
        value = tasks.validate_parameters(**dict(self.context, ti=self.tis["validate_parameters"]))
        self.assertEqual(value["result"], result("validate_parameters"))
        self.assertEqual(value["consumes"], {})


class BashExecutionTests(MetadataFixture):
    def operator(self, task="download_trip_history"):
        return tasks.AttemptAwareBashOperator(task_id=task, bash_command="exec true",
                                             append_env=True, skip_on_exit_code=None,
                                             do_xcom_push=True)

    def test_raw_wire_stripped_and_admission_only_on_outer_envelope(self):
        op = self.operator()
        observed = {}

        def execute(_self, context):
            observed.update(_self.env)
            raw = result(op.task_id)
            raw["air02_admission"] = dict(execution_id=_self.env["AIR02_EXECUTION_ID"],
                                         proof=proof(op.task_id))
            return "CITIBIKE_RESULT " + json.dumps(raw)
        with patch.object(BashOperator, "execute", autospec=True, side_effect=execute):
            value = op.execute(dict(self.context, ti=self.tis[op.task_id]))
        self.assertEqual(value["admission"], proof(op.task_id))
        self.assertNotIn("air02_admission", value["result"])
        self.assertEqual(observed["AIR02_MONTH"], "2026-01")
        self.assertEqual(observed["AIR02_RESOURCE_REQUIRED"], "1")
        self.assertIsNone(op.env)
        self.assertNotIn("on_kill", tasks.AttemptAwareBashOperator.__dict__)

    def test_missing_wrong_uuid_stage_or_stale_admission_rejected(self):
        for case in ("missing", "uuid", "stage", "stale"):
            op = self.operator()
            def execute(_self, context):
                raw = result(op.task_id)
                admission = proof(op.task_id)
                if case == "stage":
                    admission["stage"] = "spark_silver"
                if case == "stale":
                    admission["checked_at"] = "2026-12-20T00:05:01+00:00"
                if case != "missing":
                    raw["air02_admission"] = dict(
                        execution_id=str(uuid.UUID(int=0)) if case == "uuid" else
                        _self.env["AIR02_EXECUTION_ID"], proof=admission)
                return "CITIBIKE_RESULT " + json.dumps(raw)
            with self.subTest(case=case), patch.object(BashOperator, "execute",
                    autospec=True, side_effect=execute), self.assertRaises(AirflowException):
                op.execute(dict(self.context, ti=self.tis[op.task_id]))

    def test_nonzero_65_67_68_never_becomes_success(self):
        for code in (65, 67, 68):
            op = self.operator()
            with self.subTest(code=code), patch.object(BashOperator, "execute",
                    side_effect=AirflowException("Bash command failed with exit code %d" % code)):
                with self.assertRaises(AirflowException):
                    op.execute(dict(self.context, ti=self.tis[op.task_id]))
            self.assertIsNone(op.env)

    def test_producer_clear_during_child_invalidates_result(self):
        op = self.operator("check_infrastructure")
        def execute(_self, context):
            self.tis["validate_parameters"].state = None
            return "AIR02_INFRA_RESULT " + json.dumps(result(op.task_id))
        with patch.object(BashOperator, "execute", autospec=True, side_effect=execute):
            with self.assertRaises(AirflowException):
                op.execute(dict(self.context, ti=self.tis[op.task_id]))

    def test_own_clear_during_child_invalidates_result(self):
        op = self.operator("check_infrastructure")
        def execute(_self, context):
            self.tis[op.task_id].state = None
            return "AIR02_INFRA_RESULT " + json.dumps(result(op.task_id))
        with patch.object(BashOperator, "execute", autospec=True, side_effect=execute):
            with self.assertRaises(AirflowException):
                op.execute(dict(self.context, ti=self.tis[op.task_id]))

    def test_gate_and_trino_get_inner_json_and_exact_snapshot(self):
        deps = {task: self.envelopes[task] for task in
                c.PRODUCER_DEPENDENCIES["verify_silver_publication"]}
        env = tasks._task_env("verify_silver_publication",
                              identity("verify_silver_publication"), deps)
        self.assertEqual(env["AIR02_BRONZE_ID"], "101")
        self.assertEqual(json.loads(env["CITIBIKE_SILVER_RESULT"]), result("spark_silver"))
        deps = {task: self.envelopes[task] for task in
                c.PRODUCER_DEPENDENCIES["check_trino_readiness"]}
        env = tasks._task_env("check_trino_readiness", identity("check_trino_readiness"), deps)
        self.assertEqual(json.loads(env["AIR02_PUBLICATION_RESULT"]), result("verify_silver_publication"))
        self.assertEqual(json.loads(env["AIR02_BRONZE_RECEIPT"]), result("spark_bronze")["bronze"])

    def test_gold_receives_only_current_readiness_publication_and_receipt(self):
        deps = {task:self.envelopes[task] for task in c.PRODUCER_DEPENDENCIES["dbt_gold_and_quality"]}
        env = tasks._task_env("dbt_gold_and_quality", identity("dbt_gold_and_quality"), deps)
        self.assertEqual(env["AIR02_RESOURCE_REQUIRED"], "1")
        self.assertEqual(json.loads(env["AIR02_GOLD_INPUT"]), result("check_trino_readiness"))
        self.assertEqual(json.loads(env["AIR02_PUBLICATION_RESULT"]), result("verify_silver_publication"))
        self.assertEqual(json.loads(env["AIR02_BRONZE_RECEIPT"]), result("spark_bronze")["bronze"])

    def test_last_line_shape_and_duplicate_json_fail(self):
        for line in ("diagnostic", "CITIBIKE_RESULT {}\ntrailer",
                     'CITIBIKE_RESULT {"x":1,"x":2}', "CITIBIKE_RESULT NaN"):
            with self.subTest(line=line), self.assertRaises(c.ContractError):
                tasks._child_result("download_trip_history", line, identity("download_trip_history"))


class CliTests(unittest.TestCase):
    def test_backfill_validates_whole_list_and_never_triggers(self):
        for text, expected in (("2026-01,2026-02,2026-01", 0),
                               ("2026-01,2026-11", 1), ("2026-01,", 1)):
            with self.subTest(text=text), redirect_stdout(io.StringIO()) as captured:
                code = tasks.main(["backfill-plan", "--months", text])
            self.assertEqual(code, expected)
            value = json.loads(captured.getvalue().splitlines()[-1].split(" ", 1)[1])
            if code == 0:
                self.assertEqual(value["months"], ["2026-01", "2026-02", "2026-01"])
            else:
                self.assertNotIn("months", value)

    def test_status_failure_is_stale_nonzero(self):
        with patch.object(tasks, "status", side_effect=c.ContractError("old execution")), \
                redirect_stdout(io.StringIO()) as captured:
            self.assertEqual(tasks.main(["status", "--run-id", RUN]), 1)
        self.assertEqual(json.loads(captured.getvalue().split(" ", 1)[1])["verdict"], "STALE")

    def test_infrastructure_is_readonly_and_scrubs_only_child_context(self):
        import air02_resources as resources
        import air02_trino as trino
        accepted = result("check_infrastructure")["launcher"]
        seen = {}
        def check(args, env, docker, flag, *, fetch=None):
            self.assertTrue(callable(fetch))
            seen.update(env)
            print("diagnostic")
            print("CITIBIKE_RESULT " + json.dumps(accepted))
            return 0
        with patch.dict("os.environ", {"AIRFLOW_CTX_DAG_ID": "old",
                        "AIRFLOW_CTX_TRY_NUMBER": "1", "AIR02_MONTH": "2026-01"}, clear=True), \
                patch.object(launcher, "load_config", return_value=SimpleNamespace(
                    project=PROJECT, docker_timeout=5)), \
                patch.object(launcher, "cmd_check_infra", side_effect=check), \
                patch.object(trino, "check_infrastructure", return_value=dict(
                    verdict="PASS", bronze_domain=dict(verdict="IN_SCOPE"))), \
                patch.object(resources, "observe_identity", return_value={"project": PROJECT}), \
                patch.object(resources, "read_report", return_value={}), \
                patch.object(resources, "validate_report", return_value=proof("check_infrastructure")), \
                redirect_stdout(io.StringIO()) as captured:
            self.assertEqual(tasks.main(["infrastructure"]), 0)
            self.assertIn("AIRFLOW_CTX_DAG_ID", __import__("os").environ)
        self.assertFalse(any(key.startswith("AIRFLOW_CTX_") for key in seen))
        self.assertEqual(seen["AIR02_MONTH"], "2026-01")
        line = captured.getvalue().splitlines()[-1]
        payload = c.parse_child_result("check_infrastructure", line)
        self.assertEqual(set(payload), {"verdict", "launcher", "trino", "bronze_domain", "resource_report"})


if __name__ == "__main__":
    unittest.main()
