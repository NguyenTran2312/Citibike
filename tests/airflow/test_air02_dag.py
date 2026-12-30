"""Static AIR-02 checks against real Airflow 2.10.5, without a metadata DB.

This module deliberately requires Airflow. Run it in the pinned image with the
real launcher helpers available; missing Airflow is an import error, not a skip.
"""
import copy
import socket
import sys
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from airflow.exceptions import ParamValidationError
from airflow.models import DagBag
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule


ROOT = Path(__file__).resolve().parents[2]
LAUNCHER = ROOT / "infra" / "airflow" / "launcher"
DAG_FILE = ROOT / "infra" / "airflow" / "dags" / "batch_pipeline.py"
DAG_ID = "citibike_batch_pipeline"
CHAIN = ("validate_parameters", "check_infrastructure", "download_trip_history",
         "spark_bronze", "spark_silver", "verify_silver_publication",
         "check_trino_readiness", "dbt_gold_and_quality", "pipeline_summary")
RESOURCE_TASKS = CHAIN[1:-1]
COMMANDS = {
    "dbt_gold_and_quality": "exec python3 /opt/airflow/launcher/citibike_job.py run gold-build --deadline-seconds 3600",
    "check_infrastructure":
        "exec python3 /opt/airflow/launcher/air02_tasks.py infrastructure",
    "download_trip_history":
        'exec python3 /opt/airflow/launcher/citibike_job.py run download '
        '--month "$AIR02_MONTH" --deadline-seconds 3600',
    "spark_bronze":
        'exec python3 /opt/airflow/launcher/citibike_job.py run bronze-receipt '
        '--month "$AIR02_MONTH" --deadline-seconds 3600',
    "spark_silver":
        'exec python3 /opt/airflow/launcher/citibike_job.py run silver-bound '
        '--expected-bronze-snapshot-id "$AIR02_BRONZE_ID" --deadline-seconds 7200',
    "verify_silver_publication":
        'exec python3 /opt/airflow/launcher/citibike_job.py gate '
        '--expected-bronze-snapshot-id "$AIR02_BRONZE_ID" --deadline-seconds 900',
    "check_trino_readiness":
        "exec python3 /opt/airflow/launcher/air02_trino.py",
}


class StaticDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        def forbidden(*args, **kwargs):
            raise AssertionError("DAG parsing attempted network or subprocess I/O")

        # Helpers are imported exactly as in the scheduler's launcher PYTHONPATH.
        # Real Airflow and the real helper module are required throughout.
        with patch.object(sys, "path", [str(LAUNCHER)] + sys.path), \
                patch("subprocess.Popen", side_effect=forbidden), \
                patch("socket.create_connection", side_effect=forbidden), \
                patch.object(socket.socket, "connect", side_effect=forbidden), \
                patch.object(socket.socket, "connect_ex", side_effect=forbidden):
            cls.bag = DagBag(dag_folder=str(DAG_FILE), include_examples=False, safe_mode=False)
            import air02_contracts
            import air02_tasks
        cls.contracts = air02_contracts
        cls.helpers = air02_tasks
        if cls.bag.import_errors:
            raise AssertionError("Real Airflow DAG import errors: %r" % cls.bag.import_errors)
        if set(cls.bag.dags) != {DAG_ID}:
            raise AssertionError("Unexpected DAGs: %r" % set(cls.bag.dags))
        cls.dag = cls.bag.dags[DAG_ID]

    def test_exact_graph_and_summary_leaf(self):
        self.assertEqual(set(self.dag.task_ids), set(CHAIN))
        actual = {(task.task_id, downstream)
                  for task in self.dag.tasks for downstream in task.downstream_task_ids}
        expected = set(zip(CHAIN, CHAIN[1:]))
        expected.update((producer, CHAIN[-1]) for producer in CHAIN[:-1])
        self.assertEqual(actual, expected)
        summary = self.dag.get_task("pipeline_summary")
        self.assertEqual(summary.upstream_task_ids, set(CHAIN[:-1]))
        self.assertEqual([task.task_id for task in self.dag.leaves], ["pipeline_summary"])
        self.assertEqual(summary.trigger_rule, TriggerRule.ALL_DONE)
        for task_id in CHAIN[:-1]:
            self.assertEqual(self.dag.get_task(task_id).trigger_rule, TriggerRule.ALL_SUCCESS)

    def test_manual_paused_serial_configuration(self):
        self.assertIsNone(self.dag.schedule_interval)
        self.assertFalse(self.dag.catchup)
        self.assertTrue(self.dag.is_paused_upon_creation)
        self.assertEqual(self.dag.max_active_runs, 1)
        self.assertEqual(self.dag.max_active_tasks, 1)
        self.assertEqual(self.dag.start_date.isoformat(), "2026-01-01T00:00:00+00:00")
        self.assertIsNone(self.dag.dagrun_timeout)
        for task in self.dag.tasks:
            self.assertFalse(task.depends_on_past)

    def test_required_month_param_exact_scope(self):
        param = self.dag.params.get_param("month")
        self.assertEqual(param.schema["type"], "string")
        self.assertEqual(param.schema["enum"], ["2026-%02d" % month for month in range(1, 13)])
        with self.assertRaises(ParamValidationError):
            copy.deepcopy(param).resolve()
        for month in self.contracts.MONTHS:
            with self.subTest(month=month):
                self.assertEqual(copy.deepcopy(param).resolve(month), month)
        for value in (None, False, 202601, [], "2025-12", "2026-00", "2026-13",
                      "2027-01", "2026-1", "2026-01\n", "\uff12\uff10\uff12\uff16-\uff10\uff11"):
            with self.subTest(value=value), self.assertRaises(ParamValidationError):
                copy.deepcopy(param).resolve(value)

    def test_real_callable_bindings(self):
        validate = self.dag.get_task("validate_parameters")
        summary = self.dag.get_task("pipeline_summary")
        self.assertIsInstance(validate, PythonOperator)
        self.assertIsInstance(summary, PythonOperator)
        self.assertIs(validate.python_callable, self.helpers.validate_parameters)
        self.assertIs(summary.python_callable, self.helpers.pipeline_summary)

    def test_validation_rejects_run_conf_before_runtime_side_effects(self):
        validate = self.dag.get_task("validate_parameters").python_callable
        invalid = ({}, {"month": "2027-01"}, {"month": None},
                   {"month": "2026-01", "sql": "SELECT 1"},
                   {"month": "2026-01", "endpoint": "http://untrusted"},
                   {"month": "2026-01", "allow_out_of_scope": True})
        for conf in invalid:
            run = SimpleNamespace(conf=conf, run_id="manual__test", dag_id=DAG_ID)
            with self.subTest(conf=conf), self.assertRaises(self.contracts.ContractError):
                validate(dag_run=run, dag=self.dag)
        context = self.contracts.validate_run_conf(
            {"month": "2026-01"}, DAG_ID, "manual__test")
        self.assertEqual(context, {"month": "2026-01", "dag_id": DAG_ID,
                                   "run_id": "manual__test"})

    def test_fixed_commands_and_failure_flags(self):
        for task_id in RESOURCE_TASKS:
            task = self.dag.get_task(task_id)
            with self.subTest(task_id=task_id):
                self.assertIsInstance(task, BashOperator)
                self.assertIsInstance(task, self.helpers.AttemptAwareBashOperator)
                self.assertEqual(task.bash_command, COMMANDS[task_id])
                self.assertNotIn("{{", task.bash_command)
                self.assertNotIn("{%", task.bash_command)
                self.assertIn(task.env, (None, {}))
                self.assertTrue(task.append_env)
                # Airflow normalizes None to an empty collection.
                self.assertFalse(task.skip_on_exit_code)
                self.assertTrue(task.do_xcom_push)
                self.assertEqual(task.pool, "citibike_batch")
                self.assertEqual(task.pool_slots, 1)
        for task_id in ("validate_parameters", "pipeline_summary"):
            self.assertNotEqual(self.dag.get_task(task_id).pool, "citibike_batch")

    def test_retry_and_provisional_timeout_policy(self):
        minutes = dict(zip(CHAIN, (1, 10, 95, 95, 155, 50, 5, 95, 2)))
        for task_id in CHAIN:
            task = self.dag.get_task(task_id)
            with self.subTest(task_id=task_id):
                self.assertEqual(task.execution_timeout, timedelta(minutes=minutes[task_id]))
                self.assertEqual(task.retries, {"check_infrastructure": 3,
                                               "check_trino_readiness": 2}.get(task_id, 0))
        self.assertEqual(self.dag.get_task("check_infrastructure").retry_delay, timedelta(seconds=30))
        self.assertEqual(self.dag.get_task("check_trino_readiness").retry_delay, timedelta(seconds=60))


if __name__ == "__main__":
    unittest.main()
