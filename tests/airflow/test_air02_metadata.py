"""AIR-02 lineage controls using real Airflow 2.10.5 SQLite metadata.

The parent harness owns the image and temporary database. These tests run no
operators, processes, scheduler or service probes. Missing Airflow is an error.
"""
import os
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import settings
from airflow.configuration import conf
from airflow.models import DagBag
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.models.xcom import XCom
from airflow.utils import db
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType
from sqlalchemy.engine import make_url


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "infra" / "airflow" / "launcher"))
import air02_contracts as contracts
import air02_tasks as tasks


STARTED = datetime(2026, 12, 20, tzinfo=timezone.utc)


def _owned_tmp_path(value, label):
    if not isinstance(value, str) or not value or not Path(value).is_absolute():
        raise AssertionError(label + " must be an absolute owned path under /tmp")
    resolved = Path(value).resolve()
    temporary_root = Path("/tmp").resolve()
    try:
        relative = resolved.relative_to(temporary_root)
    except ValueError as exc:
        raise AssertionError(label + " must resolve under /tmp") from exc
    if not relative.parts:
        raise AssertionError(label + " must name an owned child of /tmp")
    return resolved


def _assert_owned_database():
    _owned_tmp_path(os.environ.get("AIRFLOW_HOME"), "AIRFLOW_HOME")
    if not conf.getboolean("core", "unit_test_mode"):
        raise AssertionError("metadata controls require AIRFLOW__CORE__UNIT_TEST_MODE=True")
    if conf.get("core", "executor") != "SequentialExecutor":
        raise AssertionError("metadata controls require the owned SequentialExecutor environment")
    configured = make_url(conf.get("database", "sql_alchemy_conn"))
    if configured.get_backend_name() != "sqlite":
        raise AssertionError("metadata controls require an owned SQLite database")
    expected_path = _owned_tmp_path(configured.database, "SQLite database")
    engine = settings.engine
    if engine is None or engine.url.get_backend_name() != "sqlite":
        raise AssertionError("actual Airflow engine is not SQLite")
    actual_path = _owned_tmp_path(engine.url.database, "actual SQLite engine database")
    if actual_path != expected_path:
        raise AssertionError("configured and actual Airflow metadata paths differ")


class MetadataLineageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Never initialize or migrate metadata before these ownership checks.
        _assert_owned_database()
        db.initdb()
        bag = DagBag(
            dag_folder=str(ROOT / "infra" / "airflow" / "dags" / "batch_pipeline.py"),
            include_examples=False, safe_mode=False)
        if bag.import_errors:
            raise AssertionError("real AIR-02 DAG import failed: %r" % bag.import_errors)
        if set(bag.dags) != {tasks.DAG_ID}:
            raise AssertionError("unexpected DAGs: %r" % set(bag.dags))
        cls.dag = bag.dags[tasks.DAG_ID]
        with create_session() as session:
            cls.dag.sync_to_db(session=session)

    @classmethod
    def tearDownClass(cls):
        settings.Session.remove()

    def setUp(self):
        # The unique run ID owns exactly the rows cleaned up by this test.
        self.run_id = "manual__air02_metadata_%s" % uuid.uuid4().hex
        logical_date = datetime.now(timezone.utc)
        with create_session() as session:
            run = self.dag.create_dagrun(
                run_id=self.run_id, execution_date=logical_date,
                data_interval=(logical_date, logical_date),
                start_date=logical_date, state=DagRunState.RUNNING,
                run_type=DagRunType.MANUAL, external_trigger=True,
                conf={"month": "2026-01"}, session=session)
            session.flush()
            self.assertEqual(run.run_id, self.run_id)
            self.assertEqual(run.dag_id, tasks.DAG_ID)
            # create_dagrun creates actual unmapped TaskInstances via integrity
            # validation. No task execution is necessary for metadata controls.
            instances = session.query(TaskInstance).filter(
                TaskInstance.dag_id == tasks.DAG_ID,
                TaskInstance.run_id == self.run_id).all()
            self.assertEqual({ti.task_id for ti in instances}, set(self.dag.task_ids))
            for ti in instances:
                ti.state = TaskInstanceState.RUNNING
                ti.try_number = 1
                ti.start_date = STARTED
                ti.end_date = None
            session.flush()
            session.expunge(run)
            self.run = run
        self.context = {"dag_run": self.run}

    def tearDown(self):
        try:
            with create_session() as session:
                for task_id in self.dag.task_ids:
                    XCom.clear(dag_id=tasks.DAG_ID, task_id=task_id,
                               run_id=self.run_id, map_index=-1, session=session)
                session.query(TaskInstance).filter(
                    TaskInstance.dag_id == tasks.DAG_ID,
                    TaskInstance.run_id == self.run_id).delete(synchronize_session=False)
                session.query(DagRun).filter(
                    DagRun.dag_id == tasks.DAG_ID,
                    DagRun.run_id == self.run_id).delete(synchronize_session=False)
        finally:
            settings.Session.remove()

    def _ti(self, task_id):
        value = self.run.get_task_instance(task_id=task_id, map_index=-1)
        self.assertIsInstance(value, TaskInstance)
        return value

    def _set_ti(self, task_id, state, number=None, started=None):
        with create_session() as session:
            value = self.run.get_task_instance(task_id=task_id, map_index=-1, session=session)
            self.assertIsNotNone(value)
            value.state = state
            if number is not None:
                value.try_number = number
            if started is not None:
                value.start_date = started
            session.flush()

    def _xcom(self, task_id, key):
        return XCom.get_one(
            dag_id=tasks.DAG_ID, task_id=task_id, run_id=self.run_id,
            map_index=-1, key=key, include_prior_dates=False)

    def _publish_validate(self):
        ti = self._ti("validate_parameters")
        value = tasks.validate_parameters(**dict(self.context, ti=ti))
        # Airflow normally writes return_value after the callable returns.
        # Persist it explicitly here, without executing a PythonOperator.
        ti.xcom_push(key="return_value", value=value)
        self._set_ti("validate_parameters", TaskInstanceState.SUCCESS)
        return value

    def _infra_dependencies(self):
        return tasks.validate_dependencies(
            self.context, contracts.PRODUCER_DEPENDENCIES["check_infrastructure"])

    def test_validate_persists_actual_execution_and_success_attempt_one(self):
        published = self._publish_validate()
        record = self._xcom("validate_parameters", tasks.EXECUTION_KEY)
        persisted = self._xcom("validate_parameters", "return_value")
        self.assertEqual(persisted, published)
        self.assertEqual(record, published["producer"])
        self.assertEqual(record["try_number"], 1)
        self.assertEqual(contracts.validate_execution_id(record["execution_id"]),
                         record["execution_id"])
        current = self._ti("validate_parameters")
        self.assertEqual(current.state, TaskInstanceState.SUCCESS)
        self.assertEqual(current.try_number, 1)
        dependencies = self._infra_dependencies()
        self.assertEqual(dependencies["validate_parameters"], published)
        self.assertEqual(dependencies["validate_parameters"]["producer"]["try_number"], 1)

    def test_persisted_clear_state_rejects_retained_old_success_result(self):
        published = self._publish_validate()
        self._set_ti("validate_parameters", None)
        self.assertIsNone(self._ti("validate_parameters").state)
        # An old return_value still exists until the next begin_execution.
        self.assertEqual(self._xcom("validate_parameters", "return_value"), published)
        with self.assertRaises(contracts.ContractError):
            self._infra_dependencies()

    def test_retry_new_uuid_rejects_old_payload_until_new_result_published(self):
        previous = self._publish_validate()
        self._set_ti("validate_parameters", TaskInstanceState.RUNNING,
                     number=2, started=STARTED + timedelta(minutes=1))
        current = self._ti("validate_parameters")
        attempt_two = tasks.begin_execution(dict(self.context, ti=current))
        self.assertEqual(attempt_two["try_number"], 2)
        self.assertNotEqual(attempt_two["execution_id"], previous["producer"]["execution_id"])
        self.assertIsNone(self._xcom("validate_parameters", "return_value"))
        # Reintroduce the previous return value to prove a false SUCCESS row
        # cannot bypass the current execution record and persisted attempt.
        current.xcom_push(key="return_value", value=previous)
        self._set_ti("validate_parameters", TaskInstanceState.SUCCESS)
        self.assertEqual(self._xcom("validate_parameters", "return_value"), previous)
        self.assertEqual(self._xcom("validate_parameters", tasks.EXECUTION_KEY), attempt_two)
        with self.assertRaises(contracts.ContractError):
            self._infra_dependencies()

        self._set_ti("validate_parameters", TaskInstanceState.RUNNING, number=2)
        replacement = self._publish_validate()
        self.assertEqual(replacement["producer"]["try_number"], 2)
        self.assertNotEqual(replacement["producer"]["execution_id"], previous["producer"]["execution_id"])
        self.assertNotEqual(replacement["producer"]["execution_id"], attempt_two["execution_id"])
        self.assertEqual(self._infra_dependencies()["validate_parameters"], replacement)

    def test_begin_clears_only_current_task_xcom_and_keeps_upstream(self):
        upstream = self._publish_validate()
        validate_ti = self._ti("validate_parameters")
        validate_ti.xcom_push(key="upstream_marker", value={"owned": "upstream"})
        upstream_record = self._xcom("validate_parameters", tasks.EXECUTION_KEY)

        current = self._ti("check_infrastructure")
        current.xcom_push(key="return_value", value={"old": "infra-result"})
        current.xcom_push(key=tasks.EXECUTION_KEY, value={"old": "infra-execution"})
        current.xcom_push(key="own_marker", value={"old": "infra-marker"})
        identity = tasks.begin_execution(dict(self.context, ti=current))
        self.assertEqual(self._xcom("check_infrastructure", tasks.EXECUTION_KEY), identity)
        self.assertIsNone(self._xcom("check_infrastructure", "return_value"))
        self.assertIsNone(self._xcom("check_infrastructure", "own_marker"))
        self.assertEqual(self._xcom("validate_parameters", "return_value"), upstream)
        self.assertEqual(self._xcom("validate_parameters", tasks.EXECUTION_KEY), upstream_record)
        self.assertEqual(self._xcom("validate_parameters", "upstream_marker"), {"owned": "upstream"})
        self.assertEqual(self._infra_dependencies()["validate_parameters"], upstream)

    def test_own_current_detects_persisted_clear_during_execution(self):
        current = self._ti("validate_parameters")
        identity = tasks.begin_execution(dict(self.context, ti=current))
        tasks._own_current(self.context, identity)
        self._set_ti("validate_parameters", None)
        # UUID and timestamps are unchanged; the fresh metadata state alone
        # must prevent this execution from returning a successful envelope.
        self.assertEqual(self._xcom("validate_parameters", tasks.EXECUTION_KEY), identity)
        with self.assertRaises(contracts.ContractError):
            tasks._own_current(self.context, identity)


if __name__ == "__main__":
    unittest.main()
