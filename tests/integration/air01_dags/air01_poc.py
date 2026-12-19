"""AIR-01 proof-of-concept DAGs (isolated -itest project only; mounted by air01.compose.yml).

Not the production Batch DAG (AIR-02). Every task launches through
infra/airflow/launcher/citibike_job.py with the same operator settings AIR-02 will use:
  * bash_command is a constant: values reach the launcher as environment variables, never as
    shell text; `exec` makes the launcher the process Airflow signals on kill;
  * skip_on_exit_code=None: every non-zero exit fails the task (BashOperator skips on 99 by default);
  * the summary task fails the run when any upstream task did not succeed.
"""
import importlib.util
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.state import TaskInstanceState
from airflow.utils.trigger_rule import TriggerRule

LAUNCHER = "/opt/airflow/launcher/citibike_job.py"
MONTH_PATTERN = r"^[0-9]{4}-(0[1-9]|1[0-2])$"
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
COMMON = dict(schedule=None, start_date=START, catchup=False, max_active_runs=1, max_active_tasks=1,
              tags=["air01"], default_args={"owner": "citibike", "retries": 0})


def launch(task_id, args, env=None, **kwargs):
    return BashOperator(task_id=task_id, bash_command=f"exec python3 {LAUNCHER} {args}",
                        env=env or {}, append_env=True, skip_on_exit_code=None, **kwargs)


def _launcher():
    spec = importlib.util.spec_from_file_location("citibike_job", LAUNCHER)
    module = importlib.util.module_from_spec(spec)
    import sys
    sys.modules["citibike_job"] = module
    spec.loader.exec_module(module)
    return module


def validate_parameters(params, **_):
    month = _launcher().validate_month(params.get("month"))
    print(f"month {month} accepted; Downloader and Bronze get TRIP_START_MONTH=TRIP_END_MONTH={month}; "
          f"Silver rebuilds the whole table from the current Bronze snapshot")


def pipeline_summary(dag_run, ti, **_):
    upstream = [t for t in dag_run.get_task_instances() if t.task_id != ti.task_id]
    for t in sorted(upstream, key=lambda t: t.start_date or START):
        print(f"{t.task_id}: {t.state} (try {t.try_number})")
    failed = [t.task_id for t in upstream if t.state != TaskInstanceState.SUCCESS]
    if failed:
        raise AirflowException(f"pipeline not successful; tasks not succeeded: {failed}")
    print("gate result:", ti.xcom_pull(task_ids="verify_silver_publication"))


# air01_probe_peer is the same probe under another DAG id: max_active_* do not serialize two
# DAGs, so E19 (review F3) shows the launcher itself keeps them from running two jobs at once.
for probe_dag in ("air01_probe", "air01_probe_peer"):
    with DAG(probe_dag, params={
            "scenario": Param("exit0", enum=["exit0", "exit1", "exit99", "exit137", "sleep", "ignore-term"]),
            "deadline": Param(120, type="integer", minimum=10, maximum=3600)}, **COMMON):
        launch("probe", 'run probe --deadline-seconds "$AIR01_DEADLINE" --scenario "$AIR01_SCENARIO"',
               env={"AIR01_SCENARIO": "{{ params.scenario }}", "AIR01_DEADLINE": "{{ params.deadline }}"},
               execution_timeout=timedelta(minutes=15))

with DAG("air01_probe_airflow_timeout", **COMMON):
    # Launcher deadline far away: Airflow's execution_timeout (on_kill) must stop the container.
    launch("probe", "run probe --deadline-seconds 900 --scenario sleep", execution_timeout=timedelta(seconds=40))

with DAG("air01_spark_probe", params={"deadline": Param(90, type="integer", minimum=10, maximum=3600)}, **COMMON):
    launch("spark_probe", 'run spark-probe --deadline-seconds "$AIR01_DEADLINE"',
           env={"AIR01_DEADLINE": "{{ params.deadline }}"}, execution_timeout=timedelta(minutes=20))

with DAG("air01_silver_crash", **COMMON):
    launch("silver_crash", "run silver-crash --deadline-seconds 1800", execution_timeout=timedelta(minutes=40))

with DAG("air01_gate_check", params={"silver_result": Param("", type="string")}, **COMMON):
    launch("verify_silver_publication", "gate --deadline-seconds 900",
           env={"CITIBIKE_SILVER_RESULT": "{{ params.silver_result }}"}, execution_timeout=timedelta(minutes=20))

with DAG("air01_downloader_retry", params={"month": Param("2026-03", type="string", pattern=MONTH_PATTERN)}, **COMMON):
    launch("download_trip_history", 'run download --month "$CITIBIKE_MONTH" --deadline-seconds 900',
           env={"CITIBIKE_MONTH": "{{ params.month }}"}, retries=1, retry_delay=timedelta(seconds=60),
           execution_timeout=timedelta(minutes=20))

with DAG("air01_batch_chain", params={"month": Param("2026-03", type="string", pattern=MONTH_PATTERN)}, **COMMON):
    month_env = {"CITIBIKE_MONTH": "{{ params.month }}"}
    validate = PythonOperator(task_id="validate_parameters", python_callable=validate_parameters)
    check = launch("check_infrastructure", "check-infra", retries=3, retry_delay=timedelta(seconds=30),
                   execution_timeout=timedelta(minutes=5))
    download = launch("download_trip_history", 'run download --month "$CITIBIKE_MONTH" --deadline-seconds 1800',
                      env=month_env, retries=1, retry_delay=timedelta(seconds=60),
                      execution_timeout=timedelta(minutes=35))
    bronze = launch("spark_bronze", 'run bronze --month "$CITIBIKE_MONTH" --deadline-seconds 1800',
                    env=month_env, execution_timeout=timedelta(minutes=35))
    silver = launch("spark_silver", "run silver --deadline-seconds 1800", execution_timeout=timedelta(minutes=35))
    gate = launch("verify_silver_publication", "gate --deadline-seconds 900",
                  env={"CITIBIKE_SILVER_RESULT": "{{ ti.xcom_pull(task_ids='spark_silver') }}"},
                  execution_timeout=timedelta(minutes=20))
    summary = PythonOperator(task_id="pipeline_summary", python_callable=pipeline_summary,
                             trigger_rule=TriggerRule.ALL_DONE)
    validate >> check >> download >> bronze >> silver >> gate >> summary
