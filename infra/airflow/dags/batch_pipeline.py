"""Manual AIR-02 pipeline. Timing budgets remain provisional until Gate A/B.

Task helpers perform admission, execution lineage and result validation at
runtime. Importing this module only builds the static Airflow graph.
"""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from air02_contracts import MONTHS
from air02_tasks import AttemptAwareBashOperator, pipeline_summary, validate_parameters


DAG_ID = "citibike_batch_pipeline"
POOL = "citibike_batch"

with DAG(
    dag_id=DAG_ID,
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"depends_on_past": False, "retries": 0},
    params={"month": Param(type="string", enum=list(MONTHS))},
    tags=["citibike", "batch", "air02"],
) as dag:
    validate = PythonOperator(
        task_id="validate_parameters",
        python_callable=validate_parameters,
        execution_timeout=timedelta(minutes=1),
    )
    infrastructure = AttemptAwareBashOperator(
        task_id="check_infrastructure",
        bash_command="exec python3 /opt/airflow/launcher/air02_tasks.py infrastructure",
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=True,
        pool=POOL,
        retries=3,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=10),
    )
    download = AttemptAwareBashOperator(
        task_id="download_trip_history",
        bash_command='exec python3 /opt/airflow/launcher/citibike_job.py run download '
                     '--month "$AIR02_MONTH" --deadline-seconds 3600',
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=True,
        pool=POOL,
        execution_timeout=timedelta(minutes=95),
    )
    bronze = AttemptAwareBashOperator(
        task_id="spark_bronze",
        bash_command='exec python3 /opt/airflow/launcher/citibike_job.py run bronze-receipt '
                     '--month "$AIR02_MONTH" --deadline-seconds 3600',
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=True,
        pool=POOL,
        execution_timeout=timedelta(minutes=95),
    )
    silver = AttemptAwareBashOperator(
        task_id="spark_silver",
        bash_command='exec python3 /opt/airflow/launcher/citibike_job.py run silver-bound '
                     '--expected-bronze-snapshot-id "$AIR02_BRONZE_ID" --deadline-seconds 7200',
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=True,
        pool=POOL,
        execution_timeout=timedelta(minutes=155),
    )
    gate = AttemptAwareBashOperator(
        task_id="verify_silver_publication",
        bash_command='exec python3 /opt/airflow/launcher/citibike_job.py gate '
                     '--expected-bronze-snapshot-id "$AIR02_BRONZE_ID" --deadline-seconds 900',
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=True,
        pool=POOL,
        execution_timeout=timedelta(minutes=50),
    )
    trino = AttemptAwareBashOperator(
        task_id="check_trino_readiness",
        bash_command="exec python3 /opt/airflow/launcher/air02_trino.py",
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=True,
        pool=POOL,
        retries=2,
        retry_delay=timedelta(seconds=60),
        execution_timeout=timedelta(minutes=5),
    )
    gold = AttemptAwareBashOperator(
        task_id="dbt_gold_and_quality",
        bash_command="exec python3 /opt/airflow/launcher/citibike_job.py run gold-build --deadline-seconds 3600",
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=True,
        pool=POOL,
        execution_timeout=timedelta(minutes=95),
    )
    summary = PythonOperator(
        task_id="pipeline_summary",
        python_callable=pipeline_summary,
        trigger_rule=TriggerRule.ALL_DONE,
        execution_timeout=timedelta(minutes=2),
    )

    validate >> infrastructure >> download >> bronze >> silver >> gate >> trino >> gold
    for required in (validate, infrastructure, download, bronze, silver, gate, trino, gold):
        required >> summary
