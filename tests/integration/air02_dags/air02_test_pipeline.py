"""Mount this directory INSTEAD OF production dags for owned fault controls."""
import importlib.util
import os
from pathlib import Path
from airflow.exceptions import AirflowException

mode=os.environ.get("AIR02_MATRIX_SCENARIO","")
faults={"fail-download65":("download_trip_history",65),"fail-bronze67":("spark_bronze",67),"fail-silver68":("spark_silver",68)}
if mode not in set(faults)|{"summary-failure"}:
    raise AirflowException("explicit reviewed deployment fault scenario required")
root=Path(os.environ["CITIBIKE_HOST_REPO"])
if not root.is_absolute(): raise AirflowException("trusted absolute repo required")
spec=importlib.util.spec_from_file_location("_air02_matrix_production",root/"infra/airflow/dags/batch_pipeline.py")
production=importlib.util.module_from_spec(spec)
spec.loader.exec_module(production)
dag=production.dag
helper_spec=importlib.util.spec_from_file_location("_air02_matrix_fault_builder",root/"tests/integration/air02_scheduler_matrix.py")
helper=importlib.util.module_from_spec(helper_spec); helper_spec.loader.exec_module(helper)
if mode=="summary-failure":
    def fail_validation(**context):
        import json
        from air02_tasks import begin_execution
        identity=begin_execution(context)
        payload={key:identity[key] for key in ("dag_id","run_id","task_id","try_number","execution_id")}
        payload.update(scenario="summary-failure",fault="controlled-validation-exception")
        print(helper.FAULT_PREFIX+json.dumps(payload,sort_keys=True),flush=True)
        raise AirflowException(helper.VALIDATION_SENTINEL)
    dag.get_task("validate_parameters").python_callable=fail_validation
else:
    task,code=faults[mode]
    dag.get_task(task).bash_command=helper.controlled_fault_command(mode)
