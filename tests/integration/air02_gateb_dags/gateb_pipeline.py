"""Owned Gate B post-audit fault profile; production DAG graph is unchanged."""
import importlib.util
import os
from pathlib import Path
import shlex
from airflow.exceptions import AirflowException
if os.environ.get('AIR02_GATEB_SCENARIO')!='partial-audit-hook':raise AirflowException('fixed owned Gate B deployment required')
root=Path(os.environ['CITIBIKE_HOST_REPO'])
if not root.is_absolute():raise AirflowException('absolute trusted source root required')
s=importlib.util.spec_from_file_location('_gateb_production_pipeline',root/'infra/airflow/dags/batch_pipeline.py');production=importlib.util.module_from_spec(s);s.loader.exec_module(production)
dag=production.dag
dag.get_task('spark_silver').bash_command=('exec python3 '+shlex.quote(str(root/'tests/integration/air02_gateb_silver_hook.py'))+' launcher run silver-bound --expected-bronze-snapshot-id "$AIR02_BRONZE_ID" --deadline-seconds 7200')
