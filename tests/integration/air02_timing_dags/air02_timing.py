"""Paused, owned timing probes. No business data transformation."""
import json
import os
import time
import uuid
from datetime import datetime,timedelta,timezone
from airflow import DAG
from airflow.operators.bash import BashOperator

class TimingProbe(BashOperator):
    def execute(self,context):
        original=self.env
        original_command=self.bash_command
        if self.task_id=="download_trip_history" and context["ti"].try_number>=2:
            if any(name in self.dag_id for name in ("clear_running","scheduler_")):
                self.bash_command=self.bash_command.replace("--deadline-seconds 900","--deadline-seconds 10")
        self.env=dict(original or {},AIR02_RESOURCE_REQUIRED="1",AIR02_MONTH="2026-03",
                      AIR02_EXECUTION_ID=str(uuid.uuid4()))
        print("AIR02_TIMING_TASK "+json.dumps({"pid":os.getpid(),"pgid":os.getpgid(0),
              "monotonic":time.monotonic(),"phase":"before_bash"}),flush=True)
        try:
            return super().execute(context)
        finally:
            self.env=original
            self.bash_command=original_command
            print("AIR02_TIMING_TASK "+json.dumps({"pid":os.getpid(),"pgid":os.getpgid(0),
                  "monotonic":time.monotonic(),"phase":"after_bash"}),flush=True)

for case,deadline,outer in (("inner-deadline",10,2400),
                             ("execution-timeout",900,40),
                             ("mark-failed",900,2400),("clear-running",900,2400),
                             ("scheduler-term-recreate",900,2400),("scheduler-kill-recreate",900,2400),
                             ("n2-reap",10,2400),("n3-block",10,2400),("spark-cancel",900,2400)):
    with DAG("air02_timing_"+case.replace("-","_"),schedule=None,catchup=False,
             start_date=datetime(2026,1,1,tzinfo=timezone.utc),is_paused_upon_creation=True,
             max_active_runs=1,max_active_tasks=1,default_args={"retries":0,"depends_on_past":False},
             tags=["air02","owned-timing-only"]):
        TimingProbe(task_id="download_trip_history",
            bash_command="exec python3 /opt/airflow/launcher/citibike_job.py run "
                         +("spark-probe" if case=="spark-cancel" else "probe")
                         +" --deadline-seconds "+str(deadline)
                         +("" if case=="spark-cancel" else " --scenario ignore-term"),
            append_env=True,skip_on_exit_code=None,do_xcom_push=True,
            execution_timeout=timedelta(seconds=outer))
