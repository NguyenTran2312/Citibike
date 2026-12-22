"""Owner-approved post-audit-commit hook, isolated Gate B tests only.

The launcher mode delegates all lifecycle/admission handling to unchanged core.
The Spark mode calls the unchanged production transform with its accepted hook.
Only the exact planned first attempt fails; recovery uses the original job.
"""
import dataclasses
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[2]
class HookError(RuntimeError):pass

def need(value,reason):
    if not value:raise HookError(reason)

def select_job(original,context,planned_run,run_spec):
    need(type(run_spec) is dict and run_spec.get("case")=="partial-audit-hook" and run_spec.get("dag_id")=="citibike_batch_pipeline" and run_spec.get("month") in ("2026-03","2026-10") and run_spec.get("fault_attempts")==[1],"fixed first-attempt partial-audit fixture required")
    need(context.dag_id=="citibike_batch_pipeline" and context.run_id==planned_run and context.task_id=="spark_silver","exact planned Silver task context required")
    need(type(context.try_number) is int and context.try_number>0,"valid concrete attempt required")
    need((original.name,original.service,original.role,original.parse,original.test_only)==("silver-bound","spark-batch-silver","writer","silver-ok",False),"accepted bound Silver writer alias required")
    if context.try_number!=1:return original
    need(original.command[-2:]==('/opt/project/airflow_jobs/air02_batch.py','silver'),'accepted bound adapter invocation required')
    return dataclasses.replace(original,env=original.env+(("AIR02_GATEB_AUDIT_HOOK","1"),),
        command=original.command[:-2]+("/opt/project/tests/integration/air02_gateb_silver_hook.py","spark"))

def launcher(argv):
    need(os.environ.get("AIR02_GATEB_SCENARIO")=="partial-audit-hook","owned fixed hook deployment required")
    need(os.environ.get("CITIBIKE_HOST_REPO")==str(ROOT),"exact source root required")
    sys.path.insert(0,str(ROOT));sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
    import citibike_job as core
    spec=importlib.util.spec_from_file_location('_gateb_hook_controls',ROOT/'tests/integration/air02_gateb_controls.py');W=importlib.util.module_from_spec(spec);spec.loader.exec_module(W)
    ctx=core.load_context(dict(os.environ))
    path=W.AUTH/'gate-b.json';need(path.is_file(),"readonly scope proof required")
    digest=hashlib.sha256(path.read_bytes()).hexdigest()
    proof,run=W.scope(digest,ctx.run_id,"silver-suffix")
    need(W.deployment()==proof['launcher_identity'],"actual hook deployment differs from authority")
    expected=os.environ.get("AIR02_BRONZE_ID")
    need(argv==["run","silver-bound","--expected-bronze-snapshot-id",expected,"--deadline-seconds","7200"],"fixed accepted Silver invocation required")
    selected=select_job(core.JOBS['silver-bound'],ctx,ctx.run_id,run)
    core.JOBS['silver-bound']=selected
    print('AIR02_GATEB_HOOK_SELECTION '+json.dumps({'run_id':ctx.run_id,'task_id':ctx.task_id,'try_number':ctx.try_number,'injected':ctx.try_number==1,'scope_sha256':digest},sort_keys=True),flush=True)
    return core.main(argv)

def spark_fault():
    need(os.environ.get('AIR02_GATEB_AUDIT_HOOK')=='1','fixed hook environment required')
    sys.path.insert(0,str(ROOT))
    from batch.jobs import trips_bronze,trips_silver
    try:
        from airflow_jobs import air02_batch as adapter,air02_runtime as runtime
    except ImportError:
        from infra.airflow.jobs import air02_batch as adapter,air02_runtime as runtime
    spark=None
    try:
        runtime.preflight()
        spark=trips_bronze.create_spark_session('citibike-trips-air02-silver-hook')
        runtime.guard_spark(spark)
        trips_silver.configure(spark)
        expected=adapter._snapshot_id(os.environ.get('AIR02_EXPECTED_BRONZE_ID'))
        need(adapter._observe_bronze(spark)['snapshot_id']==expected,'actual Bronze differs before test publication')
        def after_audit():
            observed={}
            for key,name in (('audit','lakehouse.silver.trips_conflict_audit'),('silver','lakehouse.silver.trips')):
                table=spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession,name)
                table.refresh();snapshot=table.currentSnapshot();need(snapshot is not None,'actual publication snapshot missing')
                summary=snapshot.summary()
                observed[key]={'snapshot_id':str(snapshot.snapshotId()),'run_id':summary.get('citibike.silver-run-id'),'bronze_snapshot_id':summary.get('citibike.bronze-snapshot-id'),'publish_step':summary.get('citibike.silver-publish-step')}
            need(observed['audit']['bronze_snapshot_id']==expected and observed['audit']['publish_step']=='1/2' and observed['audit']['run_id']!=observed['silver']['run_id'],'actual audit-only commit not proven')
            need(adapter._observe_bronze(spark)['snapshot_id']==expected,'Bronze changed before accepted hook')
            observed.update(expected_bronze_snapshot_id=expected,job_id=os.environ.get('CITIBIKE_JOB_ID'),execution_id=os.environ.get('AIR02_EXECUTION_ID'))
            print('AIR02_GATEB_AUDIT_COMMITTED '+json.dumps(observed,sort_keys=True),flush=True)
            raise HookError('AIR02_GATEB_AFTER_AUDIT_COMMIT')
        trips_silver.run_silver(spark,(os.environ.get('TRIP_RAW_ROOT') or 's3a://raw').rstrip('/'),after_audit_commit=after_audit)
        raise HookError('accepted post-audit hook was not reached')
    except Exception as exc:
        print('AIR02_GATEB_PARTIAL_FAILURE '+json.dumps({'error_type':type(exc).__name__},sort_keys=True),flush=True)
        return 1
    finally:
        if spark is not None:spark.stop()

def main():
    need(len(sys.argv)>1 and sys.argv[1] in ('launcher','spark'),'fixed test mode required')
    return launcher(sys.argv[2:]) if sys.argv[1]=='launcher' else spark_fault()

if __name__=='__main__':raise SystemExit(main())
