"""Gate B controlled-failure evidence verification, without altering raw logs."""
TASKS=("validate_parameters","check_infrastructure","download_trip_history","spark_bronze","spark_silver","verify_silver_publication","check_trino_readiness","pipeline_summary")
SENTINEL="AIR02_MATRIX_CONTROLLED_VALIDATE_FAILURE"
class FaultEvidenceError(RuntimeError):pass

def need(value,reason):
    if not value:raise FaultEvidenceError(reason)

def verify_summary_failure(snapshot,evidence):
    need(type(snapshot) is dict and type(evidence) is dict and snapshot.get('state')=='failed','actual FAILED run and log evidence required')
    rows=snapshot.get('tasks');need(type(rows) is dict and set(rows)==set(TASKS),'exact eight task metadata required')
    first=rows[TASKS[0]];summary=rows[TASKS[-1]]
    need(first.get('state')=='failed' and first.get('result') is None and summary.get('state')=='failed' and summary.get('result') is None,'validation/summary must fail without successful result')
    identity=first.get('execution')
    need(type(identity) is dict and identity.get('dag_id')=='citibike_batch_pipeline' and identity.get('run_id')==snapshot.get('run_id') and identity.get('task_id')==TASKS[0] and type(identity.get('try_number')) is int and identity['try_number']==first.get('try_number')==1 and identity.get('ti_start_date')==first.get('start'),'exact failed first execution identity required')
    expected={key:identity[key] for key in ('dag_id','run_id','task_id','try_number','execution_id')}
    expected.update(scenario='summary-failure',fault='controlled-validation-exception')
    need(evidence.get('marker_payloads')==[expected],'must have one exact invocation marker, never infer execution count from traceback repetition')
    sentinels=evidence.get('sentinels')
    need(type(sentinels) is list and 1<=len(sentinels)<=8 and all(value==SENTINEL for value in sentinels),'actual intended validation exception sentinel missing/foreign')
    need(evidence.get('exit_codes')==[] and evidence.get('prerequisite_refs')=={},'wrong controlled failure type/prerequisites')
    for task in TASKS[1:-1]:
        row=rows[task]
        # Airflow records start=end when automatically marking upstream_failed.
        # It is not task execution: attempts remain0, with no execution/result.
        need(row.get('state')=='upstream_failed' and row.get('try_number')==0 and row.get('execution') is None and row.get('result') is None and row.get('start')==row.get('end'),'downstream task executed or was skipped instead of blocked: '+task)
    need(snapshot.get('lineage',{}).get('verdict')=='STALE','failed producer was accepted by summary/status')
    return {'verdict':'PASS','execution_count':1,'raw_traceback_sentinel_count':len(sentinels),'distinct_exception_sentinels':1,'raw_log_sha256':evidence.get('sha256'),'forbidden_downstream_attempts':0,'failed_xcom_not_reused':True,'scope':'source-bound single real Python failure, repeated traceback renderings retained'}
