"""Validate only newly dispatched attempts in a scoped retry phase.

Preserved producer attempts remain valid inputs, with their execution/ref tree
validated recursively. They do not acquire fabricated lifecycle events. The
controller separately pins their original full-run evidence and checks that
unselected tasks did not change. Every new dispatch must have complete events.
"""
from datetime import datetime,timezone
from infra.airflow.launcher import air02_contracts as contracts

SERVICES={"download_trip_history":"trip-downloader","spark_bronze":"spark-batch","spark_silver":"spark-batch-silver","verify_silver_publication":"spark-batch-silver"}
class OracleError(RuntimeError):pass

def need(value,reason):
    if not value:raise OracleError(reason)

def ns(value):
    need(type(value) is str,"task timestamp missing")
    try:
        stamp=datetime.fromisoformat(value.replace("Z","+00:00"))
        need(stamp.tzinfo is not None,"task timestamp lacks timezone")
        delta=stamp.astimezone(timezone.utc)-datetime(1970,1,1,tzinfo=timezone.utc)
        return ((delta.days*86400+delta.seconds)*1000000+delta.microseconds)*1000
    except (ValueError,TypeError) as exc:raise OracleError("invalid task timestamp") from exc

def validate_phase(records,snapshot,expected_tasks,project):
    need(type(records) is dict and type(snapshot) is dict,"actual lifecycle/snapshot objects required")
    need(type(expected_tasks) in (tuple,list) and expected_tasks and len(set(expected_tasks))==len(expected_tasks) and all(x in SERVICES for x in expected_tasks),"exact new-dispatch task plan required")
    need(snapshot.get("run_id") and type(snapshot.get("tasks")) is dict,"exact run metadata required")
    rows=snapshot["tasks"];cache={};visiting=set()
    def current(task):
        if task in cache:return cache[task]
        need(task not in visiting and task in contracts.PRODUCER_DEPENDENCIES,"unknown/cyclic dependency")
        visiting.add(task)
        row=rows.get(task);need(type(row) is dict and row.get("state")=="success","required producer is not current SUCCESS: "+task)
        execution=row.get("execution");result=row.get("result")
        need(type(execution) is dict and type(result) is dict and result.get("producer")==execution,"stale execution/result: "+task)
        need(execution.get("dag_id")=="citibike_batch_pipeline" and execution.get("run_id")==snapshot["run_id"] and execution.get("task_id")==task and execution.get("map_index")==-1,"foreign execution context")
        need(execution.get("try_number")==row.get("try_number") and ns(execution.get("ti_start_date"))==ns(row.get("start")),"execution does not match current TI attempt/start")
        need(ns(row.get("start"))<=ns(row.get("end")),"invalid current TI interval")
        dependencies={dep:current(dep) for dep in contracts.PRODUCER_DEPENDENCIES[task]}
        try:contracts.validate_execution_envelope(result,dict(execution,state="success"),execution,dependencies)
        except (contracts.ContractError,TypeError,KeyError,ValueError) as exc:raise OracleError("invalid current execution envelope: "+task) from exc
        for dep in dependencies:
            need(ns(rows[dep].get("end"))<=ns(row.get("start")),"task began before required producer SUCCESS")
        visiting.remove(task);cache[task]=result;return result
    expected={}
    for task in expected_tasks:
        value=current(task);name=value["result"].get("job_id")
        need(type(name) is str and name and name not in expected,"missing/duplicate newly dispatched job ID")
        need(value["result"].get("project")==project and value["result"].get("service")==SERVICES[task],"new job project/service differs")
        expected[name]=task
    need(set(records)==set(expected),"missing/unexpected lifecycle; no inference from old baseline jobs")
    intervals=[]
    for name,task in expected.items():
        record=records[name];attrs=record.get("attrs",{});events=record.get("events",{});row=rows[task]
        need(type(events) is dict and set(events)=={"create","start","die"} and all(type(x) is int for x in events.values()),"incomplete/unknown lifecycle")
        need(ns(row["start"])<=events["create"]<=events["start"]<=events["die"]<=ns(row["end"]),"lifecycle outside actual TI interval")
        wanted={"name":name,"com.docker.compose.project":project,"com.docker.compose.oneoff":"True","com.docker.compose.service":SERVICES[task],"org.citibike.airflow.dag_id":"citibike_batch_pipeline","org.citibike.airflow.run_id":snapshot["run_id"],"org.citibike.airflow.task_id":task,"org.citibike.airflow.try_number":str(row["try_number"])}
        need(all(attrs.get(key)==value for key,value in wanted.items()),"foreign/unexpected job labels")
        for dep in contracts.PRODUCER_DEPENDENCIES[task]:need(ns(rows[dep]["end"])<=events["create"],"forbidden dispatch before required producer SUCCESS")
        intervals.append((events["start"],events["die"],name))
    intervals.sort();need(all(left[1]<=right[0] for left,right in zip(intervals,intervals[1:])),"overlapping new job intervals")
    return {"verdict":"PASS","scope":"only exact newly dispatched attempts in this retry phase","intervals":intervals,"new_jobs":expected,"preserved_producer_tree_validated":True}
