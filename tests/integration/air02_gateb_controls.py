"""Gate B test-only scoped metadata transport; no production changes."""
TASKS=("validate_parameters","check_infrastructure","download_trip_history","spark_bronze","spark_silver","verify_silver_publication","check_trino_readiness","pipeline_summary")
TERMINAL_TI=frozenset(("success","failed","skipped","upstream_failed","removed"))
class ControlError(RuntimeError):
    pass

def need(value,reason):
    if not value: raise ControlError(reason)

def guard_clear(observed,selected,allowed):
    need(type(observed) is dict,"current observation is unknown")
    need(observed.get("paused") is True,"all owned DAGs must be paused")
    for name in ("unsafe_unpaused_dags","other_active_runs","active_oneoffs","batch_apps","owned_processes","unknown_task_pids","unknown_process_visibility","inflight_tis"):
        need(type(observed.get(name)) is list and not observed[name],"not confirmed idle: "+name)
    need(type(observed.get("active_runs")) is int and observed["active_runs"]==0,"nonterminal DagRun remains")
    need(observed.get("pending_present") is False,"pending startup is unresolved or unknown")
    need(observed.get("run_exists") is True and observed.get("run_state") in ("success","failed"),"exact DagRun is not terminal")
    states=observed.get("task_states")
    need(type(states) is dict and set(states)==set(TASKS) and all(state in TERMINAL_TI for state in states.values()),"all eight task instances must be terminal")
    need(type(selected) in (tuple,list) and type(allowed) in (tuple,list) and len(selected)>0,"explicit task selection required")
    need(all(type(x) is str for x in selected) and all(type(x) is str for x in allowed),"task selection is unknown")
    need(len(set(selected))==len(selected) and set(selected)<=set(TASKS) and tuple(selected)==tuple(allowed),"task selection differs from exact authorized clear action")

def validate_scope(data,project,source,run_id,action):
    import re
    need(type(data) is dict and type(data.get("contract_version")) is int and data["contract_version"]==1,"unsupported Gate B authority")
    need(data.get("scope")=="AIR02_GATE_B_FIXTURE_ONLY" and data.get("authorized") is True,"isolated Gate B scope required")
    need(data.get("gate_r_authorized") is False and data.get("shared_stack_authorized") is False,"scope may not expand to Gate R or shared stack")
    need(type(project) is str and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest",project) and data.get("project")==project,"exact owned project required")
    need(type(source) is dict and source and data.get("source_files")==source,"current executable source differs")
    runs=data.get("runs")
    need(type(runs) is dict and type(run_id) is str and run_id in runs,"exact planned run required; prefixes are not authority")
    run=runs[run_id]
    need(type(run) is dict and run.get("dag_id")=="citibike_batch_pipeline" and run.get("month") in ("2026-03","2026-10"),"fixed fixture run/DAG/month required")
    actions=run.get("clear_actions")
    need(type(actions) is dict and type(action) is str and action in actions,"exact planned action required")
    selected=actions[action]
    need(type(selected) is list and selected and all(type(x) is str and x in TASKS for x in selected) and len(set(selected))==len(selected),"invalid authorized task selection")
    return run


# This receiver is mounted read-only with the owned repository. It exposes no
# arbitrary task/run/prefix mutation and never changes Docker/Spark lifecycle.
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[2]
AUTH=Path('/opt/airflow/air02-matrix-authorization')
DAG='citibike_batch_pipeline'

def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()

def file_sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def module(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    value=importlib.util.module_from_spec(spec);spec.loader.exec_module(value);return value

def source_files():
    generic=module('_gateb_scope_generic',ROOT/'tests/integration/air02_scheduler_matrix.py')
    value=generic.manifest()
    paths=list((ROOT/'tests/integration').glob('air02_gateb*.py'))
    paths.extend(ROOT/name for name in ('tests/integration/air02_targeted_fixture.py','tests/integration/air02_gateb.compose.yml','tests/integration/air02_gateb_dags/gateb_pipeline.py'))
    need(len(paths)<=32,'Gate B source inventory exceeds bound')
    for path in paths:
        if path.exists():
            need(path.is_file() and not path.is_symlink(),'Gate B source is not a regular file')
            value[str(path.relative_to(ROOT))]=file_sha(path)
    return value

def scope(expected_sha,run_id,action):
    need(os.statvfs(str(AUTH)).f_flag & os.ST_RDONLY,'authority mount must be actually read-only')
    path=AUTH/'gate-b.json'
    need(path.is_file() and path.stat().st_size<=1048576,'bounded fixed Gate B authority required')
    before=file_sha(path)
    need(before==expected_sha,'receiver proof hash differs before any metadata action')
    def pairs(items):
        value={}
        for key,item in items:
            need(key not in value,'duplicate JSON authority key');value[key]=item
        return value
    def invalid(value):raise ControlError('non-finite JSON authority')
    data=json.loads(path.read_text(),object_pairs_hook=pairs,parse_constant=invalid)
    need(os.environ.get('CITIBIKE_HOST_REPO')==str(ROOT),'receiver source root differs')
    run=validate_scope(data,os.environ.get('CITIBIKE_COMPOSE_PROJECT'),source_files(),run_id,action)
    for key in ('owner_authorization','accepted_review'):
        item=data.get(key)
        need(type(item) is dict and type(item.get('artifact')) is str,'pinned approval evidence missing')
        artifact=(AUTH/item['artifact']).resolve()
        need(AUTH in artifact.parents and artifact.is_file() and file_sha(artifact)==item.get('sha256'),'approval evidence hash/path differs')
    need(file_sha(path)==before,'authority changed during receiver read')
    return data,run

def libraries():
    sys.path.insert(0,str(ROOT/'infra/airflow/launcher'))
    import citibike_job as L,air02_launch as A,air02_resources as R
    G=module('_gateb_receiver_generic',ROOT/'tests/integration/air02_scheduler_matrix.py')
    F=module('_gateb_receiver_fixture',ROOT/'tests/integration/air02_targeted_fixture.py')
    return L,A,R,G,F

def deployment():
    L,A,R,G,F=libraries()
    cfg=L.load_config(dict(os.environ));observed=A.observation_config(cfg)
    info,context,rendered=R.docker_observations(observed)
    return {'repo':cfg.repo,'compose_files':list(cfg.compose_files),'identity':R.observe_identity(observed),
            'resolved_repo_bind':G.resolved_repository_bind(rendered),'daemon_platform':G.daemon_platform(info)}

def observe(run_id,month):
    L,A,R,G,F=libraries()
    from airflow.models import DagRun,TaskInstance
    from airflow.utils.session import create_session
    cfg=L.load_config(dict(os.environ));value=G.inside('idle',None)
    with create_session() as session:
        run=session.query(DagRun).filter_by(dag_id=DAG,run_id=run_id).one()
        need(run.conf=={'month':month},'actual run parameters differ from authorized fixture')
        tis=session.query(TaskInstance).filter_by(dag_id=DAG,run_id=run_id).all()
        value.update(F.metadata_snapshot(run,tis))
        all_runs=session.query(DagRun).all()
        value['other_active_runs']=[x.run_id for x in all_runs if x.state in ('queued','running') and (x.dag_id,x.run_id)!=(DAG,run_id)]
        processes=[];unknown=[];visibility=[];inflight=[];metadata={}
        for item in all_runs:
            need(item.dag_id==DAG,'foreign DAG metadata exists')
            rows=session.query(TaskInstance).filter_by(dag_id=DAG,run_id=item.run_id).all()
            metadata[item.run_id]=F.metadata_snapshot(item,rows)
            metadata[item.run_id]['other_active_runs']=[x.run_id for x in all_runs if x.state in ('queued','running') and (x.dag_id,x.run_id)!=(item.dag_id,item.run_id)]
            process=F.owned_processes(item.run_id,[ti.pid for ti in rows if ti.pid])
            processes.extend(process['owned_processes']);unknown.extend(process['unknown_task_pids']);visibility.extend(process['unknown_process_visibility'])
            inflight.extend(item.run_id+':'+ti.task_id for ti in rows if ti.state in ('scheduled','queued','running','restarting','up_for_retry'))
    observed,reader=L._air02_execution(L.Docker(timeout=cfg.docker_timeout))
    containers=observed.oneoff_containers(cfg.project)
    value.update(owned_processes=processes,unknown_task_pids=unknown,unknown_process_visibility=visibility,inflight_tis=inflight,
                 active_oneoffs=[x['Id'] for x in containers if L._running(x) or L._starting(x)],
                 pending_present=L.StartIntent(cfg).read() is not None,batch_apps=L.batch_apps(reader(cfg.spark_master_url)),all_metadata=metadata)
    return value

from contextlib import contextmanager

@contextmanager
def held_launcher_lock(cfg):
    L,A,R,G,F=libraries()
    lock=L.LaunchLock(cfg.lock_path)
    try:
        need(lock.acquire(cfg.lock_wait,L.StopFlag()),'existing launcher flock is unavailable')
        yield
    finally:
        lock.release()

def clear(expected_sha,run_id,action):
    data,run=scope(expected_sha,run_id,action)
    need(deployment()==data['launcher_identity'],'actual launcher/image/mount identity differs before clear')
    L,A,R,G,F=libraries()
    from airflow.models import DagBag,DagRun,TaskInstance,DagModel
    from airflow.models.taskinstance import clear_task_instances
    from airflow.utils.session import create_session
    from airflow.utils.state import DagRunState
    cfg=L.load_config(dict(os.environ));selected=run['clear_actions'][action]
    with held_launcher_lock(cfg):
        before=observe(run_id,run['month']);guard_clear(before,selected,selected)
        need(all(F.metadata_stopped(v) for v in before['all_metadata'].values()),'another DagRun has nonterminal task metadata')
        bag=DagBag(dag_folder='/opt/airflow/dags',include_examples=False,safe_mode=False)
        need(not bag.import_errors and set(bag.dags)=={DAG} and set(bag.dags[DAG].task_ids)==set(TASKS),'actual eight-task DAG differs')
        scope(expected_sha,run_id,action)
        with create_session() as session:
            model=session.query(DagModel).filter_by(dag_id=DAG).with_for_update().one()
            actual=session.query(DagRun).filter_by(dag_id=DAG,run_id=run_id).with_for_update().one()
            rows=session.query(TaskInstance).filter_by(dag_id=DAG,run_id=run_id).with_for_update().all()
            need(model.is_paused and actual.conf=={'month':run['month']} and actual.state==before['run_state'],'exact paused run changed before clear')
            need(F.metadata_snapshot(actual,rows)['task_states']==before['task_states'],'task state changed before clear')
            targets=[ti for ti in rows if ti.task_id in selected]
            need(len(targets)==len(selected),'exact clear target set differs')
            preserved={ti.task_id:{'state':ti.state,'try_number':ti.try_number} for ti in rows if ti.task_id not in selected}
            clear_task_instances(targets,session=session,dag=bag.dags[DAG],dag_run_state=DagRunState.QUEUED)
        after=G.inside('snapshot',run_id,'happy-replay')
        need(all(after['tasks'][task]['state'] is None for task in selected),'Airflow did not clear exactly selected tasks')
        need(all(after['tasks'][task]['state']==item['state'] and after['tasks'][task]['try_number']==item['try_number'] for task,item in preserved.items()),'unselected task metadata changed')
        need(G.inside('idle',None)['paused'] is True,'DAG became unpaused during clear')
        return {'action':action,'selected':selected,'before':before,'after':after,
                'not_stop_confirmation_after_clear':True,'dispatch_authorized':False}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--mode',choices=('authorize','observe','clear','status'),required=True)
    p.add_argument('--expected-proof-sha256',required=True);p.add_argument('--run-id',required=True);p.add_argument('--action',required=True)
    args=p.parse_args()
    data,run=scope(args.expected_proof_sha256,args.run_id,args.action)
    if args.mode=='clear':value=clear(args.expected_proof_sha256,args.run_id,args.action)
    else:
        need(deployment()==data['launcher_identity'],'actual runtime identity differs')
        if args.mode=='authorize':value={'proof_sha256':args.expected_proof_sha256,'run':run,'action':args.action}
        elif args.mode=='observe':value=observe(args.run_id,run['month'])
        else:
            L,A,R,G,F=libraries();value=G.inside('snapshot',args.run_id,'happy-replay')
    print('AIR02_GATEB_DATA '+json.dumps(value,sort_keys=True),flush=True)
    return 0

if __name__=='__main__':raise SystemExit(main())
