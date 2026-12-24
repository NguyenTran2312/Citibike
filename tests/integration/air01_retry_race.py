"""Controlled retry interleaving: an earlier created attempt starts while removal is attempted.

The created fixture models a pending submission from an earlier attempt. The start transition
is explicitly injected; inspect, rm, new launcher submission, and both containers are real.
Spark responses are stubbed idle. A safe launcher blocks replacement after the failed removal.
"""
from pathlib import Path
import argparse
import datetime
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import threading
import time

ROOT=Path(__file__).resolve().parents[2]
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('--out', required=True)
parser.add_argument('--project', default='citibike-air01r-itest')
cli=parser.parse_args()
DEST=Path(cli.out).resolve()
DEST.mkdir(exist_ok=False)
PROJECT=cli.project
assert PROJECT.endswith('-itest'), 'isolated project required' 
os.environ['BAT_FIXTURE_DIR']=str(DEST)
spec=importlib.util.spec_from_file_location('citibike_job',ROOT/'infra/airflow/launcher/citibike_job.py')
j=importlib.util.module_from_spec(spec); sys.modules[spec.name]=j; spec.loader.exec_module(j)
real=j.Docker()
assert not real.oneoff_containers(PROJECT),'refuse to reuse a populated project'
first=j.TaskContext('independent_created_retry','created_retry_race','probe',1)
second=j.TaskContext(first.dag_id,first.run_id,first.task_id,2)
old,new=j.container_name(first),j.container_name(second)
cfg=j.Config(str(ROOT),PROJECT,('docker-compose.yml','infra/airflow/compose.launcher.yml','tests/integration/air01.compose.yml'),
             'http://unused:8080',2,1,True,str(DEST/'launcher-logs'),10,str(DEST/'launch.lock'),10)
flag=j.StopFlag(); go=threading.Event(); started=threading.Event(); done=threading.Event()
report={'project':PROJECT,'start_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'model':'controlled completion of a pending prior-attempt start between inspect and rm',
        'spark_master':'stubbed idle','old_name':old,'new_name':new,'remove_calls':[]}

def command(args):
    p=subprocess.run(args,capture_output=True,text=True,timeout=30)
    return p

events_file=(DEST/'docker-events.jsonl').open('w')
collector=subprocess.Popen(['docker','events','--format','{{json .}}','--filter','type=container',
                            '--filter','label=com.docker.compose.project='+PROJECT],stdout=events_file)
time.sleep(.5)
try:
    args=['docker','create','--init','--network','none','--name',old,
          '--label','com.docker.compose.project='+PROJECT,'--label','com.docker.compose.service=air01-probe',
          '--label','com.docker.compose.oneoff=True','-e','AIR01_SCENARIO=sleep',
          '-v',str(ROOT/'tests/integration')+':/probe:ro','--entrypoint','python3']
    for key,value in j.job_labels(first,j.JOBS['probe']):args+=['--label',key+'='+value]
    args+=['citibike/python:local','-I','/probe/air01_probe.py']
    made=command(args)
    assert made.returncode==0,made.stderr
    report['old_created_state']=real.container(old)['State']
    assert report['old_created_state']['Status']=='created'

    def pending_start():
        if not go.wait(40) or done.is_set():return
        p=command(['docker','start',old])
        report['prior_pending_start']={'exit':p.returncode,'stdout':p.stdout,'stderr':p.stderr}
        started.set()

    def interleaving(argv,timeout):
        if argv[:2]==['docker','rm'] and argv[-1]==old and not go.is_set():
            go.set()
            assert started.wait(20),'prior-start transition did not finish'
        p=j._run(argv,timeout)
        if argv[:2]==['docker','rm'] and argv[-1]==old:
            report['remove_calls'].append(dict(argv=argv,exit=p.returncode,stderr=p.stderr))
        return p

    def observe():
        while not done.is_set():
            a,b=real.container(old),real.container(new)
            if a and b and j._running(a) and j._running(b):
                report['overlap_observed_utc']=datetime.datetime.now(datetime.timezone.utc).isoformat()
                report['overlapping_states']={'old':a['State'],'new':b['State']}
                flag.set('cancelled')
                return
            time.sleep(.05)

    pending=threading.Thread(target=pending_start)
    observer=threading.Thread(target=observe)
    pending.start(); observer.start()
    result=j.run_job(cfg,second,j.JOBS['probe'],None,'sleep',30,j.Docker(interleaving),flag,
                     lambda url:{'activeapps':[]})
    report['new_outcome']=dict(launcher_exit=result.launcher_exit,classification=result.classification,notes=result.notes)
    report['old_after_new_outcome']=real.container(old)['State']
    done.set(); go.set(); pending.join(5); observer.join(5)
    report['checks']={
        'created_to_running_transition': started.is_set(),
        'real_removal_refused': bool(report['remove_calls']) and report['remove_calls'][0]['exit'] != 0,
        'retry_blocked': result.launcher_exit == 65 and result.classification == 'BLOCKED',
        'no_overlap_observed': 'overlapping_states' not in report,
        'prior_still_running': report['old_after_new_outcome']['Running'],
    }
finally:
    done.set(); go.set()
    for c in real.oneoff_containers(PROJECT):
        assert j._labels(c).get(j.COMPOSE_PROJECT_LABEL)==PROJECT
        command(['docker','rm','-f',j._name(c)])
    nets=command(['docker','network','ls','-q','--filter','label=com.docker.compose.project='+PROJECT]).stdout.split()
    for net in nets:command(['docker','network','rm',net])
    time.sleep(.5); collector.terminate(); collector.wait(10); events_file.close()
    report['end_utc']=datetime.datetime.now(datetime.timezone.utc).isoformat()
    (DEST/'result.json').write_text(json.dumps(report,indent=2))
events=[json.loads(line) for line in (DEST/'docker-events.jsonl').read_text().splitlines() if line.strip()]
report['checks']['replacement_never_created']=not any(
    e.get('Action') == 'create' and e.get('Actor',{}).get('Attributes',{}).get('name') == new for e in events)
report['safety_status']='PASS' if all(report['checks'].values()) else 'FAIL'
(DEST/'result.json').write_text(json.dumps(report,indent=2))
print(json.dumps(report,indent=2),flush=True)
sys.exit(1 if report.get('safety_status')=='FAIL' else 0)
