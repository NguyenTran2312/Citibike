"""Acceptance negative control: complete a delayed real owned start at cleanup's later inspect.
Actual stop/inspect/remove and probe container; stopped Compose process and idle Spark are fakes.
No source changes, no shared stack mutations, cleanup by exact owned container ID.
"""
from pathlib import Path
from datetime import datetime,timezone
import importlib.util,sys,subprocess,tempfile,json,time,hashlib,argparse
parser=argparse.ArgumentParser();parser.add_argument('--out',required=True);parser.add_argument('--refuse-late-stop',action='store_true');args=parser.parse_args();ROOT=Path(__file__).resolve().parents[2];OUT=Path(args.out);OUT.mkdir(exist_ok=False);PROJECT='citibike-air01-f12-'+('refuse'if args.refuse_late_stop else'recover')+'-20261220-itest'
spec=importlib.util.spec_from_file_location('late_stop_job',ROOT/'infra/airflow/launcher/citibike_job.py');j=importlib.util.module_from_spec(spec);sys.modules[spec.name]=j;spec.loader.exec_module(j)
assert not subprocess.check_output(['docker','ps','-aq','--filter','label=com.docker.compose.project='+PROJECT],text=True).strip()
ctx=j.TaskContext('acceptance_late_start','controlled_late_start','probe',1);name=j.container_name(ctx);owned='';calls=[];real=j.Docker(timeout=5)
class EndedClient:
 def wait(self,timeout):return 0
class Pump:
 def join(self,timeout):pass
with tempfile.TemporaryDirectory(prefix='air01-accept-late-stop-') as tmp:
 cfg=j.Config(str(ROOT),PROJECT,('docker-compose.yml',),'http://unused:8080',1,1,True,None,5,tmp+'/launch.lock',1)
 intent=j.StartIntent(cfg);intent.create(ctx,j.JOBS['probe']);lock=j.LaunchLock(cfg.lock_path);assert lock.acquire(1,j.StopFlag())
 class LateDocker(j.Docker):
  inspections=0
  stops=0
  def container(self,ref):
   global owned
   self.inspections+=1
   if self.inspections==3:
    argv=['docker','run','-d','--pull=never','--network','none','--init','--name',name,'--label','com.docker.compose.project='+PROJECT,'--label','com.docker.compose.service=air01-probe','--label','com.docker.compose.oneoff=True','-e','AIR01_SCENARIO=sleep','-v',str(ROOT/'tests/integration')+':/probe:ro','--entrypoint','python3']
    for k,v in j.job_labels(ctx,j.JOBS['probe']):argv.extend(['--label',k+'='+v])
    argv.extend(['citibike-air01-r1-serial-20261219-itest/python:air01','-I','/probe/air01_probe.py'])
    p=subprocess.run(argv,text=True,capture_output=True,timeout=30);assert p.returncode==0,p.stderr;owned=p.stdout.strip();assert len(owned)==64
    c=real.container(owned);assert j._running(c)
    calls.append({'injection':'late real request completion before post-stop inspect','container_id':owned,'state':c['State']})
   c=super().container(ref);calls.append({'inspect_number':self.inspections,'running':j._running(c)if c else None,'state':(c or{}).get('State')});return c
  def stop(self,*args):
   self.stops+=1
   if self.stops>1 and args_namespace.refuse_late_stop:
    p=subprocess.CompletedProcess([],1,'','injected late-stop refusal')
   else:p=super().stop(*args)
   calls.append({'stop_number':self.stops,'stop_returncode':p.returncode,'stderr':p.stderr});return p
  def remove(self,ref):
   result=super().remove(ref);calls.append({'remove_result':result});return result
 args_namespace=args
 docker=LateDocker(timeout=5)
 try:
  outcome=j._stop_outcome(cfg,docker,name,EndedClient(),Pump(),lambda u:{'activeapps':[]},'start-unconfirmed',[],[],intent)
  c=real.container(owned);running=j._running(c) if c else False
  report={'checked_utc':datetime.now(timezone.utc).isoformat(),'classification':outcome.classification,'launcher_exit':outcome.launcher_exit,'running_after_outcome':running,'pending_intent_after_outcome':intent.pending(),'notes':outcome.notes,'calls':calls,'source_sha256':hashlib.sha256((ROOT/'infra/airflow/launcher/citibike_job.py').read_bytes()).hexdigest(),'scope':'Controlled real-container late start; actual stop/inspect/remove and actual candidate stop_job/_stop_outcome; idle Spark and already-ended Compose client simulated; not a concurrent-writer overlap demonstration.'}
  assert not (outcome.launcher_exit==67 and running)
  assert outcome.launcher_exit==(68 if args.refuse_late_stop else 67)
  assert running==args.refuse_late_stop
  report['late_stop_refusal_injected']=args.refuse_late_stop
  (OUT/'late-start-stop-probe.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
 finally:
  lock.release()
  if owned:
   c=real.container(owned)
   if c is not None:
    assert c['Config']['Labels']['com.docker.compose.project']==PROJECT
    subprocess.run(['docker','rm','-f',owned],check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=30)
