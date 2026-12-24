"""Regressions for F1 stale stop confirmation and F2 invalid terminal witness."""
import json
import tempfile
import subprocess
import unittest
from unittest.mock import Mock, patch
from tests.unit import test_air01_launcher as f
j=f.job

class StopWitness(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
  self.cfg=f.cfg(CITIBIKE_LAUNCH_LOCK=self.tmp.name+'/lock')
  self.ctx=f.ctx();self.name=j.container_name(self.ctx)
 def container(self,status='running',stamp='2026-12-20T00:00:00Z'):
  c=f.container('spark-batch',status=='running',f.airflow_labels(task=self.ctx.task_id,run=self.ctx.run_id,attempt=str(self.ctx.try_number),dag=self.ctx.dag_id),self.name)
  c['Id']='a'*64;c['State'].update(Status=status,StartedAt=stamp);return c
 def intent(self):
  v=j.StartIntent(self.cfg);v.create(self.ctx,j.JOBS['bronze']);return v
 def test_two_absences_then_late_running_never_claims_stopped(self):
  c=self.container();intent=self.intent()
  class D:
   n=0
   def stop(s,*a):return subprocess.CompletedProcess([],1,'','No such container')
   def container(s,*a):s.n+=1;return None if s.n<=2 else c
   def remove(s,*a):return False
  with patch.object(j.time,'sleep'):
   out=j._stop_outcome(self.cfg,D(),self.name,Mock(),Mock(),lambda u:{'activeapps':[]},'start-unconfirmed',[],[],intent)
  self.assertEqual(out.launcher_exit,68)
 def test_late_start_can_be_stopped_and_spark_reconfirmed(self):
  running=self.container();stopped=self.container('exited');intent=self.intent();spark=[]
  class D:
   n=0;stops=0
   def stop(s,*a):s.stops+=1;return subprocess.CompletedProcess([],1 if s.stops==1 else 0,'','missing'if s.stops==1 else'')
   def container(s,*a):
    s.n+=1
    return None if s.n<=2 else running if s.stops==1 else stopped
   def remove(s,*a):return True
  d=D()
  def fetch(u):spark.append(True);return {'activeapps':[]}
  with patch.object(j.time,'sleep'):
   out=j._stop_outcome(self.cfg,d,self.name,Mock(),Mock(),fetch,'start-unconfirmed',[],[],intent)
  self.assertEqual(out.launcher_exit,67);self.assertGreaterEqual(d.stops,2);self.assertGreaterEqual(len(spark),2)
 def test_created_after_old_confirmation_is_not_stopped(self):
  c=self.container('created','0001-01-01T00:00:00Z')
  class D:
   def container(s,*a):return c
   def stop(s,*a):return subprocess.CompletedProcess([],1,'','failed')
   def remove(s,*a):return False
  with patch.object(j,'stop_job',return_value=(True,[])):
   out=j._stop_outcome(self.cfg,D(),self.name,Mock(),Mock(),lambda u:{'activeapps':[]},'cancelled',[],[])
  self.assertEqual(out.launcher_exit,68)
 def test_remove_failure_rechecks_and_rejects_running_state(self):
  stopped=self.container('exited');running=self.container()
  class D:
   removed=False
   def container(s,*a):return running if s.removed else stopped
   def remove(s,*a):s.removed=True;return False
  with patch.object(j,'stop_job',return_value=(True,[])):
   out=j._stop_outcome(self.cfg,D(),self.name,Mock(),Mock(),lambda u:{'activeapps':[]},'cancelled',[],[])
  self.assertEqual(out.launcher_exit,68)
 def test_remove_failure_rechecks_and_can_confirm_stopped(self):
  stopped=self.container('exited')
  class D:
   n=0
   def container(s,*a):s.n+=1;return stopped
   def remove(s,*a):return False
  d=D()
  with patch.object(j,'stop_job',return_value=(True,[])):
   out=j._stop_outcome(self.cfg,d,self.name,Mock(),Mock(),lambda u:{'activeapps':[]},'cancelled',[],[])
  self.assertEqual(out.launcher_exit,67);self.assertGreaterEqual(d.n,2)
 def test_unknown_latest_state_invalidates_old_stop_confirmation(self):
  class D:
   def container(s,*a):raise j.DockerError('unavailable')
  with patch.object(j,'stop_job',return_value=(True,[])):
   out=j._stop_outcome(self.cfg,D(),self.name,Mock(),Mock(),lambda u:{'activeapps':[]},'cancelled',[],[])
  self.assertEqual(out.launcher_exit,68)
 def test_invalid_terminal_timestamps_block_parser_resolve_and_run(self):
  invalid=[None,'',' ','not-a-timestamp','2000-99-99T99:99:99Z','2026-02-30T00:00:00Z','2026-12-20 00:00:00Z','2026-12-20T00:00:00','2026-12-20T00:00:00+00:60','2026-12-20T00:00:00+07:99','2026-12-20T00:00:00-00:99','0001-01-01T00:00:00Z']
  for stamp in invalid:
   with self.subTest(stamp=stamp):
    intent=self.intent();c=self.container('exited',stamp)
    if stamp is None:del c['State']['StartedAt']
    def runner(argv,timeout):
     if argv[1]=='inspect':return subprocess.CompletedProcess(argv,0,json.dumps([c]),'')
     if argv[1]=='ps':return subprocess.CompletedProcess(argv,0,'','')
     raise AssertionError(argv)
    docker=j.Docker(runner=runner)
    self.assertFalse(intent.resolve(docker));self.assertTrue(intent.pending())
    dispatched=[]
    def dispatch(*a,**kw):dispatched.append(True);return j.Outcome(0,'UNEXPECTED_DISPATCH')
    with patch.object(j,'_launch',side_effect=dispatch):
     out=j.run_job(self.cfg,f.ctx(AIRFLOW_CTX_DAG_ID='other'),j.JOBS['bronze'],'2026-10',None,10,docker,j.StopFlag(),lambda u:{'activeapps':[]})
    self.assertEqual(out.launcher_exit,65);self.assertEqual(dispatched,[]);self.assertTrue(intent.pending());intent.clear()
 def test_valid_docker_nanosecond_timestamp_allows_normal_recovery(self):
  for stamp in ['2026-12-20T00:00:00Z','2026-12-20T00:00:00.123456789Z','2026-12-20T07:00:00+07:00']:
   with self.subTest(stamp=stamp):
    intent=self.intent();c=self.container('exited',stamp)
    def runner(argv,timeout):return subprocess.CompletedProcess(argv,0,json.dumps([c])if argv[1]=='inspect'else'','')
    dispatched=[]
    def dispatch(*a,**kw):dispatched.append(True);return j.Outcome(0,'RECOVERED')
    with patch.object(j,'_launch',side_effect=dispatch):
     out=j.run_job(self.cfg,f.ctx(AIRFLOW_CTX_DAG_ID='other'),j.JOBS['bronze'],'2026-10',None,10,j.Docker(runner=runner),j.StopFlag(),lambda u:{'activeapps':[]})
    self.assertEqual(out.launcher_exit,0);self.assertEqual(dispatched,[True]);self.assertFalse(intent.pending())
