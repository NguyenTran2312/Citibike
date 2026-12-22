"""AIR02 launcher extensions and post-reap admission regression controls."""
import dataclasses
import json
import pathlib
import tempfile
import unittest
import uuid
from unittest import mock
from tests.unit import test_air01_launcher as f
j=f.job

class AdmissionTests(unittest.TestCase):
    def run_case(self, callback=None, preflight=None):
        with tempfile.TemporaryDirectory() as d:
            cfg=dataclasses.replace(f.cfg(), lock_path=d+"/launch.lock")
            flags=j.StopFlag();events=[]
            def checked(*args):
                events.append("preflight")
                if preflight:preflight()
                return True,[]
            def launch(*args):events.append("dispatch");return j.Outcome(0,"SUCCEEDED",0)
            def gate():
                events.append("admission")
                probe=j.LaunchLock(cfg.lock_path)
                self.assertFalse(probe.acquire(0,j.StopFlag()),"same exclusion must cover admission")
                probe.release()
                return callback() if callback else (True,[])
            with mock.patch.object(j,"preflight",side_effect=checked), mock.patch.object(j,"_launch",side_effect=launch):
                got=j.run_job(cfg,f.ctx(),j.JOBS["silver"],None,None,60,f.FakeDocker([]),flags,
                              before_dispatch=gate)
            return got,events
    def test_admission_inside_existing_lock_after_reap_before_dispatch(self):
        got,events=self.run_case();self.assertEqual(got.launcher_exit,0)
        self.assertEqual(events,["preflight","admission","dispatch"])
    def test_expired_during_reap_prevents_intent_or_dispatch(self):
        clock=[0]
        def expired():return (clock[0]<=300,["attestation expired"])
        got,events=self.run_case(expired,lambda:clock.__setitem__(0,301))
        self.assertEqual(got.launcher_exit,65);self.assertNotIn("dispatch",events)
    def test_refresh_after_reap_allows_normal_dispatch(self):
        clock=[0]
        def fresh():return (clock[0]<=300,[])
        got,events=self.run_case(fresh,lambda:clock.__setitem__(0,0))
        self.assertEqual(got.launcher_exit,0);self.assertEqual(events[-1],"dispatch")
    def test_callback_exception_blocks_without_start(self):
        def broken():raise OSError("unavailable proof")
        got,events=self.run_case(broken);self.assertEqual(got.launcher_exit,65)
        self.assertNotIn("dispatch",events)
    def test_alias_metadata_preparation_is_local_and_allowlisted(self):
        base=j.JOBS["silver-bound"];before=dict(j.JOBS);token=str(uuid.uuid4())
        prepared=j.prepare_air02_job(base,"9223372036854775807",token)
        self.assertIs(j.JOBS["silver-bound"],base);self.assertEqual(j.JOBS,before)
        argv=j.build_run_argv(f.cfg(),prepared,f.ctx(),j.container_name(f.ctx()))
        self.assertIn("AIR02_EXECUTION_ID="+token,argv)
        self.assertIn("AIR02_EXPECTED_BRONZE_ID=9223372036854775807",argv)
        with self.assertRaises(j.UsageError):j.prepare_air02_job(base,"1;bad",token)
    def test_runtime_guard_is_fixed_on_bound_aliases_and_absent_for_legacy(self):
        for alias, month in (("bronze-receipt", "2026-03"), ("silver-bound", None)):
            job=j.prepare_air02_job(j.JOBS[alias], "123" if alias=="silver-bound" else None, str(uuid.uuid4()))
            argv=j.build_run_argv(f.cfg(),job,f.ctx(),j.container_name(f.ctx()),month)
            self.assertIn("AIR02_RUNTIME_GUARD=1",argv)
        for alias, month in (("bronze", "2026-03"), ("silver", None)):
            argv=j.build_run_argv(f.cfg(),j.JOBS[alias],f.ctx(),j.container_name(f.ctx()),month)
            self.assertFalse(any(value.startswith("AIR02_RUNTIME_GUARD=") for value in argv))

    def test_bound_gate_requires_expected_id_and_preserves_legacy(self):
        silver={"job":"silver-bound","classification":"SUCCEEDED","launcher_exit":0,
                "silver":{"run_id":"a"*32,"bronze_snapshot_id":"123"}}
        with self.assertRaises(j.UsageError):j.expected_publication(silver)
        self.assertEqual(j.expected_publication(silver,"123")["bronze_snapshot_id"],"123")
        with self.assertRaises(j.UsageError):j.expected_publication(silver,"124")
        silver["job"]="silver";self.assertEqual(j.expected_publication(silver)["bronze_snapshot_id"],"123")

class RealDispatchAdmissionTests(unittest.TestCase):
    """Actual resource validator and _launch, including durable intent writes."""
    def exercise(self, delay=None, cli_month="2026-03", environment_month="2026-03"):
        import io
        from datetime import datetime, timezone, timedelta
        from tests.unit.test_air02_resources import ResourceAdmissionTests
        resources=j._air02_support("air02_resources")
        report=ResourceAdmissionTests().report()
        report["identity"]={"project":f.ENV["CITIBIKE_COMPOSE_PROJECT"]}
        report["stage_demands"]["download_trip_history"]=report["stage_demands"].pop("spark_bronze")
        clock={"mono":0.0,"wall":datetime(2026,12,20,0,4,59,900000,tzinfo=timezone.utc)}
        def move():
            clock["mono"]+=2
            clock["wall"]+=timedelta(seconds=-10 if delay=="rollback" else 2)
        with tempfile.TemporaryDirectory() as d:
            cfg=dataclasses.replace(f.cfg(),log_dir=d,lock_path=d+"/launch.lock")
            ctx=f.ctx(AIRFLOW_CTX_TASK_ID="download_trip_history")
            name=j.container_name(ctx)
            c=f.container("trip-downloader",False,f.airflow_labels(task=ctx.task_id,attempt=str(ctx.try_number)),name=name)
            c["State"]["StartedAt"]="2026-12-20T00:04:59Z"
            proc=mock.Mock(returncode=0,stdout=io.StringIO(""));proc.poll.return_value=0
            original_create=j.StartIntent.create;original_log=j.log;delayed=[False]
            def create(intent,*args):
                original_create(intent,*args)
                if delay in ("fsync","rollback"):move()
            def log(message):
                if delay=="logging" and not delayed[0]:delayed[0]=True;move()
                original_log(message)
            env={"AIR02_RESOURCE_REQUIRED":"1","AIR02_EXECUTION_ID":str(uuid.uuid4()),
                 "AIR02_MONTH":environment_month,"AIR02_RESOURCE_REPORT":d+"/report.json"}
            with mock.patch.object(resources,"observe_identity",return_value=report["identity"]), \
                 mock.patch.object(resources,"read_report",return_value=report), \
                 mock.patch.object(resources,"utc_now",side_effect=lambda now=None:clock["wall"] if now is None else resources.timestamp(now)), \
                 mock.patch.object(j.time,"monotonic",side_effect=lambda:clock["mono"]), \
                 mock.patch.object(j,"preflight",return_value=(True,[])), \
                 mock.patch.object(j.StartIntent,"create",new=create), \
                 mock.patch.object(j,"log",side_effect=log), \
                 mock.patch.object(j.subprocess,"Popen",return_value=proc) as popen:
                callback,proof=j._resource_admission(cfg,ctx,env,cli_month)
                got=j.run_job(cfg,ctx,j.JOBS["download"],cli_month,None,60,f.FakeDocker([c]),j.StopFlag(),
                              lambda url:{"activeapps":[]},before_dispatch=callback)
                result=(got.launcher_exit,popen.call_count,pathlib.Path(cfg.lock_path+".pending").exists(),proof)
                if j.OUT.file is not None:
                    j.OUT.file.close()
                    j.OUT.file=None
                return result
    def test_real_fresh_report_permits_start_and_witness_clears_intent(self):
        code,calls,pending,proof=self.exercise()
        self.assertEqual((code,calls,pending),(0,1,False));self.assertEqual(proof["proof"]["verdict"],"PASS")
    def test_logging_delay_refuses_before_intent_or_start(self):
        code,calls,pending,_=self.exercise("logging")
        self.assertEqual((code,calls,pending),(65,0,False))
    def test_fsync_delay_clears_only_unused_intent_and_never_starts(self):
        code,calls,pending,_=self.exercise("fsync")
        self.assertEqual((code,calls,pending),(65,0,False))
    def test_wall_clock_rollback_does_not_extend_monotonic_admission(self):
        code,calls,pending,_=self.exercise("rollback")
        self.assertEqual((code,calls,pending),(65,0,False))
    def test_report_month_cannot_attest_different_cli_month(self):
        code,calls,pending,_=self.exercise(cli_month="2026-10",environment_month="2026-03")
        self.assertEqual((code,calls,pending),(65,0,False))


if __name__ == "__main__":unittest.main()
