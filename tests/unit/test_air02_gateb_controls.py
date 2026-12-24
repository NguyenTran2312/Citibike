"""Protect actual Gate B metadata controls against unsafe or out-of-scope clear."""
import copy
import unittest
import importlib.util
from pathlib import Path
_gateb_spec=importlib.util.spec_from_file_location('_unit_air02_gateb_controls',Path(__file__).resolve().parents[2]/'tests/integration/air02_gateb_controls.py')
_gateb_module=importlib.util.module_from_spec(_gateb_spec);_gateb_spec.loader.exec_module(_gateb_module)
ControlError=_gateb_module.ControlError
guard_clear=_gateb_module.guard_clear
validate_scope=_gateb_module.validate_scope
held_launcher_lock=_gateb_module.held_launcher_lock
TASKS=("validate_parameters","check_infrastructure","download_trip_history","spark_bronze","spark_silver","verify_silver_publication","check_trino_readiness","pipeline_summary")
def stopped():
    return {"paused":True,"unsafe_unpaused_dags":[],"other_active_runs":[],"active_runs":0,"active_oneoffs":[],"batch_apps":[],"pending_present":False,"owned_processes":[],"unknown_task_pids":[],"unknown_process_visibility":[],"inflight_tis":[],"run_exists":True,"run_state":"success","task_states":dict.fromkeys(TASKS,"success")}
class ClearSafety(unittest.TestCase):
    def test_terminal_paused_physical_idle_can_clear_exact_authorized_suffix(self):
        guard_clear(stopped(),TASKS[3:],TASKS[3:])
    def test_unpaused_or_other_active_run_blocks_clear(self):
        for key,value in (("paused",False),("unsafe_unpaused_dags",["other"]),("other_active_runs",["foreign"]),("active_runs",1)):
            with self.subTest(key=key):
                actual=stopped();actual[key]=value
                with self.assertRaises(ControlError):guard_clear(actual,TASKS[3:],TASKS[3:])
    def test_unknown_or_live_physical_observation_blocks_clear(self):
        for key,value in (("active_oneoffs",["running"]),("batch_apps",["app"]),("pending_present",True),("owned_processes",[{"pid":17}]),("unknown_task_pids",[17]),("unknown_process_visibility",[17]),("inflight_tis",["spark_silver"]),("batch_apps",None)):
            with self.subTest(key=key):
                actual=stopped();actual[key]=value
                with self.assertRaises(ControlError):guard_clear(actual,TASKS[3:],TASKS[3:])
    def test_queued_all_none_and_mixed_scheduled_metadata_are_not_terminal(self):
        for states in (dict.fromkeys(TASKS,None),{**dict.fromkeys(TASKS,None),TASKS[0]:"scheduled"}):
            actual=stopped();actual.update(run_state="queued",task_states=states)
            with self.assertRaises(ControlError):guard_clear(actual,TASKS[3:],TASKS[3:])
    def test_terminal_run_does_not_hide_missing_or_nonterminal_task(self):
        for state in (None,"scheduled","queued","running","up_for_retry"):
            actual=stopped();actual["task_states"]["spark_bronze"]=state
            with self.subTest(state=state):
                with self.assertRaises(ControlError):guard_clear(actual,TASKS[3:],TASKS[3:])
        actual=stopped();del actual["task_states"]["spark_bronze"]
        with self.assertRaises(ControlError):guard_clear(actual,TASKS[3:],TASKS[3:])
    def test_empty_duplicate_or_unauthorized_task_selection_blocks_clear(self):
        for selected in ((),("spark_bronze","spark_bronze"),("validate_parameters",),("foreign_task",)):
            with self.subTest(selected=selected):
                with self.assertRaises(ControlError):guard_clear(stopped(),selected,TASKS[3:])
    def test_missing_false_flags_are_unknown_not_idle(self):
        for key in ("pending_present","batch_apps","active_oneoffs","unknown_process_visibility","paused","task_states","run_exists"):
            actual=stopped();del actual[key]
            with self.subTest(key=key):
                with self.assertRaises(ControlError):guard_clear(actual,TASKS[3:],TASKS[3:])
class ScopeSafety(unittest.TestCase):
    def proof(self):
        return {"contract_version":1,"scope":"AIR02_GATE_B_FIXTURE_ONLY","authorized":True,"gate_r_authorized":False,"shared_stack_authorized":False,"project":"owned-gateb-itest","source_files":{"runtime.py":"1"*64},"runs":{"manual__air02_matrix_gateb_0123456789abcdef":{"dag_id":"citibike_batch_pipeline","month":"2026-03","case":"clear-retry","clear_actions":{"bronze-suffix":list(TASKS[3:])}}}}
    def check(self,value,run="manual__air02_matrix_gateb_0123456789abcdef",action="bronze-suffix"):
        return validate_scope(value,"owned-gateb-itest",{"runtime.py":"1"*64},run,action)
    def test_exact_scoped_run_can_select_its_declared_suffix(self):
        value=self.check(self.proof())
        self.assertEqual(value["month"],"2026-03")
        self.assertEqual(value["clear_actions"]["bronze-suffix"],list(TASKS[3:]))
    def test_wrong_project_source_or_expanded_authority_is_rejected(self):
        for key,value in (("project","shared"),("source_files",{"runtime.py":"2"*64}),("authorized",False),("gate_r_authorized",True),("shared_stack_authorized",True),("scope","ALL")):
            actual=self.proof();actual[key]=value
            with self.subTest(key=key):
                with self.assertRaises(ControlError):self.check(actual)
    def test_prefix_match_does_not_authorize_other_run_or_action(self):
        with self.assertRaises(ControlError):self.check(self.proof(),run="manual__air02_matrix_gateb_0123456789abcdef_other")
        with self.assertRaises(ControlError):self.check(self.proof(),action="clear-everything")
    def test_out_of_scope_month_and_foreign_dag_are_rejected(self):
        for key,value in (("month","2026-11"),("dag_id","foreign")):
            actual=self.proof();next(iter(actual["runs"].values()))[key]=value
            with self.assertRaises(ControlError):self.check(actual)
    def test_invalid_action_targets_are_rejected_before_metadata_access(self):
        for targets in ([],["foreign"],["spark_bronze","spark_bronze"]):
            actual=self.proof();next(iter(actual["runs"].values()))["clear_actions"]["bronze-suffix"]=targets
            with self.assertRaises(ControlError):self.check(actual)
class ActualLockProtocol(unittest.TestCase):
    def test_clear_guard_holds_the_real_launcher_flock_until_it_exits(self):
        import tempfile
        from types import SimpleNamespace
        from infra.airflow.launcher import citibike_job as L
        with tempfile.TemporaryDirectory() as folder:
            cfg=SimpleNamespace(lock_path=folder+"/launch.lock",lock_wait=0)
            other=L.LaunchLock(cfg.lock_path)
            try:
                with held_launcher_lock(cfg):
                    self.assertFalse(other.acquire(0,L.StopFlag()))
                self.assertTrue(other.acquire(0,L.StopFlag()))
            finally:other.release()
    def test_guard_refusal_releases_the_real_flock(self):
        import tempfile
        from types import SimpleNamespace
        from infra.airflow.launcher import citibike_job as L
        with tempfile.TemporaryDirectory() as folder:
            cfg=SimpleNamespace(lock_path=folder+"/launch.lock",lock_wait=0)
            with self.assertRaises(ControlError):
                with held_launcher_lock(cfg):raise ControlError("intentional guarded refusal")
            other=L.LaunchLock(cfg.lock_path)
            try:self.assertTrue(other.acquire(0,L.StopFlag()))
            finally:other.release()
if __name__=='__main__':unittest.main()
