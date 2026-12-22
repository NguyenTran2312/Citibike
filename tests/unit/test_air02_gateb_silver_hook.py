"""Only the exact planned first Silver attempt may use the accepted fault hook."""
import dataclasses
import unittest
from infra.airflow.launcher import citibike_job as L
import importlib.util
from pathlib import Path
_gateb_spec=importlib.util.spec_from_file_location('_unit_air02_gateb_silver_hook',Path(__file__).resolve().parents[2]/'tests/integration/air02_gateb_silver_hook.py')
_gateb_module=importlib.util.module_from_spec(_gateb_spec);_gateb_spec.loader.exec_module(_gateb_module)
HookError=_gateb_module.HookError
select_job=_gateb_module.select_job
class HookSelection(unittest.TestCase):
    def context(self,attempt=1):return L.TaskContext("citibike_batch_pipeline","manual__air02_matrix_gateb_hook_0123456789abcdef","spark_silver",attempt)
    def spec(self):return {"dag_id":"citibike_batch_pipeline","month":"2026-03","case":"partial-audit-hook","fault_attempts":[1]}
    def choose(self,ctx=None,spec=None,job=None):
        return select_job(job or L.JOBS["silver-bound"],ctx or self.context(),self.context().run_id,spec or self.spec())
    def test_first_planned_attempt_invokes_hook_with_existing_safety_job_fields(self):
        original=L.JOBS["silver-bound"];modified=self.choose()
        self.assertNotEqual(modified.command,original.command)
        self.assertEqual(modified.command[-2:],("/opt/project/tests/integration/air02_gateb_silver_hook.py","spark"))
        self.assertEqual((modified.name,modified.service,modified.role,modified.parse,modified.test_only),("silver-bound","spark-batch-silver","writer","silver-ok",False))
        self.assertIn(("AIR02_RUNTIME_GUARD","1"),modified.env)
        self.assertIn(("AIR02_GATEB_AUDIT_HOOK","1"),modified.env)
        self.assertEqual(original,L.JOBS["silver-bound"])
    def test_later_attempts_use_original_accepted_job_without_mutation(self):
        for attempt in (2,3,17):
            with self.subTest(attempt=attempt):self.assertIs(self.choose(ctx=self.context(attempt)),L.JOBS["silver-bound"])
    def test_foreign_dag_run_or_task_is_rejected_before_dispatch(self):
        for key,value in (("dag_id","foreign"),("run_id","manual__air02_matrix_gateb_other"),("task_id","spark_bronze")):
            ctx=dataclasses.replace(self.context(),**{key:value})
            with self.subTest(key=key):
                with self.assertRaises(HookError):self.choose(ctx=ctx)
    def test_zero_negative_string_or_boolean_attempt_is_rejected(self):
        for value in (0,-1,"1",True):
            with self.subTest(value=value):
                with self.assertRaises(HookError):self.choose(ctx=self.context(value))
    def test_wrong_case_month_or_expanded_fault_attempts_is_rejected(self):
        for key,value in (("case","other"),("month","2026-11"),("fault_attempts",[1,2]),("fault_attempts",[])):
            actual=self.spec();actual[key]=value
            with self.subTest(key=key):
                with self.assertRaises(HookError):self.choose(spec=actual)
    def test_other_alias_or_reader_role_is_never_repurposed(self):
        for job in (L.JOBS["download"],dataclasses.replace(L.JOBS["silver-bound"],role="reader")):
            with self.assertRaises(HookError):self.choose(job=job)
if __name__=="__main__":unittest.main()
