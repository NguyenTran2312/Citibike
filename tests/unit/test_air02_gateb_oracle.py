"""Reject missing/foreign/stale or early dispatch in real captured metadata."""
import copy
import json
from pathlib import Path
import unittest
import importlib.util
from pathlib import Path
_gateb_spec=importlib.util.spec_from_file_location('_unit_air02_gateb_oracle',Path(__file__).resolve().parents[2]/'tests/integration/air02_gateb_oracle.py')
_gateb_module=importlib.util.module_from_spec(_gateb_spec);_gateb_spec.loader.exec_module(_gateb_module)
OracleError=_gateb_module.OracleError
validate_phase=_gateb_module.validate_phase
DATA=json.loads((Path(__file__).resolve().parents[1]/"fixtures/air02_gateb_dispatch.json").read_text())
EXPECTED=("download_trip_history","spark_bronze","spark_silver","verify_silver_publication")
class PhaseOracle(unittest.TestCase):
    def valid(self):return copy.deepcopy(DATA)
    def check(self,value,tasks=EXPECTED):return validate_phase(value["records"],value["snapshot"],tasks,value["project"])
    def test_real_complete_captured_dispatch_passes(self):
        self.assertEqual(self.check(self.valid())["verdict"],"PASS")
    def test_missing_extra_or_partial_lifecycle_is_rejected(self):
        for mutation in ("missing","extra","partial"):
            v=self.valid();name=next(iter(v["records"]))
            if mutation=="missing":del v["records"][name]
            elif mutation=="extra":v["records"]["foreign-job"]=copy.deepcopy(v["records"][name])
            else:del v["records"][name]["events"]["die"]
            with self.subTest(mutation=mutation):
                with self.assertRaises(OracleError):self.check(v)
    def test_stale_consumer_reference_is_rejected(self):
        v=self.valid();v["snapshot"]["tasks"]["spark_silver"]["result"]["consumes"]["spark_bronze"]["execution_id"]="00000000-0000-0000-0000-000000000000"
        with self.assertRaises(OracleError):self.check(v)
    def test_non_success_or_new_execution_producer_blocks_dispatch(self):
        for mutation in ("not-success","new-uuid"):
            v=self.valid();row=v["snapshot"]["tasks"]["spark_bronze"]
            if mutation=="not-success":row["state"]="running"
            else:row["execution"]["execution_id"]="00000000-0000-0000-0000-000000000000"
            with self.subTest(mutation=mutation):
                with self.assertRaises(OracleError):self.check(v)
    def test_lifecycle_before_producer_success_or_outside_ti_interval_is_rejected(self):
        v=self.valid();record=next(x for x in v["records"].values() if x["attrs"]["org.citibike.airflow.task_id"]=="spark_silver");record["events"]["create"]=0
        with self.assertRaises(OracleError):self.check(v)
    def test_foreign_project_dag_run_task_or_attempt_is_rejected(self):
        for key,value in (("com.docker.compose.project","shared"),("org.citibike.airflow.dag_id","foreign"),("org.citibike.airflow.run_id","foreign"),("org.citibike.airflow.task_id","foreign"),("org.citibike.airflow.try_number","99")):
            v=self.valid();next(iter(v["records"].values()))["attrs"][key]=value
            with self.subTest(key=key):
                with self.assertRaises(OracleError):self.check(v)
    def test_no_lifecycle_is_inferred_for_unselected_preserved_baseline_writers(self):
        v=self.valid();v["records"]={k:x for k,x in v["records"].items() if x["attrs"]["org.citibike.airflow.task_id"]=="spark_bronze"}
        self.assertEqual(self.check(v,("spark_bronze",))["verdict"],"PASS")
    def test_expected_new_writer_may_not_disappear_from_metadata(self):
        v=self.valid();v["snapshot"]["tasks"]["spark_silver"]["result"]=None
        with self.assertRaises(OracleError):self.check(v)
if __name__=="__main__":unittest.main()
