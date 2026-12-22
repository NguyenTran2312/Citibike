import copy
import json
from pathlib import Path
import unittest
import importlib.util
from pathlib import Path
_gateb_spec=importlib.util.spec_from_file_location('_unit_air02_gateb_fault_oracle',Path(__file__).resolve().parents[2]/'tests/integration/air02_gateb_fault_oracle.py')
_gateb_module=importlib.util.module_from_spec(_gateb_spec);_gateb_spec.loader.exec_module(_gateb_module)
FaultEvidenceError=_gateb_module.FaultEvidenceError
verify_summary_failure=_gateb_module.verify_summary_failure
DATA=json.loads((Path(__file__).resolve().parents[1]/"fixtures/air02_gateb_summary_fault.json").read_text())
class SummaryFaultEvidence(unittest.TestCase):
    def check(self,v):return verify_summary_failure(v["snapshot"],v["evidence"])
    def test_two_tracebacks_of_one_actual_execution_are_one_exception_witness(self):
        v=copy.deepcopy(DATA);result=self.check(v)
        self.assertEqual(result["verdict"],"PASS");self.assertEqual(result["execution_count"],1);self.assertEqual(result["raw_traceback_sentinel_count"],2)
        self.assertEqual(len(v["evidence"]["sentinels"]),2)
    def test_no_sentinel_or_foreign_exception_is_rejected(self):
        for sentinels in ([],["foreign"],["AIR02_MATRIX_CONTROLLED_VALIDATE_FAILURE","foreign"]):
            v=copy.deepcopy(DATA);v["evidence"]["sentinels"]=sentinels
            with self.assertRaises(FaultEvidenceError):self.check(v)
    def test_duplicate_or_wrong_execution_marker_is_rejected(self):
        for mutation in ("duplicate","wrong-uuid","wrong-task"):
            v=copy.deepcopy(DATA);markers=v["evidence"]["marker_payloads"]
            if mutation=="duplicate":markers*=2
            elif mutation=="wrong-uuid":markers[0]["execution_id"]="00000000-0000-0000-0000-000000000000"
            else:markers[0]["task_id"]="spark_silver"
            with self.assertRaises(FaultEvidenceError):self.check(v)
    def test_downstream_started_skipped_or_summary_success_is_rejected(self):
        for mutation in ("started","skipped","summary-success"):
            v=copy.deepcopy(DATA)
            if mutation=="started":v["snapshot"]["tasks"]["spark_bronze"]["try_number"]=1
            elif mutation=="skipped":v["snapshot"]["tasks"]["spark_silver"]["state"]="skipped"
            else:v["snapshot"]["tasks"]["pipeline_summary"]["state"]="success"
            with self.assertRaises(FaultEvidenceError):self.check(v)
    def test_old_success_result_or_wrong_failure_type_is_rejected(self):
        for mutation in ("old-result","bash-exit"):
            v=copy.deepcopy(DATA)
            if mutation=="old-result":v["snapshot"]["tasks"]["validate_parameters"]["result"]={"old":"success"}
            else:v["evidence"]["exit_codes"]=[65]
            with self.assertRaises(FaultEvidenceError):self.check(v)
if __name__=="__main__":unittest.main()
