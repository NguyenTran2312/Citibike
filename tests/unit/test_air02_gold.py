"""Gold result/lineage and dbt artifact negative controls, no runtime dependencies."""
import copy
import json
import os
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'infra/airflow/launcher'))
sys.path.insert(0,str(ROOT/'infra/airflow/jobs'))
import air02_contracts as c
import air02_gold as gold

UUID='12345678-1234-4234-8234-123456789abc'

def receipt():
    return {'contract_version':1,'execution_id':UUID,
            'inputs':{'expected_run_id':'a'*32,'bronze_snapshot_id':'10','silver_snapshot_id':'11','audit_snapshot_id':'12'},
            'outputs':{name:'20' for name in gold.OUTPUTS},
            'build':{'invocation_id':UUID,'status':'PASS','models':3,'snapshots':1,'test_pass':16,'test_warn':2},
            'checked_at':'2026-12-28T00:00:00Z'}


class GoldContracts(unittest.TestCase):
    def test_registered_task_requires_current_upstream_and_summary(self):
        self.assertEqual(c.PRODUCER_DEPENDENCIES['dbt_gold_and_quality'],
                         ('validate_parameters','spark_bronze','verify_silver_publication','check_trino_readiness'))
        self.assertIn('dbt_gold_and_quality',c.PRODUCER_DEPENDENCIES['pipeline_summary'])

    def test_compact_receipt_and_negative_controls(self):
        value=receipt()
        line='AIR02_GOLD_RESULT '+json.dumps(value)
        self.assertEqual(c.parse_gold_receipt([line],UUID),value)
        for mutate in (lambda v:v.update(execution_id='23456789-1234-4234-8234-123456789abc'),
                       lambda v:v['build'].update(status='WARN'),
                       lambda v:v['build'].update(models=0),
                       lambda v:v['build'].update(test_pass=0,test_warn=0),
                       lambda v:v['outputs'].pop('gold.station_hourly_metrics'),
                       lambda v:v['inputs'].update(silver_snapshot_id=True)):
            changed=copy.deepcopy(value);mutate(changed)
            with self.assertRaises(c.ContractError):
                c.parse_gold_receipt(['AIR02_GOLD_RESULT '+json.dumps(changed)],UUID)
        for lines in ([],[line,line],[line,'AIR02_GOLD_RESULT {}']):
            with self.assertRaises(c.ContractError):c.parse_gold_receipt(lines,UUID)

    def test_receipt_lineage_matches_readiness_and_execution(self):
        result={'gold':receipt()}
        deps={'check_trino_readiness':{'result':dict(receipt()['inputs'],verdict='PASS')}}
        ident={'execution_id':UUID}
        c._lineage('dbt_gold_and_quality',result,deps,ident)
        for key in receipt()['inputs']:
            changed=copy.deepcopy(result);changed['gold']['inputs'][key]='99'
            with self.assertRaises(c.ContractError):c._lineage('dbt_gold_and_quality',changed,deps,ident)
        with self.assertRaises(c.ContractError):
            c._lineage('dbt_gold_and_quality',result,deps,{'execution_id':'different'})


class BuildArtifactChecks(unittest.TestCase):
    def artifacts(self):
        nodes={node:{'resource_type':node.split('.')[0]} for node in gold.REQUIRED_NODES}
        nodes['test.citibike.additional_generic']={'resource_type':'test'}
        manifest={'metadata':{'invocation_id':UUID},'nodes':{k:v for k,v in nodes.items() if v['resource_type']!='unit_test'},'unit_tests':{k:v for k,v in nodes.items() if v['resource_type']=='unit_test'}}
        result={'metadata':{'invocation_id':UUID},'results':[
            {'unique_id':node,'status':'pass' if node.startswith(('test.','unit_test.')) else 'success'} for node in nodes]}
        return manifest,result

    def test_complete_build_and_accepted_warnings(self):
        manifest,result=self.artifacts()
        next(r for r in result['results'] if r['unique_id']=='test.citibike.station_mapping_snapshot_no_overlap')['status']='warn'
        value=gold.verify_artifacts(manifest,result)
        self.assertEqual(value['models'],3)
        self.assertEqual(value['snapshots'],1)
        self.assertEqual(value['test_warn'],1)

    def test_actual_dbt_unit_test_artifacts_are_required_and_cannot_skip(self):
        manifest,result=self.artifacts()
        node="unit_test.citibike.station_hourly_metrics.fixture"
        manifest["unit_tests"][node]={"resource_type":"unit_test"}
        result["results"].append({"unique_id":node,"status":"pass"})
        self.assertGreater(gold.verify_artifacts(manifest,result)["test_pass"],0)
        result["results"][-1]["status"]="skipped"
        with self.assertRaises(ValueError):gold.verify_artifacts(manifest,result)

    def test_debug_noop_skip_error_missing_duplicate_foreign_fail(self):
        for mutate in (lambda m,r:r.update(results=[]),
                       lambda m,r:r['results'].pop(),
                       lambda m,r:r['results'].append(r['results'][0]),
                       lambda m,r:r['results'][0].update(status='skipped'),
                       lambda m,r:r['results'][0].update(status='error'),
                       lambda m,r:r['metadata'].update(invocation_id='stale'),
                       lambda m,r:m['nodes'].pop('model.citibike.station_hourly_metrics')):
            manifest,result=self.artifacts();mutate(manifest,result)
            with self.assertRaises(ValueError):gold.verify_artifacts(manifest,result)


class AdapterExecutionControls(unittest.TestCase):
    artifacts = BuildArtifactChecks.artifacts
    def exercise(self, status=0, stale_after=False, skipped=False):
        ready=dict(receipt()["inputs"],contract_version=1,verdict="PASS",checked_at="2026-12-28T00:00:00Z",query_ids=["fixture-query"])
        env={"AIR02_EXECUTION_ID":UUID,"AIR02_GOLD_INPUT":json.dumps(ready),
             "AIR02_PUBLICATION_RESULT":"{}","AIR02_BRONZE_RECEIPT":"{}"}
        calls=[]
        def build(args):
            calls.append(args)
            manifest,result=self.artifacts()
            if skipped:result["results"][0]["status"]="skipped"
            target=Path(args[args.index("--target-path")+1]);target.mkdir()
            (target/"manifest.json").write_text(json.dumps(manifest))
            (target/"run_results.json").write_text(json.dumps(result))
            return status
        checks=[ready,dict(ready,silver_snapshot_id="99") if stale_after else ready,ready]
        with patch.dict(os.environ,env),patch("models.station_mapping.main",side_effect=build), \
             patch.object(gold,"check_readiness",side_effect=checks), \
             patch.object(gold,"TrinoClient") as client:
            client.return_value.query.return_value=([[20]],[])
            result=gold.run()
        return result,calls

    def test_fixed_full_build_and_compact_success(self):
        result,calls=self.exercise()
        self.assertEqual(result["inputs"],receipt()["inputs"])
        self.assertLess(len(c.canonical_bytes(result)),c.MAX_BYTES)
        self.assertEqual(calls[0][0],"build")
        self.assertNotIn("--select",calls[0])
        self.assertIn("--no-partial-parse",calls[0])
        self.assertEqual(set(result["outputs"]),set(c.GOLD_OUTPUTS))

    def test_nonzero_skipped_or_changed_publication_cannot_succeed(self):
        for kwargs in ({"status":1},{"stale_after":True},{"skipped":True}):
            with self.subTest(kwargs=kwargs),self.assertRaises(ValueError):self.exercise(**kwargs)


class LauncherGoldControls(unittest.TestCase):
    def exercise(self, lines, task="dbt_gold_and_quality", admitted="1"):
        from tests.unit import test_air01_launcher as f
        j=f.job
        env=dict(f.ENV,AIRFLOW_CTX_DAG_ID="citibike_batch_pipeline",AIRFLOW_CTX_TASK_ID=task,
                 AIR02_RESOURCE_REQUIRED=admitted,AIR02_EXECUTION_ID=UUID,
                 AIR02_GOLD_INPUT="{}",AIR02_PUBLICATION_RESULT="{}",AIR02_BRONZE_RECEIPT="{}")
        args=SimpleNamespace(job="gold-build",month=None,scenario=None,expected_bronze_snapshot_id=None,deadline_seconds=60)
        outcome=j.Outcome(0,"SUCCEEDED",0,lines)
        emitted=[]
        with patch.object(j,"load_config",return_value=f.cfg()), \
             patch.object(j,"run_job",return_value=outcome) as dispatch, \
             patch.object(j,"_air02_execution",return_value=(object(),object())), \
             patch.object(j,"_resource_admission",return_value=(object(),{})), \
             patch.object(j,"emit",side_effect=emitted.append):
            try:
                code=j.cmd_run(args,env,object(),j.StopFlag())
            except j.UsageError:
                return "refused",dispatch.call_count,emitted,None
            return code,dispatch.call_count,emitted,dispatch.call_args.args[2]

    def test_zero_exit_without_unique_matching_receipt_is_failure(self):
        line="AIR02_GOLD_RESULT "+json.dumps(receipt())
        for lines in ([],[line,line],["AIR02_GOLD_RESULT {}"]):
            code,calls,emitted,_=self.exercise(lines)
            self.assertNotEqual(code,0)
            self.assertEqual(emitted[0]["classification"],"CONTRACT_VIOLATION")
        code,calls,emitted,job=self.exercise([line])
        self.assertEqual((code,calls),(0,1))
        self.assertEqual(job.service,"dbt")
        self.assertEqual(job.command,("/app/infra/airflow/jobs/air02_gold.py",))
        self.assertEqual(dict(job.env)["AIR02_EXECUTION_ID"],UUID)

    def test_no_admission_or_wrong_task_refuses_before_dispatch(self):
        self.assertEqual(self.exercise([],admitted="0")[:2],("refused",0))
        self.assertEqual(self.exercise([],task="download_trip_history")[:2],("refused",0))


if __name__=='__main__':unittest.main()
