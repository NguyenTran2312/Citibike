"""Pure Gate-A binding guards: rejected evidence performs zero Docker calls."""
import copy
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

PATH=Path(__file__).resolve().parents[2]/"tests/integration/air02_scheduler_matrix.py"
spec=importlib.util.spec_from_file_location("air02_matrix_guard_target",PATH)
matrix=importlib.util.module_from_spec(spec)
spec.loader.exec_module(matrix)

class GateAGuards(unittest.TestCase):
    def test_missing_corrupt_stale_unmet_or_escaped_proof_never_calls_docker(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            artifact=root/"checkpoint.json"; artifact.write_text("{}")
            source={"owned.py":"a"*64}
            base={"contract_version":1,"verdict":"PASS","approved_for_scheduler_matrix":True,
                  "project":"owned-itest","source_files":source,"images":{},
                  "checks":{name:{"verdict":"PASS","artifact":artifact.name,
                                   "sha256":matrix.sha(artifact)} for name in matrix.CHECKS}}
            for case in ("missing","corrupt","wrongsource","unmet","missingcheck","escape","tamper"):
                proof=copy.deepcopy(base); path=root/"gate-a.json"
                if path.exists(): path.unlink()
                if case=="wrongsource": proof["source_files"]={"old.py":"b"*64}
                if case=="unmet": proof["checks"]["d7"]["verdict"]="BLOCKED"
                if case=="missingcheck": del proof["checks"]["d7"]
                if case=="escape": proof["checks"]["d7"]["artifact"]="../outside.json"
                if case=="tamper": proof["checks"]["d7"]["sha256"]="c"*64
                if case!="missing": path.write_text("{" if case=="corrupt" else json.dumps(proof))
                args=SimpleNamespace(project="owned-itest",gate_a_evidence=path,output=root)
                with self.subTest(case=case), patch.object(matrix,"manifest",return_value=source), \
                        patch.object(matrix.subprocess,"run") as run, \
                        patch.object(matrix.subprocess,"Popen") as popen:
                    with self.assertRaises((RuntimeError,ValueError,OSError)):
                        matrix.Driver(args).preflight()
                    run.assert_not_called(); popen.assert_not_called()

    def test_current_bound_evidence_passes_pure_validation_only(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); artifact=root/"checkpoint.json"; artifact.write_text("{}")
            source={"owned.py":"a"*64}
            value={"contract_version":1,"verdict":"PASS","approved_for_scheduler_matrix":True,
                   "project":"owned-itest","source_files":source,
                   "checks":{name:{"verdict":"PASS","artifact":artifact.name,
                                    "sha256":matrix.sha(artifact)} for name in matrix.CHECKS}}
            path=root/"gate-a.json"; path.write_text(json.dumps(value))
            with patch.object(matrix,"manifest",return_value=source), \
                    patch.object(matrix.subprocess,"run") as run, \
                    patch.object(matrix.subprocess,"Popen") as popen:
                self.assertEqual(matrix.validate_gate_a(path,"owned-itest"),value)
                run.assert_not_called(); popen.assert_not_called()


    def test_inspect_secrets_never_enter_any_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); secret="injected-never-archive-this-password"
            rows=[{"Id":"owned-id","Image":"sha256:image","Config":{
                "Env":["POSTGRES_PASSWORD="+secret],
                "Labels":{"com.docker.compose.project":"owned-itest","secret-label":secret}},
                "State":{"Running":True},"Mounts":[],"OtherSecret":secret}]
            proc=SimpleNamespace(returncode=0,stdout=json.dumps(rows),stderr=secret)
            driver=matrix.Driver(SimpleNamespace(output=root))
            with patch.object(matrix.subprocess,"run",return_value=proc):
                raw=driver.cmd(["docker","inspect","owned-id"])
            self.assertIn(secret,raw)
            for artifact in root.iterdir():
                self.assertNotIn(secret,artifact.read_text(),artifact.name)

    def test_internal_clear_is_blocked_before_airflow_import_or_db(self):
        for mode in ("clear-all","clear-producer"):
            with self.subTest(mode=mode), self.assertRaisesRegex(RuntimeError,"BLOCKED"):
                matrix.inside(mode,"manual__air02_matrix_guess")

    def test_fault_mode_requires_exact_readonly_shim_mount(self):
        mount={"Type":"bind","Source":str(matrix.ROOT/"infra/airflow/dags"),
               "Destination":"/opt/airflow/dags","RW":False}
        matrix.validate_dag_mount([mount],"happy-replay")
        with self.assertRaises(RuntimeError):
            matrix.validate_dag_mount([mount],"fail-download65")
        mount["Source"]=str(matrix.ROOT/"tests/integration/air02_dags")
        matrix.validate_dag_mount([mount],"fail-download65")
        mount["RW"]=True
        with self.assertRaises(RuntimeError):
            matrix.validate_dag_mount([mount],"fail-download65")

    def test_active_parsed_fault_command_must_match(self):
        operator=SimpleNamespace(bash_command="exec python3 production_writer.py")
        dag=SimpleNamespace(task_ids=matrix.TASKS,get_task=lambda task:operator)
        with self.assertRaises(RuntimeError):
            matrix.validate_fault_signature(dag,"fail-download65")
        operator.bash_command=matrix.controlled_fault_command("fail-download65")
        matrix.validate_fault_signature(dag,"fail-download65")

    def test_uncertain_unpause_is_tracked_before_dispatch(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=matrix.Driver(SimpleNamespace(output=Path(directory)))
            driver.scheduler="owned"; driver.revalidate=lambda:None
            driver.handshake=lambda run_id=None:{}
            with patch.object(driver,"cmd",side_effect=TimeoutError("uncertain")):
                with self.assertRaises(TimeoutError):
                    driver.pause(False)
            self.assertTrue(driver.unpaused)

    def test_current_launcher_retag_or_config_drift_blocks_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=matrix.Driver(SimpleNamespace(output=Path(directory),scenario="happy-replay"))
            driver.bound_source={"owned.py":"a"*64}
            driver.launcher_identity={"image":"original"}
            with patch.object(matrix,"manifest",return_value=driver.bound_source),                     patch.object(driver,"remote",return_value={"image":"retagged"}),                     self.assertRaises(RuntimeError):
                driver.revalidate()


    def dispatch_fixture(self):
        import sys
        sys.path.insert(0,str(matrix.ROOT/"infra/airflow/launcher"))
        import air02_contracts as contracts
        def stamp(second):
            return "2026-03-01T00:00:%02d+00:00"%second
        rows={task:{"state":"upstream_failed"} for task in matrix.TASKS}
        envelopes={}
        for task,start,end in ((matrix.TASKS[0],1,5),(matrix.TASKS[1],6,20),
                               (matrix.TASKS[2],21,40)):
            producer={"dag_id":matrix.DAG,"run_id":"run","task_id":task,"map_index":-1,
                      "try_number":1,"ti_start_date":stamp(start),
                      "execution_id":"11111111-1111-4111-8111-111111111111"}
            deps=contracts.PRODUCER_DEPENDENCIES[task]
            value={"contract_version":2,"producer":producer,"result":{"job_id":"job"},
                   "consumes":{dep:contracts.result_ref(envelopes[dep]) for dep in deps}}
            envelopes[task]=value
            rows[task]={"state":"success","start":stamp(start),"end":stamp(end),
                        "try_number":1,"execution":producer,"result":value}
        records={"job":{"attrs":{"org.citibike.airflow.run_id":"run",
                                 "org.citibike.airflow.task_id":matrix.TASKS[2]},
                        "events":{"create":matrix.timestamp_ns(stamp(25)),
                                  "start":matrix.timestamp_ns(stamp(26)),
                                  "die":matrix.timestamp_ns(stamp(35))}}}
        return records,[{"run_id":"run","tasks":rows}]

    def test_controlled_dispatch_requires_producer_success_before_create(self):
        records,snapshots=self.dispatch_fixture()
        self.assertEqual(matrix.validate_dispatch(records,snapshots),
                         {"job":("run","download_trip_history")})
        # All final states remain SUCCESS and the single writer never overlaps
        # another. A later producer SUCCESS must still reject early dispatch.
        snapshots[0]["tasks"][matrix.TASKS[1]]["end"]="2026-03-01T00:00:30+00:00"
        with self.assertRaisesRegex(RuntimeError,"before required producer SUCCESS"):
            matrix.validate_dispatch(records,snapshots)

    def test_controlled_dispatch_rejects_wrong_consumed_digest(self):
        records,snapshots=self.dispatch_fixture()
        snapshots[0]["tasks"][matrix.TASKS[2]]["result"]["consumes"][matrix.TASKS[1]]["sha256"]="0"*64
        with self.assertRaisesRegex(RuntimeError,"exact current producer UUID/digest"):
            matrix.validate_dispatch(records,snapshots)


    def test_cleanup_attempts_pause_even_if_pause_observation_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=matrix.Driver(SimpleNamespace(output=Path(directory)))
            driver.scheduler="owned"; driver.unpaused=True; driver.runs=["pending-owned-run"]
            driver.handshake=lambda run_id=None:{}; driver.revalidate=lambda:None
            with patch.object(driver,"remote",side_effect=[RuntimeError("read failed"),{"paused":True}]),                     patch.object(driver,"cmd",return_value="") as command:
                self.assertIsNone(driver.close())
            command.assert_called_once_with(
                ["docker","exec","owned","airflow","dags","pause",matrix.DAG])
            self.assertFalse(driver.unpaused)
            self.assertEqual(driver.runs,["pending-owned-run"])

    def desktop_mount_fixture(self):
        mount={"Type":"bind","Source":"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/"+"a"*64,
               "Destination":str(matrix.ROOT),"RW":False}
        resolved={"type":"bind","source":str(matrix.ROOT),"target":str(matrix.ROOT),"read_only":True}
        identity={"daemon_id":"owned-desktop-daemon","platform":"docker-desktop"}
        info={"ID":"owned-desktop-daemon","OperatingSystem":"Docker Desktop","OSType":"linux"}
        return mount,resolved,identity,info

    def test_desktop_bridge_needs_independent_platform_source_and_content(self):
        mount,resolved,identity,info=self.desktop_mount_fixture()
        mapping=matrix.verify_repository_mount([mount],resolved,identity,info,True)
        self.assertEqual(mapping["verification"],"docker-desktop-bridge")
        self.assertEqual(mapping["observed_bind"]["Source"],mount["Source"])
        self.assertEqual(mapping["resolved_compose_bind"]["source"],str(matrix.ROOT))

    def test_unknown_or_writable_wrong_destination_or_content_blocks_bridge(self):
        import copy
        for case in ("unknownsource","shorttoken","otherdistro","writable","wrongdestination",
                     "wrongdaemon","nativeplatform","unknownplatform","wrongos","wrongostype",
                     "resolvedsource","resolvedwritable","resolvedtype","contentdrift"):
            mount,resolved,identity,info=self.desktop_mount_fixture()
            if case=="unknownsource": mount["Source"]="/some/unknown/source"
            if case=="shorttoken": mount["Source"]=mount["Source"][:-1]
            if case=="otherdistro": mount["Source"]=mount["Source"].replace("Ubuntu","unbound-distro")
            if case=="writable": mount["RW"]=True
            if case=="wrongdestination": mount["Destination"]="/wrong"
            if case=="wrongdaemon": info["ID"]="different"
            if case=="nativeplatform": identity["platform"]="linux"
            if case=="unknownplatform": identity.pop("platform")
            if case=="wrongos": info["OperatingSystem"]="Linux"
            if case=="wrongostype": info["OSType"]="windows"
            if case=="resolvedsource": resolved["source"]="/different"
            if case=="resolvedwritable": resolved["read_only"]=False
            if case=="resolvedtype": resolved["type"]="volume"
            with self.subTest(case=case),self.assertRaises(RuntimeError):
                matrix.verify_repository_mount([mount],resolved,identity,info,case!="contentdrift")

    def test_native_repository_source_still_needs_exact_ro_compose_and_content(self):
        mount,resolved,identity,info=self.desktop_mount_fixture()
        mount["Source"]=str(matrix.ROOT)
        self.assertEqual(matrix.verify_repository_mount([mount],resolved,{}, {},True)["verification"],
                         "direct-bind")
        with self.assertRaises(RuntimeError):
            matrix.verify_repository_mount([mount],resolved,{}, {},False)

    def plan_proof(self,scenario="happy-replay"):
        months=["2026-03","2026-10","2026-03"] if scenario=="happy-replay" else ["2026-03"]
        return {"scenario_plans":{scenario:{"dag_id":matrix.DAG,"runs":[
            {"run_id":"manual__air02_matrix_exact_%02d"%i,"month":month}
            for i,month in enumerate(months)]}}}

    def test_exact_plan_rejects_duplicate_ids_wrong_month_and_foreign_dag(self):
        valid=self.plan_proof()
        self.assertEqual([x["month"] for x in matrix.validate_plan(valid,"happy-replay")["runs"]],
                         ["2026-03","2026-10","2026-03"])
        for case in ("duplicate","month","dag","missing"):
            value=copy.deepcopy(valid)
            plan=value["scenario_plans"]["happy-replay"]
            if case=="duplicate": plan["runs"][2]["run_id"]=plan["runs"][0]["run_id"]
            if case=="month": plan["runs"][2]["month"]="2026-11"
            if case=="dag": plan["dag_id"]="foreign"
            if case=="missing": plan["runs"].pop()
            with self.subTest(case=case),self.assertRaises(RuntimeError):
                matrix.validate_plan(value,"happy-replay")

    def test_fixed_fault_file_order_rejects_arbitrary_extra_or_missing_overlay(self):
        common=matrix.deployment_files("happy-replay")
        fault=matrix.deployment_files("fail-download65")
        matrix.validate_deployment_files(common,"happy-replay")
        matrix.validate_deployment_files(fault,"fail-download65")
        for files,scenario in ((common,"fail-download65"),(fault,"happy-replay"),
                               (common+["arbitrary.yml"],"happy-replay"),
                               (list(reversed(fault)),"fail-download65")):
            with self.subTest(files=files),self.assertRaises(RuntimeError):
                matrix.validate_deployment_files(files,scenario)

    def test_host_bound_proof_mismatch_allows_zero_mutations(self):
        with tempfile.TemporaryDirectory() as directory:
            args=SimpleNamespace(output=Path(directory),project="owned-itest",
                                 scenario="happy-replay",gate_a_evidence=Path(directory)/"gate-a.json")
            driver=matrix.Driver(args)
            with patch.object(matrix,"authorization_binding",return_value={"proof_sha256":"host"}), \
                    patch.object(driver,"remote",return_value={"proof_sha256":"different-bound"}), \
                    patch.object(driver,"revalidate") as deployment, \
                    patch.object(driver,"cmd") as mutation:
                for action in ("trigger","unpause","pause"):
                    with self.subTest(action=action),self.assertRaises(RuntimeError):
                        driver.mutate(["never-dispatch"],action)
                deployment.assert_not_called(); mutation.assert_not_called()

    def test_public_clear_stays_blocked_before_airflow_or_db_access(self):
        for mode in ("clear-all","clear-producer"):
            with self.subTest(mode=mode),self.assertRaisesRegex(RuntimeError,"BLOCKED"):
                matrix.inside(mode,"manual__air02_matrix_exact_01","happy-replay")

    def test_non_matrix_unpaused_dag_ids_never_escape_the_idle_guard(self):
        rows=[SimpleNamespace(dag_id="airflow",is_paused=False),
              SimpleNamespace(dag_id="python3",is_paused=False),
              SimpleNamespace(dag_id=matrix.DAG,is_paused=False),
              SimpleNamespace(dag_id="another",is_paused=True)]
        self.assertEqual(matrix.unsafe_unpaused_dags(rows),["airflow","python3"])

    def test_local_infrastructure_early_start_rejected_even_if_later_green(self):
        import sys
        sys.path.insert(0,str(matrix.ROOT/"infra/airflow/launcher"))
        import air02_contracts as contracts
        records,snapshots=self.dispatch_fixture()
        rows=snapshots[0]["tasks"]
        infra=rows["check_infrastructure"]
        infra["start"]="2026-03-01T00:00:04+00:00"
        infra["result"]["producer"]["ti_start_date"]=infra["start"]
        rows["download_trip_history"]["result"]["consumes"]["check_infrastructure"]=contracts.result_ref(infra["result"])
        with self.assertRaisesRegex(RuntimeError,"local/child task started before"):
            matrix.validate_dispatch(records,snapshots)

    def test_command_timeout_keeps_elapsed_measurement_without_raw_diagnostic(self):
        import subprocess
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); driver=matrix.Driver(SimpleNamespace(output=root))
            with patch.object(matrix.subprocess,"run",side_effect=subprocess.TimeoutExpired(["owned"],120)):
                with self.assertRaises(subprocess.TimeoutExpired):
                    driver.cmd(["owned"])
            value=json.loads((root/"command-0001.measurement.json").read_text())
            self.assertEqual(value["outcome"],"TimeoutExpired")
            self.assertEqual(value["timeout_seconds"],120)
            self.assertGreaterEqual(value["elapsed_seconds"],0)


    def test_actual_host_bound_proof_byte_difference_blocks_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); artifact=root/"checkpoint.json"; artifact.write_text("{}")
            source={"owned.py":"a"*64}
            proof={"contract_version":1,"verdict":"PASS","approved_for_scheduler_matrix":True,
                   "controlled_no_concurrent_operator_changes":True,
                   "project":"owned-itest","source_files":source,
                   "checks":{name:{"verdict":"PASS","artifact":artifact.name,"sha256":matrix.sha(artifact)}
                             for name in matrix.CHECKS},
                   "scenario_plans":self.plan_proof()["scenario_plans"]}
            path=root/"gate-a.json"; path.write_text(json.dumps(proof))
            other=root/"different-bound.json"; other.write_text(json.dumps(dict(proof,revision="other")))
            args=SimpleNamespace(output=root,project="owned-itest",scenario="happy-replay",gate_a_evidence=path)
            driver=matrix.Driver(args)
            with patch.object(matrix,"manifest",return_value=source):
                bound=matrix.authorization_binding(other,args.project,args.scenario)
                with patch.object(driver,"remote",return_value=bound), \
                        patch.object(driver,"cmd") as mutation, \
                        patch.object(driver,"revalidate") as deployment:
                    with self.assertRaisesRegex(RuntimeError,"host Gate A proof differs"):
                        driver.mutate(["never-dispatch"],"trigger")
                    deployment.assert_not_called(); mutation.assert_not_called()

    def test_trino_ti_cannot_start_early_and_be_accepted_after_later_gate_success(self):
        import sys
        sys.path.insert(0,str(matrix.ROOT/"infra/airflow/launcher"))
        import air02_contracts as contracts
        rows={task:{"state":"upstream_failed"} for task in matrix.TASKS}
        envelopes={}; records={}
        def stamp(second): return "2026-03-01T00:00:%02d+00:00"%second if second<60 else "2026-03-01T00:01:%02d+00:00"%(second-60)
        for index,task in enumerate(matrix.TASKS[:-1]):
            start=index*10+1; end=start+8
            producer={"dag_id":matrix.DAG,"run_id":"run","task_id":task,"map_index":-1,
                      "try_number":1,"ti_start_date":stamp(start),
                      "execution_id":"11111111-1111-4111-8111-111111111111"}
            value={"contract_version":2,"producer":producer,"result":{"job_id":task},
                   "consumes":{dep:contracts.result_ref(envelopes[dep])
                               for dep in contracts.PRODUCER_DEPENDENCIES[task]}}
            envelopes[task]=value
            rows[task]={"state":"success","try_number":1,"start":stamp(start),"end":stamp(end),
                        "execution":producer,"result":value}
            if task in matrix.TASKS[2:6]:
                records[task]={"attrs":{"org.citibike.airflow.run_id":"run",
                                       "org.citibike.airflow.task_id":task},
                               "events":{"create":matrix.timestamp_ns(stamp(start+2)),
                                         "start":matrix.timestamp_ns(stamp(start+3)),
                                         "die":matrix.timestamp_ns(stamp(end-1))}}
        snapshot={"run_id":"run","tasks":rows}
        self.assertEqual(len(matrix.validate_dispatch(records,[snapshot])),4)
        rows["check_trino_readiness"]["start"]=stamp(58)
        rows["check_trino_readiness"]["result"]["producer"]["ti_start_date"]=stamp(58)
        with self.assertRaisesRegex(RuntimeError,"local/child task started before"):
            matrix.validate_dispatch(records,[snapshot])


    def idle_query_seam(self,active=1,foreign_unpaused=True):
        from contextlib import nullcontext
        from unittest.mock import Mock
        dag_model=object()
        # No DagRun.dag_id is provided: adding a target-only predicate to the
        # real idle branch will fail this seam instead of hiding other runs.
        dag_run=SimpleNamespace(state=SimpleNamespace(in_=lambda states:("global-states",tuple(states))))
        target=SimpleNamespace(dag_id=matrix.DAG,is_paused=True)
        foreign=SimpleNamespace(dag_id="foreign-workflow",is_paused=not foreign_unpaused)
        target_query=Mock(); target_query.filter_by.return_value.one_or_none.return_value=target
        target_query.all.return_value=[target,foreign]
        run_query=Mock(); run_query.filter.return_value.count.return_value=active
        session=Mock()
        session.query.side_effect=lambda model:target_query if model is dag_model else run_query
        metadata=(dag_model,dag_run,lambda:nullcontext(session))
        value=matrix.inside("idle",None,metadata=metadata)
        run_query.filter.assert_called_once_with(("global-states",("queued","running")))
        run_query.filter_by.assert_not_called()
        target_query.all.assert_called_once_with()
        return value

    def test_actual_idle_query_path_sees_global_runs_and_other_unpaused_models(self):
        value=self.idle_query_seam()
        self.assertEqual(value,{"paused":True,"active_runs":1,
                                "unsafe_unpaused_dags":["foreign-workflow"]})
        with self.assertRaises(RuntimeError):
            matrix.require_initial_idle(value)

    def test_idle_cleanup_read_still_reports_paused_with_own_active_run(self):
        value=self.idle_query_seam(active=1,foreign_unpaused=False)
        self.assertIs(value["paused"],True)
        self.assertEqual(value["active_runs"],1)
        self.assertEqual(value["unsafe_unpaused_dags"],[])
        with tempfile.TemporaryDirectory() as directory:
            driver=matrix.Driver(SimpleNamespace(output=Path(directory)))
            driver.unpaused=True
            with patch.object(driver,"remote",return_value=value), \
                    patch.object(driver,"mutate") as mutation:
                self.assertIsNone(driver.close())
                mutation.assert_not_called()
        clean=self.idle_query_seam(active=0,foreign_unpaused=False)
        matrix.require_initial_idle(clean)


    def controlled_failure_fixture(self,scenario):
        import sys
        sys.path.insert(0,str(matrix.ROOT/"infra/airflow/launcher"))
        import air02_contracts as contracts
        records,snapshots=self.dispatch_fixture()
        value=snapshots[0]; selected=matrix.FAIL[scenario]
        if selected not in ("validate_parameters","download_trip_history"):
            raise AssertionError("fixture covers those two independent execution paths")
        index=matrix.TASKS.index(selected)
        for task in matrix.TASKS[index:]:
            value["tasks"][task]["state"]="failed" if task in (selected,"pipeline_summary") else "upstream_failed"
        row=value["tasks"][selected]; row["result"]=None
        value["state"]="failed"; value["lineage"]={"verdict":"STALE"}
        producer=row["execution"]
        marker={key:producer[key] for key in ("dag_id","run_id","task_id","try_number","execution_id")}
        marker["scenario"]=scenario
        if scenario=="summary-failure": marker["fault"]="controlled-validation-exception"
        else: marker["exit_code"]=65
        evidence={"path":"/opt/airflow/logs/dag_id="+matrix.DAG+"/run_id=run/task_id="+selected+"/attempt=1.log",
                  "sha256":"a"*64,"marker_payloads":[marker],
                  "exit_codes":[] if scenario=="summary-failure" else [65],
                  "sentinels":[matrix.VALIDATION_SENTINEL] if scenario=="summary-failure" else [],
                  "prerequisite_refs":{dep:contracts.result_ref(value["tasks"][dep]["result"])
                                       for dep in contracts.PRODUCER_DEPENDENCIES[selected]}}
        return value,evidence

    def test_actual_fault_exercise_rejects_failed_state_with_wrong_cause(self):
        for scenario in ("fail-download65","summary-failure"):
            with tempfile.TemporaryDirectory() as directory:
                value,evidence=self.controlled_failure_fixture(scenario)
                evidence["marker_payloads"]=[]
                driver=matrix.Driver(SimpleNamespace(output=Path(directory),scenario=scenario))
                with patch.object(driver,"trigger",return_value=("run",value)), \
                        patch.object(driver,"remote",return_value=evidence) as actual_log:
                    with self.assertRaisesRegex(RuntimeError,"marker missing"):
                        driver.exercise()
                    actual_log.assert_called_once_with("fault-log","run")
                self.assertFalse((Path(directory)/"controlled-fault-witness.json").exists())

    def test_controlled_fault_evidence_requires_exact_exit_uuid_and_prerequisites(self):
        value,evidence=self.controlled_failure_fixture("fail-download65")
        self.assertTrue(matrix.verify_controlled_failure(value,"fail-download65",evidence)["verified"])
        for bad in ("wrongexit","staleuuid","missingmarker","failedprerequisite","staleprerequisite","wronglog","noexit"):
            snapshot=copy.deepcopy(value); proof=copy.deepcopy(evidence)
            if bad=="wrongexit": proof["exit_codes"]=[67]
            if bad=="staleuuid": proof["marker_payloads"][0]["execution_id"]="22222222-2222-4222-8222-222222222222"
            if bad=="missingmarker": proof["marker_payloads"]=[]
            if bad=="failedprerequisite": snapshot["tasks"]["check_infrastructure"]["state"]="failed"
            if bad=="staleprerequisite": snapshot["tasks"]["check_infrastructure"]["execution"]={"old":True}
            if bad=="wronglog": proof["path"]=proof["path"].replace("attempt=1","attempt=2")
            if bad=="noexit": proof["exit_codes"]=[]
            with self.subTest(bad=bad),self.assertRaises(RuntimeError):
                matrix.verify_controlled_failure(snapshot,"fail-download65",proof)

    def test_summary_fault_requires_actual_python_exception_sentinel(self):
        value,evidence=self.controlled_failure_fixture("summary-failure")
        self.assertTrue(matrix.verify_controlled_failure(value,"summary-failure",evidence)["verified"])
        evidence["sentinels"]=[]
        with self.assertRaisesRegex(RuntimeError,"fail_validation exception sentinel"):
            matrix.verify_controlled_failure(value,"summary-failure",evidence)

    def test_fixed_bash_fault_source_has_unique_marker_and_no_external_command_input(self):
        import ast,shlex
        for scenario,exit_code in (("fail-download65",65),("fail-bronze67",67),("fail-silver68",68)):
            argv=shlex.split(matrix.controlled_fault_command(scenario))
            self.assertEqual(argv[:3],["exec","python3","-c"])
            tree=ast.parse(argv[3])
            self.assertIn(matrix.FAULT_PREFIX,argv[3])
            self.assertEqual(len([node for node in ast.walk(tree) if isinstance(node,ast.Raise)]),1)
            self.assertIn("SystemExit("+str(exit_code)+")",argv[3])

if __name__=="__main__": unittest.main()
