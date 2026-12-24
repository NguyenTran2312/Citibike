"""Pure timing-oracle and scope guards; never invokes Docker or Airflow."""
import importlib.util,json,tempfile,unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

spec=importlib.util.spec_from_file_location("timing_target",Path(__file__).with_name("air02_timing.py"))
timing=importlib.util.module_from_spec(spec); spec.loader.exec_module(timing)

class TimingGuards(unittest.TestCase):
    def test_compose_uses_exact_absolute_files_from_foreign_working_directory(self):
        import os
        original=Path.cwd()
        with tempfile.TemporaryDirectory() as directory:
            driver=timing.Timing(SimpleNamespace(project="owned-itest"))
            try:
                os.chdir(directory)
                argv=driver.compose()
            finally:
                os.chdir(original)
        files=[argv[index+1] for index,value in enumerate(argv) if value=="-f"]
        self.assertEqual(files,[str(timing.ROOT/file) for file in timing.FILES])
        self.assertEqual(len(files),6)
        self.assertTrue(all(Path(file).is_absolute() for file in files))
        self.assertEqual(argv[:6],["docker","compose","-p","owned-itest","--project-directory",str(timing.ROOT)])
        self.assertEqual(argv[-4:],["--profile","airflow","--profile","tools"])

    def test_missing_scope_stops_before_docker(self):
        with tempfile.TemporaryDirectory() as directory:
            args=SimpleNamespace(output=Path(directory),owner_scope_proof=Path(directory)/"missing",project="owned-itest")
            with patch.object(timing.subprocess,"run") as run:
                with self.assertRaises(OSError): timing.Timing(args).preflight()
                run.assert_not_called()

    def test_metadata_mutation_needs_readonly_authorization_before_import(self):
        with patch.object(timing.os,"statvfs",return_value=SimpleNamespace(f_flag=0)):
            for mode in ("clear","prepare","release"):
                with self.subTest(mode=mode),self.assertRaisesRegex(RuntimeError,"read-only"):
                    timing.inside(mode,"air02_timing_clear_running","manual__air02_timing_untrusted")

    def fixture(self,root,overlap=False,missing=False):
        driver=timing.Timing(SimpleNamespace(output=root,project="owned-itest",case="inner-deadline"))
        driver.dag="air02_timing_inner_deadline"; driver.run="manual__air02_timing_fixture"
        driver.baseline=[]; driver.pending_job=None
        values=[]; events=[]
        for index in range(2 if overlap else 1):
            name="job-%d"%index
            values.append({"project":"owned-itest","job_id":name})
            attrs={"com.docker.compose.oneoff":"True","org.citibike.airflow.dag_id":driver.dag,
                   "org.citibike.airflow.run_id":driver.run,"org.citibike.airflow.task_id":timing.TASK,"name":name}
            for action,second,sig in (("create",0,None),("start",1,None),("kill",2,"15"),
                                      ("kill",32,"9"),("die",33,None)):
                if missing and action=="die": continue
                event={"Action":action,"timeNano":(second+index)*1000000000,
                       "Actor":{"Attributes":dict(attrs)}}
                if sig: event["Actor"]["Attributes"]["signal"]=sig
                events.append(event)
        (root/"events.jsonl").write_text("\n".join(json.dumps(e) for e in events))
        return driver,values

    def test_incomplete_lifecycle_never_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            driver,values=self.fixture(Path(directory),missing=True)
            with self.assertRaises(RuntimeError): driver.oracle(values)

    def test_overlap_never_passes_despite_complete_signals(self):
        with tempfile.TemporaryDirectory() as directory:
            driver,values=self.fixture(Path(directory),overlap=True)
            with self.assertRaisesRegex(RuntimeError,"overlap"): driver.oracle(values)

    def test_single_complete_stop_has_measured_g30_witness(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); driver,values=self.fixture(root)
            driver.oracle(values)
            result=json.loads((root/"signal-oracle.json").read_text())
            self.assertTrue(result["zero_replacement_overlap"])
            self.assertEqual(len(result["intervals"]),1)


    def test_bound_host_proof_mismatch_prevents_each_mutation_route(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            args=SimpleNamespace(output=root,project="owned-itest",case="inner-deadline",
                                 owner_scope_proof=root/"timing-scope.json")
            driver=timing.Timing(args); driver.scheduler="owned"
            driver.dag="air02_timing_inner_deadline"; driver.run="manual__air02_timing_guard"
            host={"proof_sha256":"a"*64}; bound={"proof_sha256":"b"*64}
            with patch.object(timing,"authorization_binding",return_value=host),                     patch.object(driver,"remote",return_value=bound),                     patch.object(driver,"revalidate") as identity,                     patch.object(driver,"cmd") as command:
                for argv in (["docker","exec","owned","airflow","dags","trigger",driver.dag],
                             ["docker","exec","owned","airflow","dags","unpause",driver.dag],
                             ["docker","exec","owned","python3","air01_af.py","mark-failed"],
                             ["docker","compose","run","air01-probe"]):
                    with self.subTest(argv=argv),self.assertRaises(RuntimeError):
                        driver.mutate(argv,"guard-test")
                command.assert_not_called(); identity.assert_not_called()

    def test_command_measurements_include_failure_or_timeout(self):
        import subprocess
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); driver=timing.Timing(SimpleNamespace(output=root))
            with patch.object(timing.subprocess,"run",side_effect=subprocess.TimeoutExpired(["owned-read"],.1)):
                with self.assertRaises(subprocess.TimeoutExpired):
                    driver.cmd(["owned-read"],timeout=.1)
            value=json.loads((root/"command-0001.measurement.json").read_text())
            self.assertEqual(value["timeout_seconds"],.1)
            self.assertEqual(value["outcome"],"TimeoutExpired")
            self.assertGreaterEqual(value["end_monotonic_ns"],value["start_monotonic_ns"])
            self.assertGreaterEqual(value["elapsed_seconds"],0)


    def test_real_host_and_bound_proof_bytes_mismatch_blocks_dispatch(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); artifact=root/"approval.txt"; artifact.write_text("existing Owner conditional timing scope")
            source={"timing.py":"a"*64}; case="inner-deadline"
            dag="air02_timing_inner_deadline"; run="manual__air02_timing_exactcase"
            value={"contract_version":1,"scope":"AIR02_TARGETED_TIMING_ONLY",
                   "authorized":True,"project":"owned-itest","source_files":source,
                   "runs":{case:{"dag_id":dag,"run_id":run}},
                   "approval_artifact":artifact.name,"approval_sha256":timing.sha(artifact)}
            host=root/"timing-scope.json"; host.write_text(json.dumps(value))
            bound=root/"other-proof.json"; bound.write_text(json.dumps(dict(value,revision="different bound bytes")))
            args=SimpleNamespace(output=root,project="owned-itest",case=case,owner_scope_proof=host)
            driver=timing.Timing(args); driver.dag=dag; driver.run=run
            with patch.object(timing,"manifest",return_value=source):
                remote=timing.authorization_binding(bound,args.project,case,dag,run)
                with patch.object(driver,"remote",return_value=remote),                         patch.object(driver,"cmd") as command,                         patch.object(driver,"revalidate") as identity:
                    with self.assertRaisesRegex(RuntimeError,"host proof differs"):
                        driver.mutate(["docker","compose","run","air01-probe"],"create")
                    command.assert_not_called(); identity.assert_not_called()


    def desktop_mount_fixture(self):
        mount={"Type":"bind","Source":"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/"+"a"*64,
               "Destination":str(timing.ROOT),"RW":False}
        resolved={"type":"bind","source":str(timing.ROOT),"target":str(timing.ROOT),"read_only":True}
        identity={"daemon_id":"owned-desktop-daemon","platform":"docker-desktop"}
        info={"ID":"owned-desktop-daemon","OperatingSystem":"Docker Desktop","OSType":"linux"}
        return mount,resolved,identity,info

    def test_desktop_bridge_needs_independent_platform_source_and_content(self):
        mount,resolved,identity,info=self.desktop_mount_fixture()
        mapping=timing.verify_repository_mount([mount],resolved,identity,info,True)
        self.assertEqual(mapping["verification"],"docker-desktop-bridge")
        self.assertEqual(mapping["observed_bind"]["Source"],mount["Source"])
        self.assertEqual(mapping["resolved_compose_bind"]["source"],str(timing.ROOT))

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
                timing.verify_repository_mount([mount],resolved,identity,info,case!="contentdrift")

    def test_native_repository_source_still_needs_exact_ro_compose_and_content(self):
        mount,resolved,identity,info=self.desktop_mount_fixture()
        mount["Source"]=str(timing.ROOT)
        self.assertEqual(timing.verify_repository_mount([mount],resolved,{}, {},True)["verification"],
                         "direct-bind")
        with self.assertRaises(RuntimeError):
            timing.verify_repository_mount([mount],resolved,{}, {},False)


    def test_scheduler_content_drift_after_preflight_blocks_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=timing.Timing(SimpleNamespace(output=Path(directory)))
            driver.source={"owned.py":"a"*64}; driver.identity={"configuration":"bound"}
            def remote(mode):
                return {"owned.py":"b"*64} if mode=="manifest" else driver.identity
            with patch.object(driver,"handshake",return_value={}),                     patch.object(timing,"manifest",return_value=driver.source),                     patch.object(driver,"remote",side_effect=remote),                     patch.object(driver,"cmd") as command:
                with self.assertRaisesRegex(RuntimeError,"host/scheduler source"):
                    driver.mutate(["docker","compose","run","air01-probe"],"create")
                command.assert_not_called()


    def test_scheduler_case_cannot_pass_with_only_original_normal_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            driver,values=self.fixture(Path(directory))
            driver.a.case="scheduler-kill-recreate"
            driver.recovery_action=False; driver.pending_job=None
            with self.assertRaises(RuntimeError):
                driver.oracle(values)

    def test_n2_baseline_does_not_require_current_launcher_before_start(self):
        snap={"state":"queued","try_number":2}
        obs={"containers":[{"Id":"prior1","State":{"Running":True}},
                           {"Id":"prior2","State":{"Running":True}}],"launcher_processes":[]}
        self.assertEqual(timing.current_attempt_phase(snap,obs,{"prior1","prior2"}),"waiting-for-current-attempt")
        obs["containers"].append({"Id":"new","State":{"Running":True}})
        self.assertEqual(timing.current_attempt_phase(snap,obs,{"prior1","prior2"}),"waiting-for-current-pid")

    def test_shape_cannot_exempt_unrelated_dag_with_command_substring_name(self):
        models=[SimpleNamespace(dag_id="airflow",is_paused=False),
                SimpleNamespace(dag_id="python3",is_paused=False)]
        expected={"air02_timing_"+case.replace("-","_") for case in timing.SUPPORTED}
        self.assertEqual(timing.unsafe_unpaused_dags(models,expected),["airflow","python3"])


    def recovery_fixture(self,case):
        dag="air02_timing_"+case.replace("-","_"); run="manual__air02_timing_recoveryfixture"
        pending={"job_id":"old-job","context":{"dag_id":dag,"run_id":run,
                 "task_id":timing.TASK,"try_number":1}}
        witness={"case":case,"old_scheduler_id":"old-scheduler","new_scheduler_id":"new-scheduler",
                 "old_image":"same-image","new_image":"same-image",
                 "old_log_volume":["owned-volume"],"new_log_volume":["owned-volume"],
                 "pending_before":pending,"pending_before_sha256":"a"*64,
                 "pending_after":pending if case=="scheduler-kill-recreate" else None,
                 "pending_after_sha256":"a"*64 if case=="scheduler-kill-recreate" else None,
                 "graceful_quiescent":case=="scheduler-term-recreate",
                 "recovery_release_clear_completed":True}
        def event(actor,action,second,attempt=None,sig=None):
            attrs={}
            if attempt is not None: attrs["org.citibike.airflow.try_number"]=str(attempt)
            if sig: attrs["signal"]=sig
            return {"Action":action,"timeNano":second*1000000000,
                    "Actor":{"ID":actor,"Attributes":attrs}}
        records={}
        for name,attempt,created,start,die in (("old-job",1,0,1,15 if case=="scheduler-term-recreate" else 50),
                                               ("new-job",2,51,52,90)):
            records[name]=[event(name,action,second,attempt) for action,second in
                           (("create",created),("start",start),("die",die))]
        events=[event("old-scheduler","kill",10,sig="9" if case=="scheduler-kill-recreate" else "15"),
                event("old-scheduler","die",20),event("new-scheduler","create",21),
                event("new-scheduler","start",22)]
        return [case,True,"old-job",witness,{"state":"failed","try_number":2},
                records,events,dag,run]

    def test_complete_scheduler_recovery_witnesses_pass_both_signal_paths(self):
        for case in ("scheduler-term-recreate","scheduler-kill-recreate"):
            with self.subTest(case=case):
                value=timing.verify_scheduler_recovery(*self.recovery_fixture(case))
                self.assertTrue(value["verified"])
                self.assertEqual(value["replacement_attempt"],2)
                self.assertEqual(value["replacement_job_id"],"new-job")

    def test_each_missing_scheduler_recovery_witness_rejects(self):
        for case in ("scheduler-term-recreate","scheduler-kill-recreate"):
            for missing in ("action","pendingjob","sameid","volume","image","pendinghash","pendingbytes",
                            "releaseclear","replacementattempt","replacementlifecycle","schedulerstart"):
                args=self.recovery_fixture(case); witness=args[3]
                if missing=="action": args[1]=False
                if missing=="pendingjob": args[2]=None
                if missing=="sameid": witness["new_scheduler_id"]=witness["old_scheduler_id"]
                if missing=="volume": witness["new_log_volume"]=["different-volume"]
                if missing=="image": witness["new_image"]="different-image"
                if missing=="pendinghash": witness["pending_before_sha256"]=None
                if missing=="pendingbytes":
                    if case=="scheduler-kill-recreate": witness["pending_after_sha256"]="b"*64
                    else: witness["graceful_quiescent"]=False
                if missing=="releaseclear": witness["recovery_release_clear_completed"]=False
                if missing=="replacementattempt": args[4]["try_number"]=1
                if missing=="replacementlifecycle": args[5].pop("new-job")
                if missing=="schedulerstart": args[6]=args[6][:-1]
                with self.subTest(case=case,missing=missing),self.assertRaises(RuntimeError):
                    timing.verify_scheduler_recovery(*args)


    def test_failed_ti_with_current_launcher_pid_is_cleanup_not_missing_pid(self):
        snap={"state":"failed","try_number":3}
        obs={"containers":[{"Id":"replacement","State":{"Running":True}}],
             "launcher_processes":[{"argv":["python3","/opt/airflow/launcher/citibike_job.py"],
                                   "context":{"AIRFLOW_CTX_TRY_NUMBER":"3"}}]}
        self.assertEqual(timing.current_attempt_phase(snap,obs,set()),"current-cleanup")


class CompletionEvidenceTests(unittest.TestCase):
    def fixture(self,root,attempts=1):
        dag="air02_timing_execution_timeout"; run="manual__air02_timing_durable_fixture"
        selectors=timing.completion_selectors("owned-itest",root/"launcher",dag,run,attempts,root/"tasks")
        sources=[]; events=[]
        for selector in selectors:
            value={"job":"probe","job_id":selector["job_id"],"project":"owned-itest",
                   "service":"air01-probe","launcher_exit":67,"classification":"CANCELLED_STOPPED",
                   "started_at":"2026-12-20T00:00:00+00:00","ended_at":"2026-12-20T00:01:00+00:00"}
            text="CITIBIKE_RESULT "+json.dumps(value)+"\n"
            sources.append(dict(selector,kind="persistent",path=selector["persistent_path"],text=text,
                                sha256=timing.hashlib.sha256(text.encode()).hexdigest()))
            attrs={"name":selector["job_id"],"com.docker.compose.project":"owned-itest",
                   "com.docker.compose.service":"air01-probe","org.citibike.job":"probe",
                   "org.citibike.airflow.dag_id":dag,"org.citibike.airflow.run_id":run,
                   "org.citibike.airflow.task_id":timing.TASK,
                   "org.citibike.airflow.try_number":str(selector["attempt"])}
            for action,second in (("create",1),("start",2),("die",59)):
                events.append({"Action":action,"timeNano":1797724800000000000+second*1000000000,
                               "Actor":{"Attributes":dict(attrs)}})
        return selectors,sources,events

    def test_missing_task_stdout_uses_exact_persistent_result_and_deduplicates(self):
        with tempfile.TemporaryDirectory() as directory:
            selectors,sources,events=self.fixture(Path(directory))
            values,proof=timing.completion_results(selectors,sources,events,1)
            self.assertEqual(len(values),1)
            self.assertEqual(proof[0]["sources"][0]["kind"],"persistent")
            duplicate=dict(sources[0],kind="task",path=selectors[0]["task_path"])
            values,proof=timing.completion_results(selectors,sources+[duplicate],events,1)
            self.assertEqual(len(values),1)
            self.assertEqual(len(proof[0]["sources"]),2)

    def test_exact_filesystem_capture_preserves_durable_bytes_and_ignores_unselected_files(self):
        with tempfile.TemporaryDirectory() as directory:
            selectors,sources,events=self.fixture(Path(directory))
            selected=selectors[0]
            durable=Path(selected["persistent_path"]); durable.parent.mkdir(parents=True)
            durable.write_bytes(sources[0]["text"].encode())
            task=Path(selected["task_path"]); task.parent.mkdir(parents=True)
            task.write_text("AIR02_TIMING_TASK actual telemetry before stdout stopped\n")
            # No glob or 'latest successful' fallback may consume this foreign file.
            (durable.parent/"foreign-job.log").write_text("CITIBIKE_RESULT malformed\n")
            capture=timing.read_completion_logs(selectors)
            self.assertNotIn("CITIBIKE_RESULT ",capture["text"])
            values,proof=timing.completion_results(selectors,capture["sources"],events,1)
            self.assertEqual(len(values),1)
            self.assertEqual(proof[0]["sources"][0]["path"],str(durable))
            self.assertEqual(proof[0]["sources"][0]["sha256"],timing.sha(durable))
            durable.write_bytes(b"x"*524289)
            with self.assertRaises(RuntimeError): timing.read_completion_logs(selectors)

    def test_event_free_blocked_result_needs_current_attempt_time_window(self):
        with tempfile.TemporaryDirectory() as directory:
            selectors,sources,_=self.fixture(Path(directory))
            timing.completion_results(selectors,sources,[],1,True,
                "2026-12-20T00:00:00+00:00","2026-12-20T00:01:01+00:00")
            with self.assertRaises(RuntimeError):
                timing.completion_results(selectors,sources,[],1,True,
                    "2026-12-21T00:00:00+00:00","2026-12-21T00:01:01+00:00")

    def test_foreign_conflicting_stale_malformed_and_wrong_attempt_are_rejected(self):
        import copy
        for fault in ("foreign","conflict","stale","malformed","attempt","hash","event"):
            with tempfile.TemporaryDirectory() as directory:
                selectors,sources,events=self.fixture(Path(directory))
                value=json.loads(sources[0]["text"].split(" ",1)[1])
                if fault=="foreign": value["project"]="other-itest"
                if fault=="conflict":
                    sources.append(dict(sources[0],kind="task",path=selectors[0]["task_path"]))
                    value["classification"]="FAILED"
                if fault=="stale": value["ended_at"]="2026-12-19T23:59:00+00:00"
                if fault=="attempt": sources[0]["attempt"]=2
                if fault=="event": events[0]["Actor"]["Attributes"]["org.citibike.airflow.try_number"]="2"
                sources[0]["text"]="CITIBIKE_RESULT "+json.dumps(value)+"\n"
                if fault=="malformed": sources[0]["text"]="CITIBIKE_RESULT broken\n"
                sources[0]["sha256"]=timing.hashlib.sha256(sources[0]["text"].encode()).hexdigest()
                if fault=="hash": sources[0]["sha256"]="f"*64
                with self.subTest(fault=fault),self.assertRaises(RuntimeError):
                    timing.completion_results(selectors,sources,events,1)

    def test_missing_killed_first_result_allowed_but_final_result_mandatory(self):
        with tempfile.TemporaryDirectory() as directory:
            selectors,sources,events=self.fixture(Path(directory),2)
            values,_=timing.completion_results(selectors,sources[1:],events,2)
            self.assertEqual([v["job_id"] for v in values],[selectors[1]["job_id"]])
            with self.assertRaises(RuntimeError):
                timing.completion_results(selectors,sources[:1],events,2)



class DagMountGuards(unittest.TestCase):
    def fixture(self):
        actual={"Type":"bind","Source":"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/"+"e"*64,
                "Destination":"/opt/airflow/dags","RW":False}
        resolved={"type":"bind","source":str(timing.ROOT/"tests/integration/air02_timing_dags"),
                  "target":"/opt/airflow/dags","read_only":True}
        identity={"platform":"docker-desktop","daemon_id":"desktop-owned"}
        info={"ID":"desktop-owned","OperatingSystem":"Docker Desktop","OSType":"linux"}
        expected={"air02_timing.py":"a"*64}
        return [[actual],resolved,"airflow-webserver",identity,info,expected,dict(expected),True]

    def test_known_desktop_bridge_needs_exact_dag_bytes_and_current_ro_mapping(self):
        self.assertEqual(timing.verify_dag_mount(*self.fixture())["verification"],"docker-desktop-bridge")
        for fault in ("changed","extra","rw","unknown","daemon","resolved","init","missingproof"):
            args=self.fixture()
            if fault=="changed":args[6]["air02_timing.py"]="b"*64
            if fault=="extra":args[6]["unexpected.py"]="b"*64
            if fault=="rw":args[0][0]["RW"]=True
            if fault=="unknown":args[0][0]["Source"]="/unknown"
            if fault=="daemon":args[4]["ID"]="other"
            if fault=="resolved":args[1]["source"]="/wrong"
            if fault=="init":args[2]="airflow-init";args[7]=False
            if fault=="missingproof":args[6]=None
            with self.subTest(fault=fault),self.assertRaises(RuntimeError):
                timing.verify_dag_mount(*args)

    def test_exited_init_stays_direct_and_running_services_need_content(self):
        args=self.fixture();args[0][0]["Source"]=args[1]["source"]
        args[2]="airflow-init";args[6]=None;args[7]=False
        self.assertEqual(timing.verify_dag_mount(*args)["verification"],"direct-bind")
        args[2]="airflow-scheduler";args[7]=True
        with self.assertRaises(RuntimeError):timing.verify_dag_mount(*args)

    def test_live_dag_content_guard_is_rechecked_before_any_online_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=timing.Timing(SimpleNamespace(output=Path(directory)))
            driver.source={"owned.py":"a"*64}; driver.identity={"configuration":"bound"}
            with patch.object(driver,"handshake",return_value={}), \
                 patch.object(timing,"manifest",return_value=driver.source), \
                 patch.object(driver,"remote",side_effect=lambda mode:driver.source if mode=="manifest" else driver.identity), \
                 patch.object(driver,"verify_dag_mappings",side_effect=RuntimeError("mounted DAG changed")) as guard, \
                 patch.object(driver,"cmd") as command:
                with self.assertRaisesRegex(RuntimeError,"mounted DAG changed"):
                    driver.mutate(["docker","exec","owned","airflow","dags","trigger"],"trigger")
                guard.assert_called_once_with(driver.identity)
                command.assert_not_called()

    def test_fixed_container_probe_is_standalone_stdlib_and_hashes_complete_manifest(self):
        script=timing.dag_manifest_probe()
        self.assertNotIn(str(timing.ROOT),script)
        self.assertNotIn("sys.path",script)
        definitions=script.rsplit("import json",1)[0]
        namespace={}
        exec(compile(definitions,"<fixed-dag-manifest>","exec"),namespace)
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/"dag.py").write_bytes(b"pass\n")
            self.assertEqual(namespace["dag_file_manifest"](root),timing.dag_file_manifest(root))

    def test_complete_manifest_includes_all_files_and_rejects_symlinks_or_oversize(self):
        import hashlib
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/"dag.py").write_bytes(b"pass\n")
            (root/"nested").mkdir();(root/"nested"/"metadata.json").write_bytes(b"{}")
            value=timing.dag_file_manifest(root)
            self.assertEqual(set(value),{"dag.py","nested/metadata.json"})
            self.assertEqual(value["dag.py"],hashlib.sha256(b"pass\n").hexdigest())
            (root/"link.py").symlink_to(root/"dag.py")
            with self.assertRaises(RuntimeError):timing.dag_file_manifest(root)
            (root/"link.py").unlink();(root/"big.py").write_bytes(b"x"*262145)
            with self.assertRaises(RuntimeError):timing.dag_file_manifest(root)


if __name__=="__main__": unittest.main()
