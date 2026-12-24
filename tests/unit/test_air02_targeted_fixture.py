"""Pure targeted bridge guards; never invokes Airflow, Docker or collectors."""
import copy,importlib.util,json,sys,tempfile,time,unittest,threading,subprocess,os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock,patch
ROOT=Path(__file__).resolve().parents[2]
spec=importlib.util.spec_from_file_location("targeted_fixture_test_target",ROOT/"tests/integration/air02_targeted_fixture.py")
F=importlib.util.module_from_spec(spec); spec.loader.exec_module(F)

class BridgeGuards(unittest.TestCase):
    @staticmethod
    def terminal_idle():
        return {"active_oneoffs": [], "batch_apps": [], "pending_present": False,
                "inflight_tis": [], "owned_processes": [], "unknown_task_pids": [],
                "unknown_process_visibility": [], "process_inventory": [],
                "run_exists": True, "run_state": "failed", "other_active_runs": [],
                "task_states": {name: "failed" for name in F.G.TASKS}, "paused": True}

    @staticmethod
    def never_started_rows():
        return [{"task_id": name, "map_index": -1, "state": None, "pid": None,
                 "job_id": None, "queued_dttm": None, "start_date": None} for name in F.G.TASKS]

    def test_queued_all_none_is_physical_only_and_cleanup_blocks(self):
        idle = self.terminal_idle(); idle.update(run_state="queued",
                task_states={name: None for name in F.G.TASKS}, metadata_terminal=True)
        self.assertTrue(F.physically_stopped(idle))
        self.assertFalse(F.stopped(idle))
        with tempfile.TemporaryDirectory() as directory:
            driver = F.Fixture(SimpleNamespace(output=Path(directory), cleanup_seconds=1))
            driver.triggered = True
            with patch.object(driver, "pause"), patch.object(driver, "remote", side_effect=[
                    {"before_cancel_process_witness": {"owned_processes": []}}, idle]):
                error = driver.cleanup(True)
            self.assertIn("metadata not terminal", error)
            self.assertFalse((Path(directory)/"process-exit-witness.json").exists())
            value = json.loads((Path(directory)/"physical-stop-metadata-pending.json").read_text())
            self.assertTrue(value["physical_stop_confirmed"])
            self.assertFalse(value["metadata_terminal_confirmed"])
            self.assertFalse(value["full_cleanup_confirmed"])

    def test_mixed_scheduled_never_started_requires_cancel_before_manual_finish(self):
        idle = self.terminal_idle(); idle["run_state"] = "running"
        rows = self.never_started_rows(); rows[0]["state"] = "scheduled"
        idle["inflight_tis"] = [rows[0]["task_id"]]
        idle["task_states"] = {r["task_id"]: r["state"] for r in rows}
        with self.assertRaises(RuntimeError): F.manual_finalization_plan(idle, rows)
        rows[0]["state"] = "failed"; idle["inflight_tis"] = []
        idle["task_states"][rows[0]["task_id"]] = "failed"
        self.assertFalse(F.stopped(idle))
        self.assertEqual(set(F.manual_finalization_plan(idle, rows)), set(F.G.TASKS[1:]))
        terminal = self.terminal_idle()
        self.assertTrue(F.cancellation_stopped(terminal, []))

    def test_manual_finalization_rejects_live_unknown_started_and_unpaused(self):
        base = self.terminal_idle(); base["run_state"] = "queued"
        for changed in ({"owned_processes": [{"pid": 9}]}, {"pending_present": True},
                        {"batch_apps": ["app"]}, {"unknown_process_visibility": [99]},
                        {"paused": False}, {"run_state": "success"}, {"other_active_runs": ["foreign"]}):
            with self.subTest(changed=changed), self.assertRaises(RuntimeError):
                F.manual_finalization_plan(dict(base, **changed), self.never_started_rows())
        for key in ("pid", "job_id", "queued_dttm", "start_date"):
            rows = self.never_started_rows(); rows[0][key] = "prior"
            with self.subTest(key=key), self.assertRaises(RuntimeError): F.manual_finalization_plan(base, rows)
        rows = self.never_started_rows(); rows[0]["state"] = "running"
        with self.assertRaises(RuntimeError): F.manual_finalization_plan(base, rows)

    def test_terminal_requires_complete_exact_metadata_and_run(self):
        good = self.terminal_idle(); self.assertTrue(F.metadata_stopped(good))
        for changed in ({"run_state": "running"}, {"run_state": None}, {"task_states": {}},
                        {"task_states": dict(good["task_states"], spark_bronze=None)},
                        {"other_active_runs": ["other"]}, {"run_exists": False}):
            with self.subTest(changed=changed): self.assertFalse(F.metadata_stopped(dict(good, **changed)))
        self.assertFalse(F.metadata_stopped({}))
        self.assertTrue(F.metadata_stopped({"run_exists": False, "run_state": None,
                                          "task_states": {}, "other_active_runs": []}))

    def test_missing_owner_scope_blocks_before_any_docker(self):
        with tempfile.TemporaryDirectory() as directory:
            args=SimpleNamespace(output=Path(directory),scope_proof=Path(directory)/"missing",
                                 project="owned-itest")
            driver=F.Fixture(args)
            with patch.object(driver,"cmd") as command:
                with self.assertRaises(RuntimeError): driver.preflight()
                command.assert_not_called()

    def test_host_bound_scope_mismatch_allows_zero_mutations(self):
        with tempfile.TemporaryDirectory() as directory:
            args=SimpleNamespace(output=Path(directory),scope_proof=Path(directory)/"scope",
                                 project="owned-itest")
            driver=F.Fixture(args); driver.proof={"launcher_identity":{}}
            driver.initial_binding={"sha256":"initial","run":{"run_id":"original"}}
            driver.run_id="original"
            with patch.object(F,"binding",return_value={"sha256":"host"}), \
                    patch.object(driver,"remote",return_value={"sha256":"different"}), \
                    patch.object(driver,"cmd") as command:
                with self.assertRaises(RuntimeError): driver.mutate(["never"],"trigger")
                command.assert_not_called()

    def test_expired_oldest_actual_proof_blocks_refresh_not_false_ready(self):
        from datetime import datetime,timedelta,timezone
        value=F.Refresh(SimpleNamespace())
        value.latest={"expires_at":(datetime.now(timezone.utc)-timedelta(seconds=1)).isoformat()}
        with patch.object(F.subprocess,"Popen") as spawn:
            with self.assertRaisesRegex(RuntimeError,"expired"): value.poll()
            spawn.assert_not_called()

    def test_failed_real_refresh_child_cannot_publish_ready(self):
        with tempfile.TemporaryDirectory() as directory:
            value=F.Refresh(SimpleNamespace()); value.proc=Mock(pid=987)
            value.proc.poll.return_value=1; value.started=time.monotonic()
            value.path=Path(directory)
            with patch.object(F.os,"killpg"),self.assertRaisesRegex(RuntimeError,"actual host physical producer/collector failed"): value.poll()
            self.assertIsNone(value.latest); value.proc is None

    def test_collector_budget_failure_reaps_before_raising(self):
        value=F.Refresh(SimpleNamespace()); child=Mock(); value.proc=child
        value.started=time.monotonic()-181
        with patch.object(F.os,"killpg") as kill:
            with self.assertRaisesRegex(RuntimeError,"180s"): value.poll()
        child.wait.assert_called(); self.assertTrue(kill.called)

    def test_cleanup_requests_normal_owned_cancel_and_retains_unknown(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=F.Fixture(SimpleNamespace(output=Path(directory),cleanup_seconds=1))
            driver.triggered=True; driver.unpaused=True
            driver.refresh=Mock()
            with patch.object(driver,"pause") as pause, \
                    patch.object(driver,"remote",side_effect=[{"not_stop_confirmation":True,"before_cancel_process_witness":{"owned_processes":[]}},
                        {"active_oneoffs":["still-active"],"batch_apps":[],"pending_present":True,"process_inventory":[]}]) as remote, \
                    patch.object(F.time,"monotonic",side_effect=[0,2]):
                error=driver.cleanup(True)
            self.assertIn("unconfirmed",error)
            pause.assert_called_once_with(True)
            self.assertEqual(remote.call_args_list[0].args,("cancel",))
            driver.refresh.close.assert_called_once_with()

    def test_bound_refresh_helper_hash_mismatch_never_imports_or_executes(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); helper=root/"refresh.py"; helper.write_text("raise RuntimeError('must not run')")
            proof={"refresh_helper":{"path":str(helper),"sha256":"0"*64,"function":"refresh"}}
            with patch.object(F,"authorized_binding",return_value=(proof,{"sha256":"bound","run":{"run_id":"original"}})),patch.object(F,"module") as load:
                with self.assertRaisesRegex(RuntimeError,"refresh helper differs"):
                    F.refresh_worker(root/"scope","owned-itest",root,"bound","original")
                load.assert_not_called()

    def roundtrip(self):
        silver={"run_id":"a"*32,"bronze_snapshot_id":"102"}
        before={"refs":{"bronze":"101","silver":"201","audit":"301"}}
        after={"refs":{"bronze":"102","silver":"202","audit":"302"},
               "marks":{"silver":silver,"audit":silver}}
        values={"spark_bronze":{"bronze":{"before_snapshot_id":"101","parent_snapshot_id":"101","snapshot_id":"102"}},
                "spark_silver":{"silver":silver},
                "verify_silver_publication":{"expected":silver,"status":{"silver":{"snapshot_id":"202"},"audit":{"snapshot_id":"302"}}},
                "check_trino_readiness":{"expected_run_id":"a"*32,"bronze_snapshot_id":"102","silver_snapshot_id":"202","audit_snapshot_id":"302"}}
        snapshot={"tasks":{task:{"result":{"result":value}} for task,value in values.items()}}
        return snapshot,before,after

    def test_authoritative_before_receipt_and_bound_after_negative_controls(self):
        value,before,after=self.roundtrip()
        F.verify_roundtrip(value,before,after)
        for bad in ("parent","before","bronze","silverinput","gate","trino"):
            snapshot=copy.deepcopy(value); observed=copy.deepcopy(after)
            if bad=="parent": snapshot["tasks"]["spark_bronze"]["result"]["result"]["bronze"]["parent_snapshot_id"]="100"
            if bad=="before": snapshot["tasks"]["spark_bronze"]["result"]["result"]["bronze"]["before_snapshot_id"]="100"
            if bad=="bronze": observed["refs"]["bronze"]="old"
            if bad=="silverinput": snapshot["tasks"]["spark_silver"]["result"]["result"]["silver"]["bronze_snapshot_id"]="old"
            if bad=="gate": snapshot["tasks"]["verify_silver_publication"]["result"]["result"]["status"]["silver"]["snapshot_id"]="old"
            if bad=="trino": snapshot["tasks"]["check_trino_readiness"]["result"]["result"]["expected_run_id"]="b"*32
            with self.subTest(bad=bad),self.assertRaises((RuntimeError,ValueError)):
                F.verify_roundtrip(snapshot,before,observed)


    def test_both_host_and_readonly_scope_replaced_with_valid_new_run_cannot_redirect(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); scope=root/"fixture-scope.json"
            args=SimpleNamespace(output=root,scope_proof=scope,project="owned-itest")
            driver=F.Fixture(args); config={"identity":"same"}
            first={"sha256":"initial-proof","project":"owned-itest","source_files":{},
                   "run":{"dag_id":F.DAG,"run_id":"manual__air02_matrix_fixture_original","month":"2026-01"}}
            replaced=dict(first,sha256="new-valid-proof",run={
                "dag_id":F.DAG,"run_id":"manual__air02_matrix_fixture_another","month":"2026-01"})
            driver.initial_binding=first; driver.run_id=first["run"]["run_id"]
            driver.proof={"launcher_identity":config,"run":first["run"]}
            with patch.object(F,"binding",return_value=replaced),                     patch.object(driver,"remote",side_effect=lambda mode:config if mode=="configuration" else replaced) as remote,                     patch.object(driver,"cmd") as command:
                with self.assertRaisesRegex(RuntimeError,"initial.*scope|scope.*initial"):
                    driver.revalidate()
                remote.assert_not_called(); command.assert_not_called()

    def test_every_driver_read_blocks_changed_initial_scope_before_transport(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); args=SimpleNamespace(output=root,scope_proof=root/"scope",project="owned-itest")
            driver=F.Fixture(args); driver.scheduler="owned"
            first={"sha256":"first","run":{"run_id":"manual__air02_matrix_fixture_first"}}
            driver.initial_binding=first; driver.run_id=first["run"]["run_id"]
            with patch.object(F,"binding",return_value=dict(first,sha256="changed")),                     patch.object(driver,"cmd") as command,patch.object(driver,"mutate") as mutation:
                for mode in ("snapshot","publication","idle","cancel"):
                    with self.subTest(mode=mode),self.assertRaises(RuntimeError): driver.remote(mode)
                command.assert_not_called(); mutation.assert_not_called()

    def test_refresh_cycle_rejects_valid_replacement_before_spawn(self):
        with tempfile.TemporaryDirectory() as directory:
            first={"sha256":"initial","run":{"run_id":"manual__air02_matrix_fixture_first"}}
            args=SimpleNamespace(output=Path(directory),scope_proof=Path(directory)/"scope",
                                 project="owned-itest",initial_binding=first)
            refresh=F.Refresh(args)
            with patch.object(F,"binding",return_value=dict(first,sha256="changed")),                     patch.object(F.subprocess,"Popen") as spawn:
                with self.assertRaises(RuntimeError): refresh.poll()
                spawn.assert_not_called()

    def test_metadata_failed_with_live_prestart_runner_never_confirms_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=F.Fixture(SimpleNamespace(output=Path(directory),cleanup_seconds=1))
            driver.triggered=True; driver.refresh=Mock()
            process={"pid":73,"start_ticks":"108"}
            idle={"active_oneoffs":[],"batch_apps":[],"pending_present":False,
                  "inflight_tis":[],"owned_processes":[],"unknown_task_pids":[],
                  "process_inventory":[process]}
            with patch.object(driver,"pause"),patch.object(driver,"remote",side_effect=[
                    {"before_cancel_process_witness":{"owned_processes":[process]}},idle]), \
                    patch.object(F.time,"monotonic",side_effect=[0,2]):
                error=driver.cleanup(True)
            self.assertIn("unconfirmed",error)
            self.assertFalse((Path(directory)/"process-exit-witness.json").exists())

    def test_cleanup_reaps_refresh_before_any_cancellation_transport(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=F.Fixture(SimpleNamespace(output=Path(directory),cleanup_seconds=1))
            driver.triggered=True; events=[]; driver.refresh=Mock()
            driver.refresh.close.side_effect=lambda:events.append("reaped")
            def request(mode):
                self.assertEqual(events,["reaped"])
                if mode=="cancel": return {"before_cancel_process_witness":{"owned_processes":[]}}
                return dict(self.terminal_idle(), process_inventory=[])
            with patch.object(driver,"pause"),patch.object(driver,"remote",side_effect=request):
                self.assertIsNone(driver.cleanup(True))
            self.assertTrue((Path(directory)/"process-exit-witness.json").exists())

    def test_live_current_owned_runner_blocks_even_without_prior_witness(self):
        value={"active_oneoffs":[],"batch_apps":[],"pending_present":False,
               "owned_processes":[{"pid":77,"start_ticks":"9"}],"process_inventory":[]}
        self.assertFalse(F.cancellation_stopped(value,[]))
        value["owned_processes"]=[]; value["unknown_task_pids"]=[78]
        self.assertFalse(F.cancellation_stopped(value,[]))

    def test_refresh_watchdog_reaps_actual_child_while_foreground_is_blocked(self):
        with tempfile.TemporaryDirectory() as directory:
            first={"sha256":"initial","run":{"run_id":"owned-run"}}
            args=SimpleNamespace(output=Path(directory),scope_proof=Path(directory)/"scope",
                                 project="owned-itest",initial_binding=first)
            value=F.Refresh(args); real_spawn=subprocess.Popen; real_timer=threading.Timer
            def owned_child(*args,**kwargs):
                return real_spawn([sys.executable,"-I","-c","import time; time.sleep(30)"],
                                  start_new_session=True,stdout=kwargs["stdout"],stderr=kwargs["stderr"])
            def accelerated_deadline(seconds,callback,args):
                self.assertGreater(seconds,179); self.assertLessEqual(seconds,180)
                return real_timer(.05,callback,args=args)
            try:
                with patch.object(F,"binding",return_value=first), \
                        patch.object(F.subprocess,"Popen",side_effect=owned_child), \
                        patch.object(F.threading,"Timer",side_effect=accelerated_deadline):
                    value.poll()
                # No further poll/close call while foreground is blocked.
                value.watchdog.join(3)
                self.assertFalse(value.watchdog.is_alive())
                self.assertIsNotNone(value.proc.poll())
                with self.assertRaisesRegex(RuntimeError,"180s"): value.check()
                self.assertTrue((value.path/"deadline-reap.json").is_file())
            finally: value.close()

    def test_refresh_termination_escalates_and_reaps_own_group(self):
        value=F.Refresh(SimpleNamespace()); child=Mock(pid=987); value.proc=child
        child.wait.side_effect=[subprocess.TimeoutExpired("owned",5),0]
        with patch.object(F.os,"killpg") as kill: value.close()
        self.assertEqual(kill.call_args_list[0].args,(987,F.signal.SIGTERM))
        self.assertEqual(kill.call_args_list[1].args,(987,F.signal.SIGKILL))
        self.assertEqual(child.wait.call_count,2)
        self.assertIsNone(value.proc)

    def test_desktop_dag_mapping_requires_independent_daemon_config_and_live_bytes(self):
        source=str(F.ROOT/"infra/airflow/dags"); target="/opt/airflow/dags"
        mount={"Type":"bind","RW":False,"Destination":target,
               "Source":"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/"+"a"*64}
        resolved={"type":"bind","source":source,"target":target,"read_only":True}
        identity={"platform":"docker-desktop","daemon_id":"daemon"}
        info={"ID":"daemon","OSType":"linux","OperatingSystem":"Docker Desktop"}
        self.assertEqual(F.verify_dag_bind([mount],resolved,identity,info,True)["actual"],mount)
        cases=[([dict(mount,RW=True)],resolved,identity,info,True),
               ([dict(mount,Destination="/other")],resolved,identity,info,True),
               ([dict(mount,Source="/unknown")],resolved,identity,info,True),
               ([mount],dict(resolved,source="/wrong"),identity,info,True),
               ([mount],resolved,identity,dict(info,ID="another"),True),
               ([mount],resolved,identity,dict(info,OperatingSystem="Linux"),True),
               ([mount],resolved,identity,info,False)]
        for args in cases:
            with self.subTest(args=args),self.assertRaises(RuntimeError): F.verify_dag_bind(*args)

    def test_actual_mapping_path_reads_both_live_parsers_and_rejects_changed_web_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); dags=root/"infra/airflow/dags"; dags.mkdir(parents=True)
            (dags/"pipeline.py").write_text("# actual bytes")
            expected={"pipeline.py":F.sha(dags/"pipeline.py")}
            source="/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/"+"b"*64
            mount={"Type":"bind","RW":False,"Destination":"/opt/airflow/dags","Source":source}
            names=("airflow-init","airflow-scheduler","airflow-webserver")
            services={name:[{"Id":name,"Mounts":[mount],"State":{"Running":name!="airflow-init"}}] for name in names}
            config={"mounted_dag_sha256s":expected,"identity":{"platform":"docker-desktop","daemon_id":"daemon"},
                    "resolved_dag_binds":{name:{"type":"bind","source":str(dags),"target":"/opt/airflow/dags","read_only":True} for name in names}}
            info={"ID":"daemon","OSType":"linux","OperatingSystem":"Docker Desktop"}
            driver=F.Fixture(SimpleNamespace(output=root))
            with patch.object(F,"ROOT",root),patch.object(F,"manifest",return_value={"source":"digest"}), \
                    patch.object(driver,"read_dag_files",return_value=expected) as read:
                result=driver.dag_mappings(services,config,info)
                self.assertEqual({call.args for call in read.call_args_list},
                                 {("airflow-scheduler",),("airflow-webserver",)})
                self.assertIn("same_actual_source_as",result["airflow-init"])
                read.side_effect=[expected,{"pipeline.py":"changed"}]
                with self.assertRaisesRegex(RuntimeError,"content differs"):
                    driver.dag_mappings(services,config,info)

    def test_proc_scan_retains_descendant_and_old_kernel_identity_without_secret_artifacts(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            for pid,ppid,argv,env in ((10,1,"airflow tasks run "+F.DAG+" download_trip_history run-owned", "SECRET=never-persist"),
                                      (11,10,"python launcher.py","")):
                proc=root/str(pid); proc.mkdir()
                fields=["S",str(ppid),str(pid)]+["0"]*16+[str(pid*3)]
                (proc/"stat").write_text(str(pid)+" (task process) "+" ".join(fields))
                (proc/"cmdline").write_bytes(argv.encode()); (proc/"environ").write_bytes(env.encode())
            value=F.owned_processes("run-owned",[],root)
            self.assertEqual({row["pid"] for row in value["owned_processes"]},{10,11})
            self.assertNotIn("SECRET",json.dumps(value)); self.assertNotIn("never-persist",json.dumps(value))
            self.assertEqual(value["owned_processes"][0]["start_ticks"],"30")

    def test_web_dag_probe_uses_fixed_stdlib_code_without_repository_or_scope_mount(self):
        with tempfile.TemporaryDirectory() as directory:
            driver=F.Fixture(SimpleNamespace(output=Path(directory)))
            with patch.object(driver,"pinned_host") as pin,patch.object(driver,"cmd",return_value='{"pipeline.py":"digest"}') as command:
                self.assertEqual(driver.read_dag_files("web-id"),{"pipeline.py":"digest"})
            self.assertEqual(pin.call_count,2)
            argv=command.call_args.args[0]
            self.assertEqual(argv[:6],["docker","exec","web-id","python3","-B","-c"])
            self.assertNotIn(str(F.ROOT),argv[6]); self.assertNotIn("fixture-scope",argv[6])
            compile(argv[6],"<fixed-probe>","exec")

    def test_dag_manifest_covers_non_python_files_and_rejects_symlinks(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); (root/"pipeline.py").write_text("# DAG")
            (root/"config.json").write_text("{}")
            self.assertEqual(set(F.dag_file_manifest(root)),{"pipeline.py","config.json"})
            (root/"linked.py").symlink_to(root/"pipeline.py")
            with self.assertRaisesRegex(RuntimeError,"symlink"): F.dag_file_manifest(root)

    def test_unreadable_live_nonmetadata_process_blocks_quiescence(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); (root/"88").mkdir()
            value=F.owned_processes("owned-run",[],root)
            self.assertEqual(value["unknown_process_visibility"],[88])
            value.update(active_oneoffs=[],batch_apps=[],pending_present=False)
            self.assertFalse(F.stopped(value))

    def test_terminal_metadata_pid_keeps_unmarked_descendant_in_witness(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            for pid,ppid in ((10,1),(11,10)):
                proc=root/str(pid);proc.mkdir()
                fields=["S",str(ppid),str(pid)]+["0"]*16+[str(pid*3)]
                (proc/"stat").write_text(str(pid)+" (worker) "+" ".join(fields))
                (proc/"cmdline").write_bytes(b"python\0unmarked.py\0")
                (proc/"environ").write_bytes(b"")
            value=F.owned_processes("owned-run",[10],root)
            self.assertEqual({row["pid"] for row in value["owned_processes"]},{10,11})
            self.assertEqual(value["unknown_task_pids"],[10])

    def test_initial_authority_body_and_digest_must_come_from_same_read(self):
        with tempfile.TemporaryDirectory() as directory:
            scope=Path(directory)/"scope"; scope.write_text("original bytes")
            def replacement(*args):
                scope.write_text("different approved-looking bytes")
                return {"run":{"run_id":"same-run"},"source_files":{}}
            with patch.object(F,"authority",side_effect=replacement):
                with self.assertRaisesRegex(RuntimeError,"changed while reading"):
                    F.authorized_binding(scope,"owned-itest")

if __name__=="__main__": unittest.main()
