"""Targeted existing-stack eight-task fixture; NOT a Gate A approval."""
import argparse,hashlib,importlib.util,json,os,re,signal,subprocess,sys,time,threading
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
DAG="citibike_batch_pipeline"
FILES=["docker-compose.yml","infra/airflow/compose.launcher.yml","infra/airflow/compose.batch.yml","tests/integration/bat-fixture.compose.yml","tests/integration/air02.compose.yml"]
SCOPE=Path("/opt/airflow/air02-resource/fixture-scope.json")
CANCELLED=False
def need(ok,why):
    if not ok: raise RuntimeError(why)
def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def module(name,path):
    spec=importlib.util.spec_from_file_location(name,path); value=importlib.util.module_from_spec(spec); spec.loader.exec_module(value); return value
G=module("_fixture_generic",ROOT/"tests/integration/air02_scheduler_matrix.py")
def manifest():
    data=G.manifest(); data["tests/integration/air02_targeted_fixture.py"]=sha(ROOT/"tests/integration/air02_targeted_fixture.py"); return data
def authority(path,project):
    need(path.is_file() and path.stat().st_size<=1048576,"bounded fixture scope proof required")
    proof=json.loads(path.read_text()); run=proof.get("run",{})
    need(proof.get("contract_version")==1 and proof.get("scope")=="AIR02_TARGETED_FIXTURE_ONLY"
         and proof.get("authorized") is True and proof.get("project")==project and proof.get("source_files")==manifest(),"Owner fixture scope/source differs")
    need(set(run)=={"dag_id","run_id","month"} and run["dag_id"]==DAG and run["month"]=="2026-01"
         and re.fullmatch(r"manual__air02_matrix_fixture_[a-z0-9_]{8,100}",run.get("run_id","")),"exact January fixture run required")
    artifact=(path.parent/proof["approval_artifact"]).resolve()
    need(path.parent in artifact.parents and sha(artifact)==proof["approval_sha256"],"existing Owner authorization artifact differs")
    return proof
def authorized_binding(path,project):
    need(path.is_file() and path.stat().st_size<=1048576,"bounded fixture scope proof required")
    before=sha(path); proof=authority(path,project); need(sha(path)==before,"scope changed while reading")
    token={"sha256":before,"project":project,"run":proof["run"],"source_files":proof["source_files"]}
    return proof,token


def binding(path,project):
    return authorized_binding(path,project)[1]
def owned_processes(run_id,metadata_pids=(),proc_root=Path("/proc")):
    owned=[]; unknown=[]; visibility=[]; table={}; roots=set(); count=0
    for directory in proc_root.iterdir():
        if not directory.name.isdigit(): continue
        count+=1; need(count<=4096,"process inventory exceeds bound")
        pid=int(directory.name)
        try:
            def bounded(name,limit):
                with (directory/name).open("rb") as stream: value=stream.read(limit+1)
                need(len(value)<=limit,"process field exceeds bound")
                return value
            raw=bounded("stat",8192).decode()
            fields=raw[raw.rfind(")")+2:].split()
            need(len(fields)>=20 and fields[19].isdigit(),"unknown process identity")
            ticks=fields[19]; pgid=int(fields[2]); ppid=int(fields[1])
            table[pid]={"pid":pid,"ppid":ppid,"pgid":pgid,"start_ticks":ticks}
            if pid in metadata_pids: roots.add(pid)
            raw_args=bounded("cmdline",8192); raw_env=bounded("environ",131072)
            args=raw_args.decode(errors="replace").split("\0")
            entries=raw_env.decode(errors="replace").split("\0")
            env=dict(item.split("=",1) for item in entries if "=" in item)
            matches=(env.get("AIRFLOW_CTX_DAG_ID")==DAG and env.get("AIRFLOW_CTX_DAG_RUN_ID")==run_id)
            matches=matches or (DAG in " ".join(args) and run_id in " ".join(args)
                               and any("airflow" in arg or "task" in arg for arg in args))
            after=bounded("stat",8192).decode().rsplit(") ",1)[1].split()
            need(tuple(after[k] for k in (1,2,19))==tuple(fields[k] for k in (1,2,19))
                 and bounded("cmdline",8192)==raw_args and bounded("environ",131072)==raw_env,
                 "process identity/context changed during scan")
            if matches: roots.add(pid)
            elif pid in metadata_pids: unknown.append(pid)
        except (OSError,ValueError,IndexError,RuntimeError):
            # A vanished process cannot produce later; any still-present unreadable
            # or changing process remains UNKNOWN, regardless of terminal metadata.
            if directory.exists():
                visibility.append(pid)
                if pid in metadata_pids: unknown.append(pid)
    # Include descendants even after they exec a command without Airflow's
    # identifying arguments/environment. Metadata failure is never an exit.
    while True:
        expanded=roots|{pid for pid,row in table.items() if row["ppid"] in roots}
        if expanded==roots: break
        roots=expanded
    owned=[table[pid] for pid in sorted(roots)]
    return {"owned_processes":owned,"unknown_task_pids":unknown,
            "unknown_process_visibility":visibility,"process_inventory":[{"pid":row["pid"],"start_ticks":row["start_ticks"]}
                                 for row in table.values()]}

def physically_stopped(value):
    return (not value["active_oneoffs"] and not value["batch_apps"] and not value["pending_present"]
            and not value.get("inflight_tis",[]) and not value.get("owned_processes",[])
            and not value.get("unknown_task_pids",[])
            and not value.get("unknown_process_visibility",[]))

TERMINAL_TI = frozenset(("success", "failed", "skipped", "upstream_failed", "removed"))
TERMINAL_RUN = frozenset(("success", "failed"))


def metadata_snapshot(run, rows):
    states = {}
    for row in rows:
        need(row.task_id in G.TASKS and row.map_index == -1 and row.task_id not in states,
             "unexpected or duplicate fixture task metadata")
        states[row.task_id] = row.state
    return {"run_exists": run is not None, "run_state": None if run is None else run.state,
            "task_states": states,
            "nonterminal_tis": [name for name, state in states.items() if state not in TERMINAL_TI]}


def metadata_stopped(value):
    states = value.get("task_states")
    if type(states) is not dict or value.get("other_active_runs", ["UNKNOWN"]):
        return False
    if value.get("run_exists") is False:
        return value.get("run_state") is None and not states
    return (value.get("run_exists") is True and value.get("run_state") in TERMINAL_RUN
            and set(states) == set(G.TASKS) and all(state in TERMINAL_TI for state in states.values()))


def stopped(value):
    return physically_stopped(value) and metadata_stopped(value)


def cancellation_physically_stopped(value, tracked):
    # Terminal metadata is not process exit: preserve PID + kernel-start identity.
    need("process_inventory" in value, "actual process inventory missing")
    live = {(row["pid"], row["start_ticks"]) for row in value["process_inventory"]}
    remaining = [row for row in tracked if (row["pid"], row["start_ticks"]) in live]
    return physically_stopped(value) and not remaining


def cancellation_stopped(value, tracked):
    return cancellation_physically_stopped(value, tracked) and metadata_stopped(value)


def manual_finalization_plan(value, rows):
    """Only exact paused-run never-started rows, after actual physical/process idle."""
    need(value.get("paused") is True and value.get("run_exists") is True
         and value.get("run_state") in ("queued", "running", "failed")
         and value.get("other_active_runs") == []
         and cancellation_physically_stopped(value, []),
         "manual metadata finalization requires paused exact run and confirmed physical/process idle")
    need(len(rows) == len(G.TASKS) and {row["task_id"] for row in rows} == set(G.TASKS)
         and all(row["map_index"] == -1 for row in rows), "exact eight unmapped fixture rows required")
    plan = []
    for row in rows:
        if row["state"] in TERMINAL_TI:
            continue
        need(row["state"] is None and all(row.get(key) is None for key in
             ("pid", "job_id", "queued_dttm", "start_date")),
             "refusing metadata finalization of active, unknown or previously started task")
        plan.append(row["task_id"])
    return plan


def verify_dag_bind(mounts,resolved,identity,info,contents_equal):
    source=str(ROOT/"infra/airflow/dags"); target="/opt/airflow/dags"
    found=[m for m in mounts if m.get("Destination")==target]
    need(len(found)==1 and found[0].get("Type")=="bind" and found[0].get("RW") is False,
         "exact readonly DAG destination required")
    need(resolved=={"type":"bind","source":source,"target":target,"read_only":True}
         and contents_equal,"resolved DAG source/content differs")
    observed=found[0]["Source"]
    if observed!=source:
        need(re.fullmatch(r"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/[0-9a-f]{64}",observed)
             and identity.get("platform")=="docker-desktop" and identity.get("daemon_id")==info.get("ID")
             and info.get("OperatingSystem")=="Docker Desktop" and info.get("OSType")=="linux",
             "unbound Desktop DAG bridge")
    return {"actual":found[0],"resolved":resolved,"content_equal":True}

def dag_file_manifest(path):
    """Reviewed timing guard: bounded complete regular-file bytes, no symlinks."""
    import hashlib
    import stat
    from pathlib import Path
    root=Path(path)
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError("DAG manifest root is not a regular directory")
    files={}; pending=[root]; entries=0; total=0
    while pending:
        directory=pending.pop()
        for child in directory.iterdir():
            entries+=1
            if entries>128 or child.is_symlink():
                raise RuntimeError("DAG manifest entry bound or symlink")
            before=child.stat()
            if stat.S_ISDIR(before.st_mode):
                pending.append(child); continue
            if not stat.S_ISREG(before.st_mode) or before.st_size>262144:
                raise RuntimeError("DAG manifest contains unsupported/oversized file")
            with child.open("rb") as stream:
                data=stream.read(262145)
            after=child.stat(); total+=len(data)
            if (len(data)>262144 or total>1048576 or len(data)!=before.st_size
                    or (before.st_ino,before.st_size,before.st_mtime_ns)!=
                       (after.st_ino,after.st_size,after.st_mtime_ns)):
                raise RuntimeError("DAG manifest file changed or exceeds bound")
            files[child.relative_to(root).as_posix()]=hashlib.sha256(data).hexdigest()
    if not files: raise RuntimeError("DAG manifest is empty")
    return dict(sorted(files.items()))


def dag_manifest_probe():
    # Webserver has no ROOT/resource/Docker mounts. Send only this fixed stdlib
    # reader, as in the reviewed timing guard; no source install is required.
    import inspect
    return inspect.getsource(dag_file_manifest)+"\nimport json\nprint(json.dumps(dag_file_manifest('/opt/airflow/dags'),sort_keys=True))"


def require_initial_binding(current,initial,run_id):
    need(type(initial) is dict and current==initial
         and current.get("run",{}).get("run_id")==run_id,
         "fixture scope no longer matches the initial immutable proof/run")

def check_receiver_pin(token,expected_sha,expected_run,required=False):
    need(not required or (expected_sha is not None and expected_run is not None),
         "pinned initial authority is mandatory for cancellation")
    if expected_sha is not None or expected_run is not None:
        need(token["sha256"]==expected_sha and token["run"]["run_id"]==expected_run,
             "readonly scope differs from the initial caller proof/run")

def inside(mode,expected_sha=None,expected_run=None):
    project=os.environ.get("CITIBIKE_COMPOSE_PROJECT","")
    need(re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest",project),"owned project required")
    need(os.statvfs(str(SCOPE.parent)).f_flag & os.ST_RDONLY,"readonly resource scope bind required")
    proof,token=authorized_binding(SCOPE,project); run=proof["run"]["run_id"]
    check_receiver_pin(token,expected_sha,expected_run,required=mode in ("cancel", "finalize-cancel"))
    if mode=="authorization": return token
    if mode=="dag-files":
        return {"source_files":manifest(),"dag_files":dag_file_manifest("/opt/airflow/dags")}
    sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
    import citibike_job as L,air02_resources as R,air02_launch as A,air02_tasks as T,air02_trino as Q
    from airflow.configuration import conf
    executor=conf.get("core","executor")
    need(executor in ("SequentialExecutor","LocalExecutor"),"process witness requires scheduler-local executor")
    cfg=L.load_config(dict(os.environ)); need(list(cfg.compose_files)==FILES,"exact existing five-file deployment required")
    if mode=="configuration":
        observed=A.observation_config(cfg); info,context,render=R.docker_observations(observed)
        dag_binds={}
        for name in ("airflow-init","airflow-scheduler","airflow-webserver"):
            found=[m for m in render["services"][name].get("volumes",[]) if m.get("target")=="/opt/airflow/dags"]
            need(len(found)==1,"resolved production DAG bind missing")
            dag_binds[name]={key:found[0].get(key) for key in ("type","source","target","read_only")}
        mounted=dag_file_manifest("/opt/airflow/dags")
        expected=dag_file_manifest(ROOT/"infra/airflow/dags")
        need(mounted==expected,"actual parsed DAG directory bytes differ from source manifest")
        return {"identity":R.observe_identity(observed),"compose_files":FILES,"resolved_repo_bind":G.resolved_repository_bind(render),"daemon_platform":G.daemon_platform(info),
                "resolved_dag_binds":dag_binds,"mounted_dag_sha256s":mounted,"executor":executor}
    if mode in ("snapshot","run-absence"): return G.inside(mode,run,"happy-replay")
    if mode=="publication":
        client=Q.TrinoClient(os.environ.get("AIR02_TRINO_ENDPOINT","http://trino:8080")); refs={}; marks={}
        for key in Q.TABLES:
            rows,_=client.query("SELECT snapshot_id FROM "+Q._metadata_table(key,"refs")+" WHERE name = 'main'",time.monotonic()+60)
            need(len(rows)==1 and len(rows[0])==1,"current publication ref missing")
            refs[key]=T.contracts.snapshot_id(rows[0][0])
        for key in ("silver","audit"):
            rows,_=client.query("SELECT element_at(summary, 'citibike.silver-run-id'), element_at(summary, 'citibike.bronze-snapshot-id') FROM "+Q._metadata_table(key,"snapshots")+" WHERE snapshot_id = "+refs[key],time.monotonic()+60)
            need(len(rows)==1 and len(rows[0])==2 and re.fullmatch(r"[0-9a-f]{32}",rows[0][0] or ""),"current publication marks unknown")
            marks[key]={"run_id":rows[0][0],"bronze_snapshot_id":T.contracts.snapshot_id(rows[0][1])}
        need(marks["silver"]==marks["audit"] and marks["silver"]["bronze_snapshot_id"]==refs["bronze"],"publication is not COMPLETE on current Bronze")
        return {"refs":refs,"marks":marks,"query_ids":client.query_ids}
    if mode=="idle": value=G.inside("idle",None)
    else: value={}
    from airflow.models import DagBag,DagModel,DagRun,TaskInstance
    from airflow.utils.session import create_session
    if mode == "finalize-cancel":
        # Guard the documented direct CLI receiver as well as Fixture.remote.
        need(binding(SCOPE, project) == token
             and inside("configuration", expected_sha, expected_run) == proof["launcher_identity"],
             "manual metadata finalization authority/config changed")
        # Explicit manual operation, never an automatic cleanup side effect.
        observed = inside("idle", expected_sha, expected_run)
        need(observed.get("paused") is True and not observed.get("unsafe_unpaused_dags"),
             "all owned DAGs must remain paused before manual finalization")
        with create_session() as session:
            model = session.query(DagModel).filter_by(dag_id=DAG).one()
            dr = session.query(DagRun).filter_by(dag_id=DAG, run_id=run).one()
            need(model.is_paused and dr.conf == {"month": "2026-01"}
                 and dr.state == observed["run_state"], "exact canceled run changed before finalization")
            rows = session.query(TaskInstance).filter_by(dag_id=DAG, run_id=run).all()
            projected = [{key: getattr(ti, key) for key in
                          ("task_id", "map_index", "state", "pid", "job_id", "queued_dttm", "start_date")}
                         for ti in rows]
            plan = manual_finalization_plan(observed, projected)
            need(binding(SCOPE, project) == token, "manual finalization authority changed")
            for ti in rows:
                if ti.task_id in plan:
                    ti.set_state("failed", session=session)
            dr.set_state("failed")
        after = inside("idle", expected_sha, expected_run)
        need(stopped(after) and after.get("paused") is True, "full post-finalization quiescence unconfirmed")
        return {"manually_finalized_never_started": plan, "after": after,
                "physical_stop_confirmed": True, "metadata_terminal_confirmed": True,
                "full_cleanup_confirmed": True, "scope": "exact owned paused-run manual metadata finalization"}
    if mode in ("idle","cancel"):
        bag=DagBag(dag_folder="/opt/airflow/dags",include_examples=False,safe_mode=False)
        need(not bag.import_errors and set(bag.dags)=={DAG} and set(bag.dags[DAG].task_ids)==set(G.TASKS),"actual production eight-task DAG required")
        need(all(bag.dags[DAG].get_task(t).retries==0 for t in G.TASKS[2:6]),"writer retry policy differs")
        with create_session() as session:
            dr=session.query(DagRun).filter_by(dag_id=DAG,run_id=run).one_or_none()
            model=session.query(DagModel).filter_by(dag_id=DAG).one()
            active=session.query(DagRun).filter(DagRun.state.in_(("queued","running"))).all()
            others=[item.run_id for item in active if (item.dag_id,item.run_id)!=(DAG,run)]
            if mode=="cancel":
                need(model.is_paused and dr is not None and dr.conf=={"month":"2026-01"} and not others,"pause exact owned fixture before normal cancellation")
                need(binding(SCOPE,project)==token and inside("configuration",expected_sha,expected_run)==proof["launcher_identity"],"authority/config changed before cancellation")
                rows=session.query(TaskInstance).filter(
                    TaskInstance.dag_id==DAG,TaskInstance.run_id==run,
                    TaskInstance.state.in_(("running","queued","scheduled","restarting","up_for_retry"))).all()
                for ti in rows:
                    need(ti.task_id in G.TASKS and ti.map_index==-1,"unexpected running TI")
                    ti.set_state("failed",session=session)
                pids=[ti.pid for ti in rows if ti.pid]
                process=owned_processes(run,pids)
                return {"normal_cancel_requested":[ti.task_id for ti in rows],
                        "before_cancel_process_witness":process,"not_stop_confirmation":True}
        with create_session() as session:
            inflight=session.query(TaskInstance).filter(
                TaskInstance.dag_id==DAG,TaskInstance.run_id==run,
                TaskInstance.state.in_(("running","queued","scheduled","restarting","up_for_retry"))).all()
            inflight_tasks=[ti.task_id for ti in inflight]
            all_tis=session.query(TaskInstance).filter_by(dag_id=DAG,run_id=run).all()
            pids=[ti.pid for ti in all_tis if ti.pid]
        value.update(metadata_snapshot(dr, all_tis))
        observed,reader=L._air02_execution(L.Docker(timeout=cfg.docker_timeout))
        containers=observed.oneoff_containers(cfg.project)
        value.update(owned_processes(run,pids))
        value.update(other_active_runs=others,run_exists=dr is not None,inflight_tis=inflight_tasks,
            active_oneoffs=[item["Id"] for item in containers if L._running(item) or L._starting(item)],
            pending_present=L.StartIntent(cfg).read() is not None,batch_apps=L.batch_apps(reader(cfg.spark_master_url)))
        return value
    raise RuntimeError("unknown fixed operation")

def refresh_worker(proof_path,project,directory,expected_sha=None,expected_run=None):
    proof,token=authorized_binding(proof_path,project)
    check_receiver_pin(token,expected_sha,expected_run,required=True)
    choice=proof["refresh_helper"]; path=Path(choice["path"]).resolve()
    need(path.is_file() and sha(path)==choice["sha256"] and choice["function"]=="refresh","fixed reviewed refresh helper differs")
    helper=module("_fixture_host_refresh",path)
    need(helper.ROOT==ROOT and helper.PROJECT==project and helper.FILES==FILES,"refresh helper targets different stack")
    inventory_path=helper.OUT/"fixture-resource-inventory.json"
    need(inventory_path.is_file() and sha(inventory_path)==choice["inventory_sha256"],
         "reviewed actual inventory changed before refresh")
    need(Path(helper.ENV["AIR02_RESOURCE_HOST_DIR"])/"attestation.json"==Path(proof["report"]),
         "collector output path differs before refresh")
    helper.refresh("targeted-fixture-"+directory.name)
    sys.path.insert(0,str(ROOT/"infra/airflow/launcher")); import air02_resources as R
    report=Path(helper.ENV["AIR02_RESOURCE_HOST_DIR"])/"attestation.json"
    need(report.resolve()==Path(proof["report"]).resolve(),"collector output path differs")
    sources={"report.json":report,"inventory.json":helper.OUT/"fixture-resource-inventory.json","desktop-proof.json":helper.OUT/"desktop-storage-proof.json"}
    need(sha(sources["inventory.json"])==choice["inventory_sha256"],"reviewed actual inventory changed")
    observed=[]
    for name,source in sources.items():
        need(source.is_file() and source.stat().st_size<=1048576,"bounded actual refresh proof missing")
        raw=source.read_bytes(); value=json.loads(raw)
        if value.get("observed_at"): observed.append(R.timestamp(value["observed_at"]))
        (directory/name).write_bytes(raw)
    inventory=json.loads(sources["inventory.json"].read_text())
    for index,domain in enumerate(inventory.get("domains",{}).values()):
        if domain.get("quota_proof"):
            source=Path(domain["quota_proof"])
            need(source.is_file() and source.stat().st_size<=1048576,"actual quota proof input missing")
            value=json.loads(source.read_text())
            if value.get("observed_at"): observed.append(R.timestamp(value["observed_at"]))
            (directory/("quota-proof-%02d.json"%index)).write_bytes(source.read_bytes())
    report_value=R.read_report(str(report))
    need(report_value["identity"]==proof["launcher_identity"]["identity"] and report_value["month"]=="2026-01","collector report identity/month differs")
    observed.extend(R.timestamp(d["quota_observed_at"]) for d in report_value["domains"].values() if "quota_observed_at" in d)
    now=R.utc_now()
    need(observed and max((now-item).total_seconds() for item in observed)<=300,"actual oldest proof is expired")
    (directory/"validated.json").write_text(json.dumps({"report_id":report_value["report_id"],"report_sha256":R.digest(report_value),
        "oldest_observed_at":min(observed).isoformat(),"expires_at":(min(observed)+__import__("datetime").timedelta(seconds=300)).isoformat()},indent=2))

class Refresh:
    def __init__(self,args):
        self.a=args; self.proc=None; self.streams=[]; self.latest=None; self.number=0; self.due=0
        self.lock=threading.RLock(); self.watchdog=None; self.failure=None
    def _stop_group(self):
        child=self.proc
        if child is None: return
        # The PGID is assigned solely by start_new_session for this readonly
        # refresh. It contains no writer. Also stop descendants if leader exited.
        try: os.killpg(child.pid,signal.SIGTERM)
        except ProcessLookupError: pass
        try: child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try: os.killpg(child.pid,signal.SIGKILL)
            except ProcessLookupError: pass
            child.wait(timeout=5)
        # A descendant can outlive a cooperating leader. KILL the owned group
        # after the grace as well, never a physical business process group.
        try: os.killpg(child.pid,signal.SIGKILL)
        except ProcessLookupError: pass
    def _deadline(self,child=None):
        with self.lock:
            if self.proc is None or (child is not None and child is not self.proc): return
            self.failure="owned foreground refresh exceeded180s"
            began=time.monotonic()
            try: self._stop_group()
            except Exception as exc: self.failure+="; reap unconfirmed: "+str(exc)
            if hasattr(self,"path"):
                (self.path/"deadline-reap.json").write_text(json.dumps({
                    "deadline_seconds":180,"started_monotonic":self.started,
                    "watchdog_monotonic":began,"reap_ended_monotonic":time.monotonic(),
                    "returncode":self.proc.poll(),"failure":self.failure},indent=2))
    def check(self):
        with self.lock: need(self.failure is None,self.failure)
    def poll(self):
        self.check()
        if hasattr(self.a,"initial_binding"):
            current=binding(self.a.scope_proof,self.a.project)
            require_initial_binding(current,self.a.initial_binding,self.a.initial_binding["run"]["run_id"])
        now=time.monotonic()
        if self.latest:
            from datetime import datetime,timezone
            remaining=(datetime.fromisoformat(self.latest["expires_at"])-datetime.now(timezone.utc)).total_seconds()
            need(remaining>0,"oldest actual resource proof expired; no READY inference")
        if self.proc is None:
            if now<self.due: return
            self.number+=1; self.path=self.a.output/("refresh-%04d"%self.number); self.path.mkdir()
            self.started=now
            for name in ("stdout","stderr"): self.streams.append((self.path/(name+".log")).open("wb"))
            self.proc=subprocess.Popen([sys.executable,"-B",str(ROOT/"tests/integration/air02_targeted_fixture.py"),
                "--refresh-worker",str(self.path),"--project",self.a.project,"--scope-proof",str(self.a.scope_proof),
                "--expected-scope-sha256",self.a.initial_binding["sha256"],
                "--expected-run-id",self.a.initial_binding["run"]["run_id"]],
                stdout=self.streams[-2],stderr=self.streams[-1],start_new_session=True,close_fds=True)
            self.watchdog=threading.Timer(max(0,180-(time.monotonic()-self.started)),self._deadline,args=(self.proc,))
            self.watchdog.daemon=True; self.watchdog.start()
            return
        if now-self.started>180:
            self._deadline(); self.check()
        status=self.proc.poll()
        if status is None: return
        with self.lock:
            self.check()
            if self.watchdog: self.watchdog.cancel()
            self._stop_group(); self.proc=None
        for f in self.streams: f.close()
        self.streams=[]
        need(status==0,"actual host physical producer/collector failed")
        self.latest=json.loads((self.path/"validated.json").read_text())
        from datetime import datetime,timezone
        remaining=(datetime.fromisoformat(self.latest["expires_at"])-datetime.now(timezone.utc)).total_seconds()
        need(remaining>0,"oldest actual proof expired during refresh")
        # Schedule from actual oldest expiry and observed cost, not an assumed
        # universal180s proof age. Production final admission stays authoritative.
        self.due=now+max(0,min(30,remaining-(now-self.started)-45))
    def close(self):
        with self.lock:
            if self.watchdog: self.watchdog.cancel()
            self._stop_group(); self.proc=None
        for f in self.streams: f.close()

class Fixture(G.Driver):
    def __init__(self,args):
        super().__init__(args); self.refresh=None; self.triggered=False; self.monitor_refresh=True
    def cmd(self,argv):
        if self.refresh and self.monitor_refresh: self.refresh.check()
        result=super().cmd(argv)
        if self.refresh and self.monitor_refresh: self.refresh.check()
        return result
    def pinned_host(self):
        current=binding(self.a.scope_proof,self.a.project)
        require_initial_binding(current,self.initial_binding,self.run_id)
        return current
    def remote(self,mode,container=None):
        self.pinned_host()
        need(container is None or mode=="dag-files","other receiver permitted only for readonly DAG bytes")
        args=["docker","exec",container or self.scheduler,"python3","-B",str(ROOT/"tests/integration/air02_targeted_fixture.py"),"--inside",mode,"--expected-scope-sha256",self.initial_binding["sha256"],
              "--expected-run-id",self.run_id]
        raw=self.mutate(args,mode) if mode in ("cancel", "finalize-cancel") else self.cmd(args)
        lines=[line[19:] for line in raw.splitlines() if line.startswith("AIR02_FIXTURE_DATA ")]
        need(len(lines)==1,"fixture response missing"); return json.loads(lines[0])
    def read_dag_files(self,container):
        self.pinned_host()
        raw=self.cmd(["docker","exec",container,"python3","-B","-c",dag_manifest_probe()])
        self.pinned_host()
        return json.loads(raw)
    def dag_mappings(self,services,config,info):
        expected=dag_file_manifest(ROOT/"infra/airflow/dags")
        need(expected and config["mounted_dag_sha256s"]==expected,"bound scheduler DAG content differs")
        mappings={}; live_sources={}
        for name in ("airflow-scheduler","airflow-webserver"):
            row=services[name][0]
            need(row["State"]["Running"],"live Airflow parser required for DAG byte proof")
            observed=self.read_dag_files(row["Id"])
            mapping=verify_dag_bind(row["Mounts"],config["resolved_dag_binds"][name],
                                    config["identity"],info,observed==expected)
            mapping["live_dag_sha256s"]=observed
            mappings[name]=mapping; live_sources[mapping["actual"]["Source"]]=name
        row=services["airflow-init"][0]
        # Init has exited normally. Accept only an identical actual bind Source
        # already witnessed live in a parser, never a new opaque bridge hash.
        mapping=verify_dag_bind(row["Mounts"],config["resolved_dag_binds"]["airflow-init"],
                                config["identity"],info,True)
        need(mapping["actual"]["Source"] in live_sources,"exited init DAG source lacks live witness")
        mapping["same_actual_source_as"]=live_sources[mapping["actual"]["Source"]]
        mappings["airflow-init"]=mapping
        return mappings
    def revalidate(self):
        current=self.pinned_host()
        need(current==self.remote("authorization")
             and self.remote("configuration")==self.proof["launcher_identity"],"fixture source/config authority drift")
        require_initial_binding(self.pinned_host(),self.initial_binding,self.run_id)
    def mutate(self,argv,action):
        need(not CANCELLED or action in ("pause","cancel"),"foreground SIGTERM requested cancellation")
        self.revalidate()
        with (self.out/"authorizations.jsonl").open("a") as f:
            f.write(json.dumps({"action":action,"binding":self.pinned_host(),"at_ns":time.time_ns()})+"\n")
        self.pinned_host()
        return self.cmd(argv)
    def pause(self,paused):
        if not paused: self.unpaused=True
        self.mutate(["docker","exec",self.scheduler,"airflow","dags","pause" if paused else "unpause",DAG],"pause" if paused else "unpause")
        if paused:
            need(self.remote("idle")["paused"] is True,"pause unconfirmed"); self.unpaused=False
    def preflight(self):
        self.proof,self.initial_binding=authorized_binding(self.a.scope_proof,self.a.project)
        need(self.proof["run"]==self.initial_binding["run"],"scope changed during initial capture")
        self.run_id=self.initial_binding["run"]["run_id"]
        self.a.initial_binding=self.initial_binding
        need(os.environ.get("AIR02_COMPOSE_PROJECT")==self.a.project and os.environ.get("CITIBIKE_HOST_REPO")==str(ROOT),"exact owned environment required")
        ids=self.cmd(["docker","ps","-aq","--filter","label=com.docker.compose.project="+self.a.project]).split()
        need(ids,"existing stack missing")
        services={}
        for row in json.loads(self.cmd(["docker","inspect"]+ids)):
            labels=row["Config"]["Labels"]; need(labels.get("com.docker.compose.project")==self.a.project,"foreign container")
            if labels.get("com.docker.compose.oneoff")=="True": need(not row["State"]["Running"],"active prior oneoff")
            else: services.setdefault(labels.get("com.docker.compose.service"),[]).append(row)
        for name in ("airflow-init","airflow-scheduler","airflow-webserver"):
            need(len(services.get(name,[]))==1 and services[name][0]["Image"]==self.proof["images"][name],"pinned Airflow image differs")

        need(len({services[n][0]["Image"] for n in ("airflow-init","airflow-scheduler","airflow-webserver")})==1,"Airflow images differ")
        row=services["airflow-scheduler"][0]; self.scheduler=row["Id"]; need(row["State"]["Running"],"scheduler stopped")
        resource=[m for m in row["Mounts"] if m.get("Destination")==str(SCOPE.parent)]
        need(len(resource)==1 and not resource[0]["RW"] and resource[0]["Type"]=="bind"
             and Path(resource[0]["Source"]).resolve()==self.a.scope_proof.resolve().parent
             and self.a.scope_proof.name==SCOPE.name,"actual readonly scope bind differs")
        self.revalidate(); config=self.proof["launcher_identity"]
        info=json.loads(self.cmd(["docker","info","--format","{{json .}}"]))
        need(G.daemon_platform(info)==config["daemon_platform"],"independent daemon differs")
        dag_mapping=self.dag_mappings(services,config,info)
        mapping=G.verify_repository_mount(row["Mounts"],config["resolved_repo_bind"],config["identity"],info,
            self.remote("authorization")["source_files"]==manifest())
        idle=self.remote("idle")
        need(idle["paused"] and not idle["active_runs"] and not idle["unsafe_unpaused_dags"] and not idle["run_exists"]
             and stopped(idle),"not paused/quiescent with exact run absent")
        self.before=self.remote("publication")
        (self.out/"identity.json").write_text(json.dumps({"mapping":mapping,"dag_mapping":dag_mapping,"authority":binding(self.a.scope_proof,self.a.project),"baseline":self.before},indent=2))
    def execute(self):
        self.refresh=Refresh(self.a); end=time.monotonic()+200
        while self.refresh.latest is None:
            need(not CANCELLED,"foreground SIGTERM requested cancellation")
            self.refresh.poll(); need(time.monotonic()<end,"initial refresh missing"); time.sleep(.5)
        self.events()
        self.triggered=True
        self.mutate(["docker","exec",self.scheduler,"airflow","dags","trigger","--run-id",self.run_id,"--conf",'{"month":"2026-01"}',DAG],"trigger")
        self.pause(False)
        end=time.monotonic()+self.a.timeout_seconds
        while time.monotonic()<end:
            need(not CANCELLED,"foreground SIGTERM requested cancellation")
            self.refresh.poll(); value=self.remote("snapshot"); self.refresh.poll()
            need(not CANCELLED,"foreground SIGTERM requested cancellation")
            with (self.out/"timeline.jsonl").open("a") as f: f.write(json.dumps(value)+"\n")
            if value["state"] in ("success","failed") and all(r["state"] in ("success","failed","upstream_failed","skipped") for r in value["tasks"].values()): break
            time.sleep(2)
        else: raise RuntimeError("fixture deadline exceeded")
        self.success(value); self.pause(True)
        idle=self.remote("idle"); need(stopped(idle),"post-run quiescence unknown")
        after=self.remote("publication"); verify_roundtrip(value,self.before,after)
        self.witness(); records={}
        for line in (self.out/"events.jsonl").read_text().splitlines():
            e=json.loads(line); a=e.get("Actor",{}).get("Attributes",{})
            if a.get("com.docker.compose.oneoff")!="True": continue
            need(a.get("org.citibike.airflow.run_id")==self.run_id and a.get("org.citibike.airflow.dag_id")==DAG,"unexpected oneoff")
            row=records.setdefault(a.get("name"),{"attrs":a,"events":{}})
            if e.get("Action") in ("create","start","die"):
                need(e["Action"] not in row["events"],"duplicate lifecycle"); row["events"][e["Action"]]=e["timeNano"]
        G.validate_dispatch(records,[value]); spans=sorted((r["events"]["start"],r["events"]["die"],name) for name,r in records.items())
        need(len(spans)==4 and all(a[1]<=b[0] for a,b in zip(spans,spans[1:])),"four nonoverlapping lifecycles required")
        verify_reports(value,self.out)
        (self.out/"final.json").write_text(json.dumps({"snapshot":value,"publication":after,"intervals":spans},indent=2))
        return {"verdict":"PASS","scope":"TARGETED_EIGHT_TASK_FIXTURE_ONLY","gate_a":"NOT_ESTABLISHED","run_id":self.run_id}
    def cleanup(self,failed):
        error=None; collector=self.collector; self.collector=None; self.monitor_refresh=False
        # Reap own readonly refresh chain FIRST; never leave it running through
        # a potentially1900s Airflow cancellation wait.
        try:
            if self.refresh:
                self.refresh.close(); self.refresh.check()
        except Exception as exc: error="refresh reap: "+str(exc)
        try:
            if self.triggered and failed:
                self.pause(True); requested=self.remote("cancel")
                (self.out/"cancel-request.json").write_text(json.dumps(requested,indent=2))
                tracked=requested["before_cancel_process_witness"]["owned_processes"]
                end=time.monotonic()+self.a.cleanup_seconds
                while True:
                    value=self.remote("idle")
                    with (self.out/"cleanup-witnesses.jsonl").open("a") as stream:
                        stream.write(json.dumps({"at_ns":time.time_ns(),"observation":value})+"\n")
                    if cancellation_stopped(value,tracked):
                        (self.out/"process-exit-witness.json").write_text(json.dumps({
                            "tracked_before":tracked,"observed_after":value["process_inventory"],
                            "all_original_identities_exited":True,"stop_confirmation":True,
                            "physical_stop_confirmed":True,"metadata_terminal_confirmed":True,
                            "full_cleanup_confirmed":True},indent=2))
                        break
                    if cancellation_physically_stopped(value, tracked) and not metadata_stopped(value):
                        (self.out/"physical-stop-metadata-pending.json").write_text(json.dumps({
                            "tracked_before":tracked,"observation":value,
                            "physical_stop_confirmed":True,"metadata_terminal_confirmed":False,
                            "full_cleanup_confirmed":False,"manual_finalization_required":True},indent=2))
                        raise RuntimeError("physical/process stop confirmed; metadata not terminal; guarded manual finalize-cancel and full postcondition required")
                    need(time.monotonic()<end,"normal cancellation quiescence unconfirmed"); time.sleep(2)
            elif self.unpaused: self.pause(True)
        except Exception as exc: error=str(exc)
        if collector:
            collector.terminate()
            try: collector.wait(timeout=10)
            except subprocess.TimeoutExpired: collector.kill(); collector.wait(timeout=5)
        for f in self.streams: f.close()
        return error

def verify_roundtrip(value,before,after):
    sys.path.insert(0,str(ROOT/"infra/airflow/launcher")); import air02_contracts as C
    rows=value["tasks"]; bronze=rows["spark_bronze"]["result"]["result"]["bronze"]
    need(C.snapshot_id(bronze["before_snapshot_id"])==before["refs"]["bronze"] and C.snapshot_id(bronze["parent_snapshot_id"])==before["refs"]["bronze"],"Bronze receipt does not extend actual before snapshot")
    new=C.snapshot_id(bronze["snapshot_id"]); need(new!=before["refs"]["bronze"] and after["refs"]["bronze"]==new,"new Bronze overwrite missing")
    silver=rows["spark_silver"]["result"]["result"]["silver"]; gate=rows["verify_silver_publication"]["result"]["result"]; trino=rows["check_trino_readiness"]["result"]["result"]
    need(silver["bronze_snapshot_id"]==new and gate["expected"]==silver and trino["expected_run_id"]==silver["run_id"] and trino["bronze_snapshot_id"]==new,"actual D7-bound chain differs")
    for key in ("silver","audit"):
        need(after["refs"][key]==C.snapshot_id(gate["status"][key]["snapshot_id"])==trino[key+"_snapshot_id"]
             and after["marks"][key]==silver,"actual after publication differs")

def verify_reports(value,out):
    sys.path.insert(0,str(ROOT/"infra/airflow/launcher")); import air02_resources as R
    reports={}
    for path in out.glob("refresh-*/report.json"):
        report=R.read_report(str(path)); reports[R.digest(report)]=report
    for task in G.TASKS[2:6]:
        proof=value["tasks"][task]["result"].get("admission")
        need(type(proof) is dict and proof.get("verdict")=="PASS" and proof.get("report_sha256") in reports,"actual admission report was not archived")
        report=reports[proof["report_sha256"]]
        need(report["report_id"]==proof["report_id"] and report["observed_at"]==proof["observed_at"],"admission report provenance differs")

def main():
    global CANCELLED
    def term(signum,frame):
        global CANCELLED
        CANCELLED=True
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--inside",choices=("authorization","configuration","dag-files","snapshot","run-absence","publication","idle","cancel","finalize-cancel"))
    p.add_argument("--expected-scope-sha256"); p.add_argument("--expected-run-id")
    p.add_argument("--refresh-worker",type=Path); p.add_argument("--project"); p.add_argument("--scope-proof",type=Path); p.add_argument("--output",type=Path)
    p.add_argument("--timeout-seconds",type=int,default=1800); p.add_argument("--cleanup-seconds",type=int,default=1900)
    a=p.parse_args()
    if a.inside: print("AIR02_FIXTURE_DATA "+json.dumps(inside(a.inside,a.expected_scope_sha256,a.expected_run_id))); return 0
    if a.refresh_worker: refresh_worker(a.scope_proof,a.project,a.refresh_worker,a.expected_scope_sha256,a.expected_run_id); return 0
    need(a.project and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest",a.project),"owned project required")
    need(a.output and a.output.is_absolute() and not a.output.exists() and a.scope_proof,"fresh output/scope required")
    a.output=a.output.resolve(); need(ROOT not in a.output.parents and a.output!=ROOT,"evidence outside source required")
    need(1<=a.timeout_seconds<=14400 and 1<=a.cleanup_seconds<=2400,"bounded budgets required")
    a.output.mkdir(); a.scenario="targeted-fixture"; driver=Fixture(a); failed=True; result={"verdict":"BLOCKED","gate_a":"NOT_ESTABLISHED"}
    previous=signal.signal(signal.SIGTERM,term)
    try: driver.preflight(); result=driver.execute(); failed=False; code=0
    except Exception as exc: result.update(reason=str(exc),run_may_be_active=driver.triggered); code=1
    finally:
        error=driver.cleanup(failed)
        if error: result.update(verdict="BLOCKED",cleanup_error=error); code=1
        (a.output/"summary.json").write_text(json.dumps(result,indent=2))
        signal.signal(signal.SIGTERM,previous)
    print(json.dumps(result)); return code
if __name__=="__main__": raise SystemExit(main())
