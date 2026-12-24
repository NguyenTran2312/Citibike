"""Targeted AIR-02 timing controls on an EXISTING owned test stack.

Setup appends air02_timing.compose.yml after the five-file fixture stack and
refreshes the independent resource report for that exact resolved identity.
Use --case inner-deadline|execution-timeout|mark-failed|all and a fresh output.
The named cases include actual clear, scheduler TERM/SIGKILL recreation and
N2 active orphan / N3 stopped-prior fixtures. This remains a targeted timing matrix, not full
AIR-02 publication/resource/recovery acceptance. No runtime has been implied
by this source implementation.

--owner-scope-proof JSON requires version1, scope AIR02_TARGETED_TIMING_ONLY,
authorized true, project, exact source_files=manifest(), images service IDs,
launcher_identity from --inside configuration, plus approval_artifact and
approval_sha256 relative to that proof directory. runs maps each case to the
exact predeclared {dag_id,run_id}; the same proof/artifacts must be present at
the existing read-only resource bind as timing-scope.json. This binds supplied Owner
authorization; it does not self-approve or require a circular Gate A PASS.
"""
import argparse,hashlib,importlib.util,json,os,re,subprocess,sys,time,uuid
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
SUPPORTED=("inner-deadline","execution-timeout","mark-failed","spark-cancel",
           "clear-running","scheduler-term-recreate","scheduler-kill-recreate","n2-reap","n3-block")
BLOCKED=()
TASK="download_trip_history"
FILES=["docker-compose.yml","infra/airflow/compose.launcher.yml","infra/airflow/compose.batch.yml","tests/integration/bat-fixture.compose.yml","tests/integration/air02.compose.yml","tests/integration/air02_timing.compose.yml"]

def need(ok,why):
    if not ok: raise RuntimeError(why)
def sha(path): return hashlib.sha256(path.read_bytes()).hexdigest()
def manifest():
    paths={ROOT/p for p in FILES}
    for directory in ("infra/airflow","tests/integration/air02_timing_dags","tests/integration/air02_timing_bin"):
        paths.update(p for p in (ROOT/directory).rglob("*") if p.is_file() and (p.suffix in (".py",".yml") or p.name=="docker"))
    paths.update(ROOT/"tests/integration"/p for p in ("air02_timing.py","air01_af.py","air01_probe.py","air01_spark_probe.py","air02_scheduler_matrix.py"))
    return {str(p.relative_to(ROOT)):sha(p) for p in sorted(paths)}

def matrix_helpers():
    spec=importlib.util.spec_from_file_location("timing_readonly_helpers",ROOT/"tests/integration/air02_scheduler_matrix.py")
    module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module

def unsafe_unpaused_dags(models,expected_dags):
    need(type(expected_dags) is set,"expected timing DAG IDs must be a set")
    return [model.dag_id for model in models
            if not model.is_paused and model.dag_id not in expected_dags]

def current_attempt_phase(snapshot,observation,prior_ids):
    current=[row for row in observation["containers"]
             if row["State"]["Running"] and row["Id"] not in prior_ids]
    if not current:
        return "waiting-for-current-attempt"
    for process in observation["launcher_processes"]:
        if (any("citibike_job.py" in part for part in process.get("argv",[]))
                and process.get("context",{}).get("AIRFLOW_CTX_TRY_NUMBER")==str(snapshot["try_number"])):
            return "current-running" if snapshot["state"]=="running" else "current-cleanup"
    return "waiting-for-current-pid"

def verify_scheduler_recovery(case,action,pending_job,witness,snapshot,records,events,dag,run):
    if not case.startswith("scheduler-"):
        return None
    need(action is True and type(pending_job) is str and pending_job,
         "scheduler recovery action and pending-job witness are mandatory")
    need(type(witness) is dict and witness.get("case")==case
         and witness.get("recovery_release_clear_completed") is True,
         "scheduler interruption/recovery was not completed")
    old,new=witness.get("old_scheduler_id"),witness.get("new_scheduler_id")
    need(type(old) is str and bool(old) and type(new) is str and bool(new) and old!=new,
         "distinct old/new scheduler IDs are mandatory")
    need(witness.get("old_image") and witness["old_image"]==witness.get("new_image"),
         "recreation image changed or is unknown")
    volume=witness.get("old_log_volume")
    need(type(volume) is list and len(volume)==1 and volume[0]
         and witness.get("new_log_volume")==volume,"same persistent log/intent volume is mandatory")
    before=witness.get("pending_before")
    need(type(before) is dict and before.get("job_id")==pending_job,
         "missing exact pending-start record before interruption")
    context=before.get("context",{})
    need(context.get("dag_id")==dag and context.get("run_id")==run
         and context.get("task_id")==TASK and type(context.get("try_number")) is int
         and context["try_number"]>=1,"pending intent context is foreign or malformed")
    before_hash=witness.get("pending_before_sha256","")
    need(type(before_hash) is str and re.fullmatch(r"[0-9a-f]{64}",before_hash),
         "missing pending-start byte hash")
    if case=="scheduler-kill-recreate":
        need(witness.get("pending_after")==before
             and witness.get("pending_after_sha256")==before_hash,
             "pending bytes did not survive hard scheduler recreation")
    else:
        need(witness.get("pending_after") is None and witness.get("pending_after_sha256") is None
             and witness.get("graceful_quiescent") is True,
             "graceful scheduler TERM did not prove complete owned quiescence")
    number=snapshot.get("try_number")
    need(type(number) is int and number>=max(2,context["try_number"]+1)
         and snapshot.get("state")=="failed","actual replacement attempt >=2 is mandatory")
    need(pending_job in records and len(records)>=2,"old and replacement lifecycles are mandatory")
    def at(rows,action,signal=None):
        matching=[e for e in rows if e.get("Action")==action and
                  (signal is None or e.get("Actor",{}).get("Attributes",{}).get("signal")==signal)]
        need(len(matching)==1,"missing/duplicate scheduler recovery lifecycle "+action)
        return matching[0]["timeNano"]
    replacements=[]
    for name,rows in records.items():
        created,start,die=at(rows,"create"),at(rows,"start"),at(rows,"die")
        need(created<=start<=die,"incomplete old/replacement lifecycle")
        attrs=rows[0].get("Actor",{}).get("Attributes",{})
        if name!=pending_job and attrs.get("org.citibike.airflow.try_number")==str(number):
            replacements.append((created,start,die,name))
    need(len(replacements)==1,"exact actual replacement-attempt lifecycle is missing")
    old_events=[e for e in events if e.get("Actor",{}).get("ID")==old]
    new_events=[e for e in events if e.get("Actor",{}).get("ID")==new]
    sig="9" if case=="scheduler-kill-recreate" else "15"
    killed,died=at(old_events,"kill",sig),at(old_events,"die")
    created,started=at(new_events,"create"),at(new_events,"start")
    old_job_died=at(records[pending_job],"die")
    need(at(records[pending_job],"start")<=killed<=old_job_died
         and killed<=died<=created<=started<=replacements[0][0],
         "scheduler signal/recreation/replacement event order is unproven")
    if case=="scheduler-term-recreate":
        need(old_job_died<=died,"graceful scheduler exited before the owned prior writer stopped")
        need(not any(e.get("Action")=="kill" and e.get("Actor",{}).get("Attributes",{}).get("signal")=="9"
                     for e in old_events),"graceful scheduler TERM escalated to outer SIGKILL")
    return {"old_scheduler_id":old,"new_scheduler_id":new,
            "replacement_attempt":number,"replacement_job_id":replacements[0][3],
            "pending_before_sha256":before_hash,"verified":True}


def completion_selectors(project,log_dir,dag,run,attempts,task_root="/opt/airflow/logs"):
    """Derive exact per-attempt names with the accepted launcher; never glob logs."""
    need(type(attempts) is int and 1<=attempts<=8,"unsupported timing attempt count")
    need(log_dir is not None and Path(log_dir).is_absolute(),"persistent launcher log directory required")
    sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
    import citibike_job as launcher
    job=launcher.JOBS["spark-probe" if dag=="air02_timing_spark_cancel" else "probe"]
    selectors=[]
    for attempt in range(1,attempts+1):
        context=launcher.load_context({"AIRFLOW_CTX_DAG_ID":dag,"AIRFLOW_CTX_DAG_RUN_ID":run,
            "AIRFLOW_CTX_TASK_ID":TASK,"AIRFLOW_CTX_TRY_NUMBER":str(attempt)})
        name=launcher.container_name(context)
        selectors.append({"project":project,"dag_id":dag,"run_id":run,"task_id":TASK,
            "attempt":attempt,"job_id":name,"job":job.name,"service":job.service,
            "task_path":str(Path(task_root)/("dag_id="+dag)/("run_id="+run)/("task_id="+TASK)/("attempt=%d.log"%attempt)),
            "persistent_path":str(Path(log_dir)/(name+".log"))})
    return selectors

def read_completion_logs(selectors):
    sources=[]; task_text=[]; total=0
    for selector in selectors:
        for kind,key in (("task","task_path"),("persistent","persistent_path")):
            path=Path(selector[key])
            need(not path.is_symlink(),"timing log symlinks are unsupported")
            if not path.exists(): continue
            before=path.stat()
            need(path.is_file() and before.st_size<=524288,"timing log exceeds bounded capture")
            with path.open("rb") as stream: data=stream.read(524289)
            after=path.stat()
            need(len(data)<=524288 and len(data)==before.st_size
                 and (before.st_ino,before.st_size,before.st_mtime_ns)==
                     (after.st_ino,after.st_size,after.st_mtime_ns),"timing log changed during capture")
            total+=len(data); need(total<=2097152,"combined log limit")
            text=data.decode("utf-8")
            sources.append(dict(selector,kind=kind,path=str(path),text=text,
                sha256=hashlib.sha256(data).hexdigest(),bytes=len(data),mtime_ns=after.st_mtime_ns))
            if kind=="task": task_text.append(text)
    from datetime import datetime,timezone
    return {"text":"\n".join(task_text),"selectors":selectors,"sources":sources,
            "captured_at":datetime.now(timezone.utc).isoformat()}

def _completion_event(event,selector):
    attrs=event.get("Actor",{}).get("Attributes",{})
    expected={"name":selector["job_id"],"com.docker.compose.project":selector["project"],
        "com.docker.compose.service":selector["service"],"org.citibike.job":selector["job"],
        "org.citibike.airflow.dag_id":selector["dag_id"],"org.citibike.airflow.run_id":selector["run_id"],
        "org.citibike.airflow.task_id":selector["task_id"],
        "org.citibike.airflow.try_number":str(selector["attempt"])}
    need(all(attrs.get(key)==value for key,value in expected.items()),
         "event ownership/attempt differs from exact completion selector")
    need(type(event.get("timeNano")) is int and event["timeNano"]>0,"event timestamp is unknown")

def _completion_stamp(value):
    from datetime import datetime
    need(type(value) is str,"completion timestamp is missing")
    try: stamp=datetime.fromisoformat(value)
    except ValueError as exc: raise RuntimeError("malformed completion timestamp") from exc
    need(stamp.tzinfo is not None and stamp.utcoffset() is not None,"completion timestamp is not aware")
    return stamp.timestamp()

def completion_results(selectors,sources,events,final_attempt,allow_no_events=False,
                       final_start=None,captured_at=None):
    """Deduplicate equal task/durable results, retaining exact source provenance."""
    need(type(selectors) is list and selectors and type(sources) is list,"completion capture missing")
    by_attempt={s["attempt"]:s for s in selectors}
    need(len(by_attempt)==len(selectors) and final_attempt in by_attempt,"completion selectors are ambiguous")
    found={}; provenance={}; source_keys=set()
    def pairs(items):
        value={}
        for key,item in items:
            need(key not in value,"duplicate completion JSON key"); value[key]=item
        return value
    for source in sources:
        selector=by_attempt.get(source.get("attempt"))
        need(selector is not None and all(source.get(k)==v for k,v in selector.items()),
             "foreign timing log selector/attempt")
        kind=source.get("kind")
        need(kind in ("task","persistent") and source.get("path")==selector[kind+"_path"],
             "timing completion source path differs from exact selector")
        source_key=(source["path"],kind)
        need(source_key not in source_keys,"duplicate completion source"); source_keys.add(source_key)
        text=source.get("text")
        need(type(text) is str and len(text.encode())<=524288
             and source.get("sha256")==hashlib.sha256(text.encode()).hexdigest(),"timing log hash mismatch")
        count=0
        for line in text.splitlines():
            if "CITIBIKE_RESULT " not in line: continue
            need(line.count("CITIBIKE_RESULT ")==1,"ambiguous completion line")
            try:
                value=json.loads(line.split("CITIBIKE_RESULT ",1)[1],object_pairs_hook=pairs,
                    parse_constant=lambda x: need(False,"nonfinite completion JSON"))
            except (ValueError,TypeError) as exc:
                raise RuntimeError("malformed completion result") from exc
            need(type(value) is dict and all(value.get(key)==selector[key] for key in
                ("project","service","job_id","job")),"foreign completion result")
            need(type(value.get("launcher_exit")) is int and type(value.get("classification")) is str,
                 "malformed launcher completion fields")
            count+=1; need(count==1,"multiple completion results in one exact source")
            started,ended=_completion_stamp(value.get("started_at")),_completion_stamp(value.get("ended_at"))
            need(started<=ended,"stale/reversed completion timestamps")
            if captured_at is not None:
                need(ended<=_completion_stamp(captured_at)+1,"completion timestamp is in the future")
            rows=[e for e in events if e.get("Action") in ("create","start","die","kill")
                  and e.get("Actor",{}).get("Attributes",{}).get("name")==selector["job_id"]]
            need(rows or allow_no_events,"completion has no exact owned event witness")
            for event in rows: _completion_event(event,selector)
            if not rows:
                need(selector["attempt"]==final_attempt and started>=_completion_stamp(final_start)-1
                     and ended<=_completion_stamp(captured_at)+1,
                     "event-free completion is stale or not the final blocked attempt")
            if rows:
                need(started<=min(e["timeNano"] for e in rows)/1e9+1
                     and ended+1>=max(e["timeNano"] for e in rows)/1e9,
                     "stale completion timestamps differ from owned lifecycle")
            job_id=selector["job_id"]
            need(job_id not in found or found[job_id]==value,"conflicting task/persistent completion results")
            found[job_id]=value
            provenance.setdefault(job_id,[]).append({key:source[key] for key in
                ("kind","path","sha256","attempt")})
    final_id=by_attempt[final_attempt]["job_id"]
    need(final_id in found,"final replacement launcher completion result is mandatory")
    values=[found[s["job_id"]] for s in selectors if s["job_id"] in found]
    proof=[{"job_id":s["job_id"],"attempt":s["attempt"],"sources":provenance[s["job_id"]]}
           for s in selectors if s["job_id"] in found]
    return values,proof


def daemon_platform(info):
    need(type(info) is dict,"Docker info is unknown")
    return {key:info.get(key) for key in ("ID","OperatingSystem","OSType","Name")}

def resolved_repository_bind(config):
    volumes=config.get("services",{}).get("airflow-scheduler",{}).get("volumes",[])
    bindings=[v for v in volumes if type(v) is dict and v.get("target")==str(ROOT)]
    need(len(bindings)==1,"resolved Compose repository binding is missing/ambiguous")
    return {key:bindings[0].get(key) for key in ("type","source","target","read_only")}

def verify_repository_mount(mounts,resolved,identity,info,content_matches):
    actual=[m for m in mounts if m.get("Destination")==str(ROOT)]
    need(len(actual)==1,"exact repository destination missing/ambiguous")
    actual=actual[0]
    need(actual.get("Type")=="bind" and actual.get("RW") is False,
         "repository must be an actual read-only bind")
    need(resolved=={"type":"bind","source":str(ROOT),"target":str(ROOT),"read_only":True},
         "current resolved Compose repository source/read-only mapping differs")
    need(content_matches is True,"full host/scheduler source manifest differs")
    if actual.get("Source")==str(ROOT):
        verification="direct-bind"
    else:
        need(type(actual.get("Source")) is str and re.fullmatch(
             r"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/[0-9a-f]{64}",
             actual["Source"]) is not None,"unrecognized Docker Desktop bridge source")
        need(identity.get("platform")=="docker-desktop" and identity.get("daemon_id")
             and identity["daemon_id"]==info.get("ID")
             and info.get("OperatingSystem")=="Docker Desktop" and info.get("OSType")=="linux",
             "Desktop bridge requires independently bound actual Desktop daemon/platform")
        verification="docker-desktop-bridge"
    return {"verification":verification,
            "observed_bind":{key:actual.get(key) for key in ("Type","Source","Destination","RW")},
            "resolved_compose_bind":resolved,
            "daemon_platform":daemon_platform(info),
            "full_source_manifest_equal":True}


def dag_file_manifest(path):
    """Complete bounded file manifest, shared with the fixed stdlib container probe."""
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
            after=child.stat()
            total+=len(data)
            if (len(data)>262144 or total>1048576 or len(data)!=before.st_size
                    or (before.st_ino,before.st_size,before.st_mtime_ns)!=
                       (after.st_ino,after.st_size,after.st_mtime_ns)):
                raise RuntimeError("DAG manifest file changed or exceeds bound")
            files[child.relative_to(root).as_posix()]=hashlib.sha256(data).hexdigest()
    if not files:
        raise RuntimeError("DAG manifest is empty")
    return dict(sorted(files.items()))

def dag_manifest_probe():
    # Fixed code only: the webserver needs neither ROOT imports nor a Docker socket.
    import inspect
    return inspect.getsource(dag_file_manifest)+"\nimport json\nprint(json.dumps(dag_file_manifest('/opt/airflow/dags'),sort_keys=True))"

def resolved_dag_binds(config):
    result={}
    for service in ("airflow-init","airflow-scheduler","airflow-webserver"):
        mounts=[v for v in config.get("services",{}).get(service,{}).get("volumes",[])
                if type(v) is dict and v.get("target")=="/opt/airflow/dags"]
        need(len(mounts)==1,"resolved timing DAG mount is missing/ambiguous")
        result[service]={key:mounts[0].get(key) for key in ("type","source","target","read_only")}
    return result

def verify_dag_mount(mounts,resolved,service,identity,info,expected,observed,running):
    need(service in ("airflow-init","airflow-scheduler","airflow-webserver"),"unknown DAG mount service")
    source=str(ROOT/"tests/integration/air02_timing_dags")
    actual=[m for m in mounts if m.get("Destination")=="/opt/airflow/dags"]
    need(len(actual)==1 and actual[0].get("Type")=="bind" and actual[0].get("RW") is False,
         "timing DAG mount must be an exact actual read-only bind")
    actual=actual[0]
    need(resolved=={"type":"bind","source":source,"target":"/opt/airflow/dags","read_only":True},
         "resolved Compose timing DAG source/read-only mapping differs")
    need(type(expected) is dict and bool(expected)
         and all(type(k) is str and type(v) is str and re.fullmatch(r"[0-9a-f]{64}",v)
                 for k,v in expected.items()),"expected complete DAG manifest is unknown")
    direct=actual.get("Source")==source
    if service=="airflow-init":
        need(direct,"init requires the unchanged direct DAG bind source")
    else:
        need(running is True,"timing scheduler/webserver must be running")
    if not direct:
        need(type(actual.get("Source")) is str and re.fullmatch(
            r"/run/desktop/mnt/host/wsl/docker-desktop-bind-mounts/Ubuntu/[0-9a-f]{64}",
            actual["Source"]) is not None,"unrecognized timing DAG Desktop bridge source")
        need(identity.get("platform")=="docker-desktop" and bool(identity.get("daemon_id"))
             and identity["daemon_id"]==info.get("ID") and info.get("OperatingSystem")=="Docker Desktop"
             and info.get("OSType")=="linux","DAG bridge needs independent matching Desktop daemon/platform")
    if running:
        need(type(observed) is dict and observed==expected,"actual complete mounted DAG manifest differs")
    else:
        need(service=="airflow-init" and direct,"only exited direct-bind init can omit content execution")
    return {"service":service,"verification":"direct-bind" if direct else "docker-desktop-bridge",
            "observed_bind":{k:actual.get(k) for k in ("Type","Source","Destination","RW")},
            "resolved_compose_bind":resolved,"daemon_platform":daemon_platform(info),
            "complete_manifest_sha256":hashlib.sha256(json.dumps(expected,sort_keys=True).encode()).hexdigest(),
            "mounted_manifest_equal":True if running else None,
            "exited_init_direct_only":not running}


def authorization_binding(path,project,case,dag,run):
    path=Path(path).resolve()
    need(path.is_file() and path.stat().st_size<=1048576,"bounded Owner proof required")
    before=sha(path); proof=json.loads(path.read_text())
    need(proof.get("contract_version")==1 and proof.get("scope")=="AIR02_TARGETED_TIMING_ONLY"
         and proof.get("authorized") is True and proof.get("project")==project,
         "Owner timing scope authorization required")
    need(proof.get("source_files")==manifest(),"Owner timing source binding changed")
    need(case in SUPPORTED and proof.get("runs",{}).get(case)=={"dag_id":dag,"run_id":run}
         and dag=="air02_timing_"+case.replace("-","_"),
         "Owner authorization does not name this exact case/DAG/run")
    artifact=(path.parent/proof["approval_artifact"]).resolve()
    need(path.parent in artifact.parents and artifact.is_file()
         and artifact.stat().st_size<=1048576 and sha(artifact)==proof.get("approval_sha256"),
         "Owner approval artifact binding changed")
    need(sha(path)==before,"Owner authorization changed while reading")
    return {"proof_sha256":before,"project":project,"case":case,"dag_id":dag,"run_id":run,
            "approval_sha256":proof["approval_sha256"],
            "source_sha256":hashlib.sha256(json.dumps(proof["source_files"],sort_keys=True).encode()).hexdigest()}

def bound_authorization(dag,run):
    path=Path("/opt/airflow/air02-resource/timing-scope.json")
    need(os.statvfs(str(path.parent)).f_flag & os.ST_RDONLY,
         "timing authorization must be on the existing read-only report bind")
    project=os.environ.get("CITIBIKE_COMPOSE_PROJECT","")
    need(re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest",project) is not None,
         "owned timing project required")
    cases=[case for case in SUPPORTED if dag=="air02_timing_"+case.replace("-","_")]
    need(len(cases)==1,"unknown timing case/DAG")
    return authorization_binding(path,project,cases[0],dag,run)

def authorize_inside(dag,run):
    binding=bound_authorization(dag,run)
    path=Path("/opt/airflow/air02-resource/timing-scope.json")
    proof=json.loads(path.read_text())
    need(inside("configuration",None,None)==proof["launcher_identity"],
         "current resolved launch identity changed before metadata mutation")
    need(bound_authorization(dag,run)==binding,"bound proof changed before metadata mutation")
    return proof

def inside(mode,dag,run):
    if mode=="authorization":
        return bound_authorization(dag,run)
    if mode in ("clear","prepare","release"):
        authorize_inside(dag,run)
    sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
    import citibike_job as launcher
    import air02_resources as resources
    import air02_spark_reader as spark
    from airflow.models import DagBag,DagModel,DagRun,TaskInstance
    from airflow.configuration import conf
    from airflow.utils.session import create_session
    cfg=launcher.load_config(dict(os.environ))
    if mode=="manifest": return manifest()
    if mode=="configuration":
        import air02_launch,air02_docker,inspect
        image=subprocess.run(["docker","image","inspect",os.environ["AIR02_PYTHON_IMAGE"],"--format","{{json .Id}}"],capture_output=True,text=True,timeout=10,check=True)
        need(len(image.stdout)<4096,"image diagnostic bound")
        observed_cfg=air02_launch.observation_config(cfg)
        info,context,rendered=resources.docker_observations(observed_cfg)
        return {"identity":resources.observe_identity(observed_cfg),
                "resolved_repo_bind":resolved_repository_bind(rendered),
                "resolved_dag_binds":resolved_dag_binds(rendered),
                "timing_dag_manifest":dag_file_manifest(ROOT/"tests/integration/air02_timing_dags"),
                "daemon_platform":daemon_platform(info),
                "probe_image_id":json.loads(image.stdout),"compose_files":list(cfg.compose_files),
                "G":cfg.stop_grace,"D":cfg.docker_timeout,"S":cfg.spark_confirm_seconds,
                "lock":cfg.lock_wait,"launcher_log_dir":cfg.log_dir,"observation":inspect.signature(spark.bounded_fetch).parameters["timeout"].default,
                "reader_cleanup":inspect.signature(spark.bounded_fetch).parameters["cleanup_timeout"].default,
                "max_oneoffs":inspect.signature(air02_docker.wrap).parameters["max_oneoffs"].default,
                "killed_task_cleanup_time":conf.getint("core","killed_task_cleanup_time"),
                "zombie_threshold":conf.getint("scheduler","scheduler_zombie_task_threshold")}
    if mode=="shape":
        bag=DagBag(dag_folder="/opt/airflow/dags",include_examples=False,safe_mode=False)
        expected_dags={"air02_timing_"+c.replace("-","_") for c in SUPPORTED}
        need(not bag.import_errors and set(bag.dags)==expected_dags,"timing-only DAG import mismatch")
        for case in SUPPORTED:
            task=bag.dags["air02_timing_"+case.replace("-","_")].get_task(TASK)
            need(task.skip_on_exit_code==[] and task.retries==0,"timing operator failure settings changed")
            deadline=10 if case in ("inner-deadline","n2-reap","n3-block") else 900
            expected_command="exec python3 /opt/airflow/launcher/citibike_job.py run "+(
                "spark-probe" if case=="spark-cancel" else "probe")+" --deadline-seconds "+str(deadline)+(
                "" if case=="spark-cancel" else " --scenario ignore-term")
            need(task.bash_command==expected_command,"exact accepted timing command mismatch")
            expected_outer=40 if case=="execution-timeout" else 2400
            need(task.execution_timeout.total_seconds()==expected_outer,"actual outer timeout mismatch")
        with create_session() as session:
            unsafe=unsafe_unpaused_dags(session.query(DagModel).all(),expected_dags)
            active=session.query(DagRun).filter(DagRun.state.in_(("running","queued"))).count()
        return {"unsafe_unpaused_dags":unsafe,"active_runs":active}
    if mode=="observe":
        import air02_docker
        observed=air02_docker.wrap(launcher,launcher.Docker(timeout=cfg.docker_timeout))
        # N3 is an intentionally over-cap fixture. This independent observer
        # reads at most three, while the launcher under test still enforces two.
        raw=observed.call(["docker","ps","-a","-q","--no-trunc","--filter",
                          "label="+launcher.COMPOSE_PROJECT_LABEL+"="+cfg.project,
                          "--filter","label="+launcher.COMPOSE_ONEOFF_LABEL+"=True"])
        need(raw.returncode==0,"oneoff observation failed")
        ids=raw.stdout.split()
        need(len(ids)<=3 and all(launcher.CONTAINER_ID_RE.match(x) for x in ids),
             "unknown or greater-than-three timing fixture backlog")
        containers=observed.inspect(ids)
        apps=launcher.batch_apps(spark.bounded_fetch(cfg.spark_master_url))
        intent=launcher.StartIntent(cfg).read()
        processes=[]
        for directory in Path("/proc").iterdir():
            if not directory.name.isdigit(): continue
            try:
                argv=(directory/"cmdline").read_bytes().decode().split("\0")
                if not any("citibike_job.py" in x or "air02_spark_reader.py" in x for x in argv): continue
                fields=(directory/"environ").read_bytes().decode().split("\0")
                allowed={"AIRFLOW_CTX_DAG_ID","AIRFLOW_CTX_DAG_RUN_ID",
                         "AIRFLOW_CTX_TASK_ID","AIRFLOW_CTX_TRY_NUMBER"}
                context={key:value for key,value in
                         (entry.split("=",1) for entry in fields if "=" in entry)
                         if key in allowed}
                if dag and (context.get("AIRFLOW_CTX_DAG_ID")!=dag or
                            context.get("AIRFLOW_CTX_DAG_RUN_ID")!=run):
                    continue
                pid=int(directory.name)
                processes.append({"pid":pid,"pgid":os.getpgid(pid),"argv":argv[:12],
                                  "context":context})
            except (OSError,UnicodeError): continue
        return {"containers":json.loads(matrix_helpers().inspect_artifact(json.dumps(containers))),
                "batch_apps":apps,"intent":intent,"intent_path":cfg.lock_path+".pending",
                "intent_sha256":sha(Path(cfg.lock_path+".pending")) if intent is not None else None,
                "launcher_processes":processes}
    need(mode in ("snapshot","logs","clear","prepare","release") and dag in {"air02_timing_"+c.replace("-","_") for c in SUPPORTED}
         and run and run.startswith("manual__air02_timing_"),"read-only owned metadata selector required")
    with create_session() as session:
        dr=session.query(DagRun).filter_by(dag_id=dag,run_id=run).one()
        ti=session.query(TaskInstance).filter_by(dag_id=dag,run_id=run,task_id=TASK).one()
        if mode in ("clear","prepare","release"):
            need(dr.conf=={} and ti.map_index==-1,"unexpected timing metadata scope")
            model=session.query(DagModel).filter_by(dag_id=dag).one()
            need(model.is_paused,"pause timing DAG before owned metadata mutation")
            if mode=="clear":
                from airflow.models.taskinstance import clear_task_instances
                bag=DagBag(dag_folder="/opt/airflow/dags",include_examples=False,safe_mode=False)
                need(not bag.import_errors and dag in bag.dags,"timing DAG import failed")
                clear_task_instances([ti],session=session,dag=bag.dags[dag],dag_run_state="queued")
            elif mode=="prepare":
                need(ti.state is None and dr.state=="queued","prepare only the fresh queued fixture")
                count=2 if dag.endswith("n2_reap") else 3
                need(dag.endswith(("n2_reap","n3_block")),"prior fixture selector mismatch")
                ti.try_number=count
            else:
                token=hashlib.sha256(run.encode()).hexdigest()
                target=Path(cfg.log_dir)/("timing-release-"+token+".json")
                with target.open("w") as stream:
                    json.dump({"dag_id":dag,"run_id":run},stream); stream.flush(); os.fsync(stream.fileno())
            return {"applied":mode,"dag_id":dag,"run_id":run}
        if mode=="snapshot":
            return {"run_state":dr.state,"state":ti.state,"try_number":ti.try_number,
                    "start":ti.start_date.isoformat() if ti.start_date else None,
                    "end":ti.end_date.isoformat() if ti.end_date else None}
        selectors=completion_selectors(cfg.project,cfg.log_dir,dag,run,ti.try_number)
        return read_completion_logs(selectors)

class Timing:
    def __init__(self,args):
        self.a=args; self.n=0; self.scheduler=None; self.collector=None; self.streams=[]
        self.may_be_unpaused=False; self.dag=None; self.run=None
    def cmd(self,argv,timeout=180):
        self.n+=1; path=self.a.output/("command-%04d"%self.n)
        path.with_suffix(".argv.json").write_text(json.dumps(argv))
        measurement={"argv":argv,"timeout_seconds":timeout,"start_wall_ns":time.time_ns(),
                     "start_monotonic_ns":time.monotonic_ns(),"outcome":"UNKNOWN"}
        try:
            result=subprocess.run(argv,capture_output=True,text=True,timeout=timeout,check=False)
            measurement.update(outcome="completed",returncode=result.returncode)
        except BaseException as exc:
            measurement["outcome"]=type(exc).__name__
            raise
        finally:
            measurement.update(end_wall_ns=time.time_ns(),end_monotonic_ns=time.monotonic_ns())
            measurement["elapsed_seconds"]=(measurement["end_monotonic_ns"]-measurement["start_monotonic_ns"])/1e9
            path.with_suffix(".measurement.json").write_text(json.dumps(measurement,sort_keys=True))
        need(len(result.stdout.encode())<=4194304 and len(result.stderr.encode())<=4194304,"bounded diagnostics exceeded")
        if argv[:2]==["docker","inspect"]:
            try: stdout=matrix_helpers().inspect_artifact(result.stdout)
            except Exception: stdout='{"inspect":"invalid/redacted"}'
            stderr="inspect diagnostics redacted"
        elif argv[:2]==["docker","info"]:
            try: stdout=json.dumps(daemon_platform(json.loads(result.stdout)),sort_keys=True)
            except (ValueError,RuntimeError): stdout='{"docker_info":"invalid/redacted"}'
            stderr="Docker info diagnostics redacted"
        else: stdout,stderr=result.stdout,result.stderr
        path.with_suffix(".stdout").write_text(stdout); path.with_suffix(".stderr").write_text(stderr)
        need(result.returncode==0,"command failed: "+str(path))
        if self.collector: need(self.collector.poll() is None,"event collector exited")
        return result.stdout
    def remote(self,mode):
        if mode in ("clear","prepare","release"):
            self.guard_mutation("metadata-"+mode)
        argv=["docker","exec",self.scheduler,"python3","-B",str(ROOT/"tests/integration/air02_timing.py"),"--inside",mode]
        if self.dag: argv+=["--dag",self.dag,"--run-id",self.run]
        lines=[line[18:] for line in self.cmd(argv).splitlines() if line.startswith("AIR02_TIMING_DATA ")]
        need(len(lines)==1,"metadata result missing")
        return json.loads(lines[0])
    def preflight(self):
        proof_path=self.a.owner_scope_proof.resolve(); proof=json.loads(proof_path.read_text())
        need(proof.get("contract_version")==1 and proof.get("scope")=="AIR02_TARGETED_TIMING_ONLY"
             and proof.get("authorized") is True and proof.get("project")==self.a.project,"Owner timing scope authorization required")
        need(proof.get("source_files")==manifest(),"timing source drift")
        artifact=(proof_path.parent/proof["approval_artifact"]).resolve()
        need(proof_path.parent in artifact.parents and sha(artifact)==proof.get("approval_sha256"),"approval artifact binding failed")
        need(os.environ.get("AIR02_COMPOSE_PROJECT")==self.a.project and os.environ.get("CITIBIKE_HOST_REPO")==str(ROOT),"owned exact deployment env required")
        ids=self.cmd(["docker","ps","-aq","--filter","label=com.docker.compose.project="+self.a.project]).split()
        need(ids,"owned existing stack required")
        services={}
        for row in json.loads(self.cmd(["docker","inspect"]+ids)):
            labels=row["Config"]["Labels"]
            need(labels.get("com.docker.compose.project")==self.a.project,"foreign project")
            if labels.get("com.docker.compose.oneoff")=="True":
                need(not row["State"]["Running"],"existing active oneoff")
                continue
            services.setdefault(labels.get("com.docker.compose.service"),[]).append(row)
        for service in ("airflow-init","airflow-scheduler","airflow-webserver"):
            need(len(services.get(service,[]))==1 and services[service][0]["Image"]==proof["images"][service],"pinned Airflow identity mismatch")
        self.dag_service_ids={service:services[service][0]["Id"]
                              for service in ("airflow-init","airflow-scheduler","airflow-webserver")}
        need(len({services[x][0]["Image"] for x in ("airflow-init","airflow-scheduler","airflow-webserver")})==1,"Airflow image drift")
        scheduler=services["airflow-scheduler"][0]; need(scheduler["State"]["Running"],"scheduler stopped")
        self.scheduler=scheduler["Id"]
        env=dict(x.split("=",1) for x in scheduler["Config"]["Env"] if "=" in x)
        need(env.get("AIR02_TIMING_SCOPE")=="owned-targeted-timing-only" and env.get("CITIBIKE_ENABLE_TEST_JOBS")=="1" and env.get("CITIBIKE_COMPOSE_PROJECT")==self.a.project,"test-only launcher scope missing")
        need(any(m.get("Destination")=="/opt/airflow/logs" and m.get("Type")=="volume" for m in scheduler["Mounts"]),"persistent log/intent volume missing")
        # Docker Desktop rewrites the whole-repository source to a WSL bridge.
        # Independently bind actual daemon/platform, resolved Compose source and
        # complete mounted source bytes before accepting only that known mapping.
        current_configuration=self.remote("configuration")
        need(current_configuration==proof["launcher_identity"],"configuration differs from Owner source proof")
        host_info=json.loads(self.cmd(["docker","info","--format","{{json .}}"]))
        need(daemon_platform(host_info)==current_configuration["daemon_platform"],
             "host/scheduler Docker platform or daemon differs")
        self.repository_mapping=verify_repository_mount(
            scheduler["Mounts"],current_configuration["resolved_repo_bind"],
            current_configuration["identity"],host_info,
            self.remote("manifest")==manifest())
        self.proof=proof
        self.dag_mappings=self.verify_dag_mappings(current_configuration,host_info)
        self.repository_mapping["source_manifest_sha256"]=hashlib.sha256(
            json.dumps(manifest(),sort_keys=True).encode()).hexdigest()
        self.proof=proof
        resource=[m for m in scheduler["Mounts"] if m.get("Destination")=="/opt/airflow/air02-resource"]
        need(len(resource)==1 and resource[0].get("Type")=="bind" and not resource[0].get("RW")
             and Path(resource[0]["Source"]).resolve()==proof_path.parent
             and proof_path.name=="timing-scope.json",
             "host proof is not in the scheduler's exact read-only authorization bind")
        self.bound_authorization_dir=proof_path.parent
        entry=proof.get("runs",{}).get(self.a.case)
        need(type(entry) is dict and entry.get("dag_id")=="air02_timing_"+self.a.case.replace("-","_")
             and re.fullmatch(r"manual__air02_timing_[a-z0-9_]{8,120}",entry.get("run_id","")),
             "predeclared exact timing DAG/run required in scope proof")
        self.dag=entry["dag_id"]; self.run=entry["run_id"]
        self.identity=proof["launcher_identity"]; self.source=manifest()
        self.handshake()
        need(self.identity.get("zombie_threshold")==60,"timing zombie threshold must be the recorded60s")
        self.revalidate()
        config=self.identity
        need([config[k] for k in ("G","D","S","lock","observation","reader_cleanup","max_oneoffs")]==[30,60,90,120,10,1,2],"lifecycle/observation/cap contract changed")
        need(config["compose_files"]==FILES and config["killed_task_cleanup_time"]==1800,"test configuration differs from authorization")
        need(config["probe_image_id"]==proof["images"]["air01-probe"],"resolved accepted probe image drift")
        shape=self.remote("shape"); need(shape=={"unsafe_unpaused_dags":[],"active_runs":0},"non-timing DAG active or concurrent run")
        observe=self.remote("observe")
        need(not observe["containers"] and observe["intent"] is None and not observe["batch_apps"],"N0 timing precondition not quiescent")
        (self.a.output/"identity.json").write_text(json.dumps({"source_files":self.source,"launcher_identity":self.identity,"owner_scope_sha256":sha(proof_path),"repository_mapping":self.repository_mapping,"dag_mount_mappings":self.dag_mappings,"scope":"selected targeted timing; N2 deliberately injects two active prior probes, N3 retains three stopped fixtures"},indent=2))
    def handshake(self,offline=False):
        host=authorization_binding(self.a.owner_scope_proof,self.a.project,self.a.case,self.dag,self.run)
        if offline:
            # The old scheduler is intentionally gone. Re-read the exact source
            # directory previously witnessed as its RO bind, not a user-chosen
            # replacement path. The live handshake authorized this one case.
            need(self.a.owner_scope_proof.resolve().parent==self.bound_authorization_dir
                 and host==self.last_live_binding,
                 "recreation proof no longer matches the witnessed read-only bind")
        else:
            bound=self.remote("authorization")
            need(host==bound,"host proof differs from the actual read-only bound authorization")
            self.last_live_binding=bound
        return host
    def guard_mutation(self,action,offline=False):
        self.handshake(offline=offline)
        if offline:
            # No credential-bearing config render is archived.
            sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
            import citibike_job as launcher
            import air02_resources as resources
            import air02_launch
            env=dict(os.environ,CITIBIKE_COMPOSE_FILES=",".join(FILES),
                     CITIBIKE_COMPOSE_PROJECT=self.a.project,CITIBIKE_HOST_REPO=str(ROOT))
            cfg=launcher.load_config(env)
            current=resources.observe_identity(air02_launch.observation_config(cfg))
            expected=self.identity["identity"]
            # Host/inside context aliases may differ, but must name the same
            # observed daemon and exact resolved config/images/mounts.
            need({k:v for k,v in current.items() if k!="context"}==
                 {k:v for k,v in expected.items() if k!="context"},
                 "resolved launcher identity changed before recreation")
            # Only the authorized interrupted scheduler is absent here. Recheck
            # webserver/init DAG mounts before recreating it; revalidate all three
            # immediately after recreation before clear/release/unpause.
            self.dag_mappings=self.verify_dag_mappings(self.identity,omit_scheduler=True)
        else:
            self.revalidate()
        final=self.handshake(offline=offline)
        with (self.a.output/"mutation-authorizations.jsonl").open("a") as stream:
            stream.write(json.dumps({"action":action,"checked_at_ns":time.time_ns(),
                                     "binding":final,"offline_recreation":offline})+"\n")
    def mutate(self,argv,action,timeout=180,offline=False):
        self.guard_mutation(action,offline=offline)
        return self.cmd(argv,timeout=timeout)
    def verify_dag_mappings(self,configuration,info=None,omit_scheduler=False):
        need(hasattr(self,"dag_service_ids"),"owned DAG service selectors are missing")
        info=info if info is not None else json.loads(self.cmd(["docker","info","--format","{{json .}}"]))
        need(daemon_platform(info)==configuration["daemon_platform"],"DAG observer daemon/platform changed")
        expected=dag_file_manifest(ROOT/"tests/integration/air02_timing_dags")
        need(expected==configuration["timing_dag_manifest"],"host complete DAG manifest changed")
        selected={service:cid for service,cid in self.dag_service_ids.items()
                  if not (omit_scheduler and service=="airflow-scheduler")}
        rows=json.loads(self.cmd(["docker","inspect"]+list(selected.values())))
        need(len(rows)==len(selected),"exact owned Airflow DAG service set is required")
        mappings=[]
        for service,cid in selected.items():
            matches=[row for row in rows if row.get("Id")==cid]
            need(len(matches)==1,"actual DAG service identity is missing/ambiguous")
            row=matches[0]; labels=row.get("Config",{}).get("Labels",{})
            need(labels.get("com.docker.compose.project")==self.a.project
                 and labels.get("com.docker.compose.service")==service
                 and row.get("Image")==self.proof["images"][service],"DAG service ownership/image changed")
            running=row.get("State",{}).get("Running")
            need(type(running) is bool,"DAG service running state is unknown")
            observed=None
            if running:
                raw=self.cmd(["docker","exec",cid,"python3","-I","-B","-c",dag_manifest_probe()],timeout=30)
                need(len(raw.encode())<=65536,"mounted DAG manifest output exceeds bound")
                observed=json.loads(raw)
            mappings.append(verify_dag_mount(row.get("Mounts",[]),
                configuration["resolved_dag_binds"][service],service,configuration["identity"],info,
                expected,observed,running))
        with (self.a.output/"dag-mount-verifications.jsonl").open("a") as stream:
            stream.write(json.dumps({"checked_at_ns":time.time_ns(),"mappings":mappings,
                                     "scheduler_intentionally_offline":omit_scheduler},sort_keys=True)+"\n")
        return mappings
    def revalidate(self):
        need(manifest()==self.source and self.remote("manifest")==self.source
             and self.remote("configuration")==self.identity,
             "current host/scheduler source or resolved tags/config drift")
        self.dag_mappings=self.verify_dag_mappings(self.identity)
    def events(self):
        for name in ("events.jsonl","events.stderr"): self.streams.append((self.a.output/name).open("wb"))
        self.collector=subprocess.Popen(["docker","events","--since",str(int(time.time())-1),"--filter","type=container","--filter","label=com.docker.compose.project="+self.a.project,"--format","{{json .}}"],stdout=self.streams[0],stderr=self.streams[1])
        self.witness()
    def witness(self):
        before=time.time_ns(); self.cmd(["docker","exec",self.scheduler,"true"])
        end=time.monotonic()+10
        while time.monotonic()<end:
            need(self.collector.poll() is None,"collector died")
            events=[json.loads(line) for line in (self.a.output/"events.jsonl").read_text().splitlines()]
            if any(e.get("timeNano",0)>=before and e.get("Action","").startswith("exec_die") for e in events): return
            time.sleep(.2)
        raise RuntimeError("event stream lacks fresh owned witness")
    def pause(self,value):
        if not value:
            self.revalidate(); self.may_be_unpaused=True
        self.mutate(["docker","exec",self.scheduler,"airflow","dags","pause" if value else "unpause",self.dag],
                    "pause" if value else "unpause")
        if value: self.may_be_unpaused=False
    def execute(self):
        case=self.a.case; entry=self.proof["runs"][case]
        self.dag=entry["dag_id"]; self.run=entry["run_id"]
        self.baseline=[]; self.baseline_ids=[]; self.pending_job=None; self.recovery_action=False
        self.recreation_witness=None; self.retired_ids=set()
        self.revalidate(); self.events()
        self.mutate(["docker","exec",self.scheduler,"airflow","dags","trigger","--run-id",self.run,"--conf","{}",self.dag],"trigger")
        if case in ("n2-reap","n3-block"):
            self.prepare_backlog(2 if case=="n2-reap" else 3)
        self.pause(False)
        end=time.monotonic()+self.a.timeout_seconds; running=False; marked=False
        history=[]; missing_pid_since=None
        while time.monotonic()<end:
            snap=self.remote("snapshot"); obs=self.remote("observe")
            history.append({"observed_ns":time.time_ns(),"ti":snap,"observation":obs})
            with (self.a.output/"timeline.jsonl").open("a") as f: f.write(json.dumps(history[-1])+"\n")
            if case in ("n2-reap","n3-block") and snap["state"] in ("running","failed"):
                need(snap["try_number"]==(3 if case=="n2-reap" else 4),
                     "actual scheduler attempt does not follow the prepared prior fixture attempts")
            live=[r for r in obs["containers"] if r["State"]["Running"]]
            phase=current_attempt_phase(snap,obs,set(self.baseline_ids)|self.retired_ids)
            if phase=="waiting-for-current-pid":
                missing_pid_since=missing_pid_since or time.monotonic()
                need(time.monotonic()-missing_pid_since<=30,
                     "current attempt PID/PGID witness did not arrive within bounded30s")
            else:
                missing_pid_since=None
            if phase in ("current-running","current-cleanup"):
                running=True
            if phase=="current-running":
                if case in ("mark-failed","spark-cancel") and not marked:
                    if case=="spark-cancel" and "citibike-trips-air01-probe" not in obs["batch_apps"]:
                        time.sleep(1)
                        continue
                    self.revalidate()
                    self.mutate(["docker","exec",self.scheduler,"python3",str(ROOT/"tests/integration/air01_af.py"),"mark-failed",self.dag,self.run,TASK],"mark-failed")
                    marked=True
                if case=="clear-running" and not self.recovery_action:
                    self.pause(True); self.remote("clear")
                    self.retired_ids.update(row["Id"] for row in live)
                    self.recovery_action=True
                if case.startswith("scheduler-") and not self.recovery_action:
                    # Require durable unresolved start AND live owned container
                    # before the scheduler interruption, rather than assuming
                    # client death or a cleared marker proves persistence.
                    if obs["intent"] is None:
                        time.sleep(.2)
                        continue
                    self.interrupt_scheduler(obs,case)
                    self.recovery_action=True
                    continue
            if self.recovery_action and case=="clear-running" and not live and not obs["batch_apps"] and obs["intent"] is None and not self.may_be_unpaused:
                self.remote("release"); self.pause(False)
                running=False
                continue
            if (running or case=="n3-block") and snap["state"]=="failed" and not live and not obs["batch_apps"] and obs["intent"] is None:
                if case.startswith("scheduler-"):
                    need(self.recovery_action and self.pending_job and self.recreation_witness,
                         "scheduler pending witness/interruption/recreation never happened")
                    need(snap["try_number"]>=2,"replacement attempt never ran")
                break
            time.sleep(2)
        else: raise RuntimeError("timing budget expired; pending/container state remains UNKNOWN")
        self.final_snapshot=snap
        self.witness(); capture=self.remote("logs"); logs=capture["text"]
        (self.a.output/"task.log").write_text(logs)
        (self.a.output/"completion-capture.json").write_text(json.dumps(capture,indent=2))
        need("AIR02_TIMING_TASK " in logs,"missing actual task PID/PGID telemetry")
        selectors=capture["selectors"]
        expected_selectors=completion_selectors(self.a.project,self.identity["launcher_log_dir"],
            self.dag,self.run,snap["try_number"])
        need(selectors==expected_selectors,"captured completion selectors differ from exact owned context")
        all_events=[json.loads(line) for line in (self.a.output/"events.jsonl").read_text().splitlines()]
        values,provenance=completion_results(selectors,capture["sources"],all_events,snap["try_number"],
            case=="n3-block",snap.get("start"),capture["captured_at"])
        self.result_selectors={s["job_id"]:s for s in selectors}
        final_id=selectors[-1]["job_id"]
        value=next(v for v in values if v["job_id"]==final_id)
        expected="TIMEOUT_STOPPED" if case in ("inner-deadline","n2-reap","clear-running","scheduler-term-recreate","scheduler-kill-recreate") else "CANCELLED_STOPPED"
        if case=="n3-block":
            need(value.get("launcher_exit")==65 and value.get("classification")=="BLOCKED"
                 and "exceeds observation bound 2" in json.dumps(value),"N3 did not block before dispatch")
        else:
            need(value.get("launcher_exit")==67 and value.get("classification")==expected,"unexpected launcher cancellation classification")
        service="air01-spark-probe" if case=="spark-cancel" else "air01-probe"
        need(value.get("project")==self.a.project and value.get("service")==service,"probe ownership mismatch")
        admission=value.get("air02_admission",{})
        if case!="n3-block":
            need(admission.get("proof",{}).get("stage")==TASK and admission.get("proof",{}).get("verdict")=="PASS","AIR02 opt-in dispatch was not witnessed")
        if case in ("execution-timeout","mark-failed","spark-cancel","clear-running"):
            need(re.search(r"Sending.*SIGTERM.*(?:group|PGID)",logs) is not None,"actual Airflow process-group signal log missing")
        self.oracle(values)
        return {"verdict":"PASS","case":case,"run_id":self.run,"scope":"selected owned timing control only; not full Gate A","launcher":value,"completion_provenance":provenance}
    def prepare_backlog(self,count):
        self.remote("prepare")
        sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
        import citibike_job as launcher
        for number in range(1,count+1):
            ctx=launcher.TaskContext(self.dag,self.run,TASK,number)
            name=launcher.container_name(ctx)
            argv=self.compose()+["run","-d","--no-deps","--name",name]
            for key,value in (("org.citibike.airflow.dag_id",self.dag),
                              ("org.citibike.airflow.run_id",self.run),
                              ("org.citibike.airflow.task_id",TASK),
                              ("org.citibike.airflow.try_number",str(number)),
                              ("org.citibike.job","probe"),("org.citibike.role","writer")):
                argv+=["--label",key+"="+value]
            self.mutate(argv+["-e","AIR01_SCENARIO="+("ignore-term" if count==2 else "exit0"),"air01-probe"],
                        "create-prior-fixture-"+str(number))
            limit=time.monotonic()+30
            while time.monotonic()<limit:
                row=json.loads(self.cmd(["docker","inspect",name]))[0]
                if count==2 and row["State"]["Running"]:
                    need(row["State"].get("Pid",0)>0,"active prior process witness missing")
                    break
                if count==3 and not row["State"]["Running"] and row["State"].get("Status")=="exited":
                    need(row["State"].get("ExitCode")==0,"backlog probe did not exit normally")
                    break
                time.sleep(.2)
            else: raise RuntimeError("fixture backlog exit is unknown")
            self.baseline.append(name); self.baseline_ids.append(row["Id"])
        (self.a.output/"prior-fixtures.json").write_text(json.dumps({"N":count,"names":self.baseline,"kind":"two active ignore-term prior probes injected deliberately" if count==2 else "three stopped accepted exit0 probes",
                "replacement_scope":"current TI counter prepared to N before actual scheduler dispatch; no business data is written"},indent=2))

    def compose(self):
        argv=["docker","compose","-p",self.a.project,"--project-directory",str(ROOT)]
        for file in FILES: argv+=["-f",str(ROOT/file)]
        return argv+["--profile","airflow","--profile","tools"]

    def interrupt_scheduler(self,observation,case):
        pending=observation["intent"]
        need(pending["context"]["dag_id"]==self.dag and pending["context"]["run_id"]==self.run,
             "pending start is not this exact owned run")
        self.pending_job=pending["job_id"]
        self.retired_ids.update(row["Id"] for row in observation["containers"] if row["State"]["Running"])
        self.pause(True)
        old=self.scheduler
        oldrow=json.loads(self.cmd(["docker","inspect",old]))[0]
        volume=[m.get("Name") for m in oldrow["Mounts"] if m["Destination"]=="/opt/airflow/logs"]
        need(len(volume)==1 and volume[0],"persistent intent volume identity unknown")
        (self.a.output/"before-recreation.json").write_text(json.dumps(observation,indent=2))
        if case=="scheduler-kill-recreate":
            self.mutate(["docker","kill","--signal","KILL",old],"scheduler-kill")
        else:
            self.mutate(["docker","stop","--time","1900",old],"scheduler-term",timeout=2000)
        self.mutate(self.compose()+["up","-d","--no-deps","--no-build","--pull","never","--force-recreate","airflow-scheduler"],
                    "recreate-exact-owned-scheduler",offline=True)
        ids=self.cmd(["docker","ps","-q","--filter","label=com.docker.compose.project="+self.a.project,"--filter","label=com.docker.compose.service=airflow-scheduler"]).split()
        need(len(ids)==1,"recreated scheduler identity unknown")
        row=json.loads(self.cmd(["docker","inspect",ids[0]]))[0]
        self.scheduler=row["Id"]
        self.dag_service_ids["airflow-scheduler"]=self.scheduler
        need(self.scheduler!=old and row["Image"]==oldrow["Image"],"scheduler was not recreated with the same pinned image")
        need([m.get("Name") for m in row["Mounts"] if m["Destination"]=="/opt/airflow/logs"]==volume,
             "scheduler recreation lost the persistent intent/log volume")
        limit=time.monotonic()+120
        while True:
            try: after=self.remote("observe"); break
            except Exception:
                if time.monotonic()>=limit: raise
                time.sleep(2)
        if case=="scheduler-kill-recreate":
            need(after["intent"]==pending and after["intent_sha256"]==observation["intent_sha256"],
                 "pending intent bytes did not survive SIGKILL and recreation")
        else:
            need(after["intent"] is None and not any(c["State"]["Running"] for c in after["containers"]) and not after["batch_apps"],
                 "graceful scheduler TERM did not establish full owned quiescence")
        (self.a.output/"after-recreation.json").write_text(json.dumps(after,indent=2))
        self.revalidate()
        self.remote("release")
        self.remote("clear")
        self.pause(False)
        self.recreation_witness={
            "case":case,"old_scheduler_id":old,"new_scheduler_id":self.scheduler,
            "old_image":oldrow["Image"],"new_image":row["Image"],
            "old_log_volume":volume,
            "new_log_volume":[m.get("Name") for m in row["Mounts"] if m["Destination"]=="/opt/airflow/logs"],
            "pending_before":pending,"pending_before_sha256":observation["intent_sha256"],
            "pending_after":after["intent"],"pending_after_sha256":after["intent_sha256"],
            "graceful_quiescent":after["intent"] is None and not after["batch_apps"]
                and not any(c["State"]["Running"] for c in after["containers"]),
            "recovery_release_clear_completed":True}
        (self.a.output/"recreation-witness.json").write_text(json.dumps(self.recreation_witness,indent=2))

    def oracle(self,values):
        expected={v["job_id"] for v in values if v.get("project")==self.a.project}
        if self.pending_job: expected.add(self.pending_job)
        records={}; prior_records={}
        all_events=[json.loads(line) for line in (self.a.output/"events.jsonl").read_text().splitlines()]
        for event in all_events:
            attrs=event.get("Actor",{}).get("Attributes",{})
            if attrs.get("com.docker.compose.oneoff")!="True": continue
            need(attrs.get("org.citibike.airflow.dag_id")==self.dag and attrs.get("org.citibike.airflow.run_id")==self.run and attrs.get("org.citibike.airflow.task_id")==TASK,"unexpected concurrent owned oneoff")
            name=attrs.get("name")
            if event.get("Action") not in ("create","start","die","kill"): continue
            if hasattr(self,"result_selectors"):
                need(name in self.result_selectors,"event has no exact owned attempt selector")
                _completion_event(event,self.result_selectors[name])
            if name in self.baseline:
                prior_records.setdefault(name,[]).append(event)
                continue
            records.setdefault(name,[]).append(event)
        if self.a.case=="n3-block":
            need(not records,"N3 cap allowed a replacement dispatch")
            after=self.remote("observe")
            need({c["Id"] for c in after["containers"]}==set(self.baseline_ids) and len(after["containers"])==3
                 and not any(c["State"]["Running"] for c in after["containers"]),"N3 changed the retained prior fixtures")
            spans=[]
        else:
            need(set(records)==expected,"event/result/pending container set mismatch")
            spans=[]
            for name,events in records.items():
                def at(action,sig=None):
                    rows=[e for e in events if e.get("Action")==action and (sig is None or e.get("Actor",{}).get("Attributes",{}).get("signal")==sig)]
                    need(len(rows)==1,"missing/duplicate "+action+"/"+str(sig)+" for "+name)
                    return rows[0]["timeNano"]
                created,start,die=at("create"),at("start"),at("die")
                need(created<=start<=die,"partial lifecycle")
                spans.append((start,die,name))
                # Spark may honor TERM before Docker's KILL; Python ignore-term
                # must demonstrate the unchanged real G30 stop grace.
                if self.a.case!="spark-cancel":
                    term,kill=at("kill","15"),at("kill","9")
                    need(start<=term<kill<=die and 30<=(kill-term)/1e9<=90,"Docker grace/signal ordering mismatch")
                else: need(start<=at("kill","15")<=die,"Spark container TERM witness missing")
            spans.sort()
            need(all(a[1]<=b[0] for a,b in zip(spans,spans[1:])),"replacement overlapped an owned earlier writer")
        prior_spans=[]
        if self.a.case=="n2-reap":
            need(set(prior_records)==set(self.baseline),"missing active prior fixture lifecycle")
            for name,events in prior_records.items():
                def moment(action,sig=None):
                    rows=[e for e in events if e.get("Action")==action and
                          (sig is None or e.get("Actor",{}).get("Attributes",{}).get("signal")==sig)]
                    need(len(rows)==1,"prior fixture lifecycle missing or duplicated")
                    return rows[0]["timeNano"]
                created,start,term,kill,die=moment("create"),moment("start"),moment("kill","15"),moment("kill","9"),moment("die")
                need(created<=start<=term<kill<=die and 30<=(kill-term)/1e9<=90,
                     "prior reap did not retain real G30 stop handling")
                prior_spans.append((start,die,name))
            need(all(current[0]>=prior[1] for current in spans for prior in prior_spans),
                 "new dispatch overlapped an injected active prior")
        recovery=verify_scheduler_recovery(self.a.case,getattr(self,"recovery_action",False),
            self.pending_job,getattr(self,"recreation_witness",None),
            getattr(self,"final_snapshot",{}),records,all_events,self.dag,self.run)
        (self.a.output/"signal-oracle.json").write_text(json.dumps({
            "scheduler_recovery":recovery,"verdict":"PASS","intervals":spans,"prior_intervals":prior_spans,
            "zero_replacement_overlap":True,"prior_fixture_count":len(self.baseline),
            "fault_setup_note":"N2 intentionally injects two active prior probes; only replacement dispatch must not overlap either prior"},indent=2))

    def close(self):
        error=None; collector=self.collector; self.collector=None
        if self.may_be_unpaused:
            try: self.pause(True)
            except Exception as exc: error="pause restore unconfirmed: "+str(exc)
        if collector:
            collector.terminate()
            try: collector.wait(timeout=10)
            except subprocess.TimeoutExpired: collector.kill(); collector.wait(timeout=5)
        for stream in self.streams: stream.close()
        return error

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inside",choices=("authorization","manifest","configuration","shape","observe","snapshot","logs","clear","prepare","release"))
    parser.add_argument("--dag"); parser.add_argument("--run-id")
    parser.add_argument("--project"); parser.add_argument("--output",type=Path)
    parser.add_argument("--owner-scope-proof",type=Path)
    parser.add_argument("--case",choices=SUPPORTED+BLOCKED+("all",))
    parser.add_argument("--timeout-seconds",type=int,default=3600)
    args=parser.parse_args()
    if args.inside:
        print("AIR02_TIMING_DATA "+json.dumps(inside(args.inside,args.dag,args.run_id))); return 0
    need(args.project and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest",args.project),"owned project required")
    need(args.output and args.output.is_absolute() and not args.output.exists(),"fresh absolute output required")
    need(args.owner_scope_proof and args.case and 60<=args.timeout_seconds<=3600,"explicit owner proof/case/budget required")
    args.output=args.output.resolve()
    need(args.output!=ROOT and ROOT not in args.output.parents,"keep evidence outside source")
    args.output.mkdir()
    cases=SUPPORTED if args.case=="all" else (args.case,)
    reports=[]; code=0
    for case in cases:
        case_args=argparse.Namespace(**vars(args)); case_args.case=case
        if args.case=="all":
            case_args.output=args.output/case
            case_args.output.mkdir()
        driver=Timing(case_args)
        result={"verdict":"BLOCKED","case":case}
        try:
            need(case in SUPPORTED,"timing control is unimplemented")
            driver.preflight(); result=driver.execute()
        except Exception as exc:
            result.update(verdict="BLOCKED",reason=str(exc),jobs_may_still_be_running=driver.run is not None)
            code=1
        finally:
            error=driver.close()
            if error: result.update(verdict="BLOCKED",cleanup_error=error); code=1
            (case_args.output/"summary.json").write_text(json.dumps(result,indent=2))
        reports.append(result)
        if code:
            reports.extend({"case":later,"verdict":"BLOCKED","reason":"earlier control did not establish its required witnesses"}
                           for later in cases[len(reports):])
            break
    summary={"verdict":"PASS" if not code else "BLOCKED","cases":reports,
             "scope":"selected owned timing controls only; not full AIR-02 Gate A/B/R"}
    (args.output/"summary.json").write_text(json.dumps(summary,indent=2))
    print(json.dumps(summary)); return code

if __name__=="__main__": raise SystemExit(main())
