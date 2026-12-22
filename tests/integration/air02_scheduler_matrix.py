"""Owned existing-stack scheduler controls; no image/stack creation.

Gate-A JSON must have contract_version=1, verdict=PASS,
approved_for_scheduler_matrix=true, project, exact source_files=manifest(),
launcher_identity from --inside deployment, controlled_no_concurrent_operator_changes=true,
images mapping service to actual Image ID, and checks mapping source_locality,
trino_capability,d7,resource_admission,timing_cancellation to
{verdict:PASS,artifact:<relative evidence path>,sha256:<artifact digest>}.
scenario_plans maps each supported scenario to {dag_id, runs:[{run_id,month}]}.
The identical proof/checkpoint directory must be mounted read-only at
/opt/airflow/air02-matrix-authorization with proof basename gate-a.json.
Append air02_matrix.compose.yml as the fixed sixth file; fault deployments
append air02_matrix_fault.compose.yml seventh. No resume or public clear path.
This driver verifies supplied bindings, not Gate A conclusions.
"""
import argparse, hashlib, json, os, re, subprocess, sys, time, uuid
from pathlib import Path
from datetime import datetime, timezone

ROOT=Path(__file__).resolve().parents[2]
DAG="citibike_batch_pipeline"
TASKS=("validate_parameters","check_infrastructure","download_trip_history","spark_bronze","spark_silver","verify_silver_publication","check_trino_readiness","pipeline_summary")
FAIL={"fail-download65":TASKS[2],"fail-bronze67":TASKS[3],"fail-silver68":TASKS[4],"summary-failure":TASKS[0]}
CHECKS={"source_locality","trino_capability","d7","resource_admission","timing_cancellation"}
BASE_FILES=("docker-compose.yml","infra/airflow/compose.launcher.yml",
            "infra/airflow/compose.batch.yml","tests/integration/bat-fixture.compose.yml",
            "tests/integration/air02.compose.yml","tests/integration/air02_matrix.compose.yml")
AUTH_DIR=Path("/opt/airflow/air02-matrix-authorization")
MUTATING_MODES={"clear-producer","clear-all"}

def need(ok,why):
    if not ok: raise RuntimeError(why)

def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()

def manifest():
    files=set()
    for directory in ("infra/airflow","batch","ingestion"):
        files.update(p for p in (ROOT/directory).rglob("*") if p.is_file() and p.suffix in (".py",".yml"))
    for name in ("docker-compose.yml","tests/integration/air02.compose.yml","tests/integration/bat-fixture.compose.yml","tests/integration/air02_scheduler_matrix.py","tests/integration/air02_dags/air02_test_pipeline.py","tests/integration/air02_matrix.compose.yml","tests/integration/air02_matrix_fault.compose.yml"):
        files.add(ROOT/name)
    return {str(p.relative_to(ROOT)):sha(p) for p in sorted(files)}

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

def deployment_files(scenario):
    need(scenario in set(FAIL)|{"happy-replay"},"unsupported mutation scenario")
    return list(BASE_FILES)+(["tests/integration/air02_matrix_fault.compose.yml"] if scenario in FAIL else [])

def validate_deployment_files(files,scenario):
    need(files==deployment_files(scenario),"resolved launcher Compose order/scenario differs")

def validate_plan(proof,scenario):
    expected_months=["2026-03","2026-10","2026-03"] if scenario=="happy-replay" else ["2026-03"]
    need(scenario in set(FAIL)|{"happy-replay"},"scenario is not implemented")
    plan=proof.get("scenario_plans",{}).get(scenario)
    need(type(plan) is dict and set(plan)=={"dag_id","runs"} and plan["dag_id"]==DAG,
         "exact Gate A scenario/DAG/run plan required")
    runs=plan["runs"]
    need(type(runs) is list and len(runs)==len(expected_months),"wrong ordered run-plan length")
    ids=[]
    for entry,month in zip(runs,expected_months):
        need(type(entry) is dict and set(entry)=={"run_id","month"} and entry["month"]==month,
             "run-plan month/order mismatch")
        run_id=entry["run_id"]
        need(type(run_id) is str and re.fullmatch(r"manual__air02_matrix_[a-z0-9_]{8,120}",run_id),
             "invalid exact planned run ID")
        ids.append(run_id)
    need(len(set(ids))==len(ids),"run IDs must be unique even when a month repeats")
    return plan

def unsafe_unpaused_dags(models):
    return [model.dag_id for model in models if not model.is_paused and model.dag_id!=DAG]

def require_initial_idle(value):
    need(value=={"paused":True,"active_runs":0,"unsafe_unpaused_dags":[]},
         "all other DAGs must be paused and no DagRun may be active")

def authorization_binding(path,project,scenario,run_id=None):
    path=Path(path).resolve()
    need(path.is_file() and path.stat().st_size<=1048576,"bounded readonly Gate A proof required")
    before=sha(path); proof=validate_gate_a(path,project)
    need(proof.get("controlled_no_concurrent_operator_changes") is True,
         "controlled fixture authority required")
    plan=validate_plan(proof,scenario)
    if run_id is not None:
        need(run_id in {entry["run_id"] for entry in plan["runs"]},"run is not in exact authorized plan")
    need(sha(path)==before,"Gate A proof changed while validating")
    return {"proof_sha256":before,"project":project,"scenario":scenario,"dag_id":DAG,
            "plan":plan,"checks":{name:item["sha256"] for name,item in proof["checks"].items()},
            "source_sha256":hashlib.sha256(json.dumps(proof["source_files"],sort_keys=True).encode()).hexdigest()}

def bound_authorization(scenario,run_id=None):
    need(os.statvfs(str(AUTH_DIR)).f_flag & os.ST_RDONLY,"Gate A directory bind must be readonly")
    project=os.environ.get("CITIBIKE_COMPOSE_PROJECT","")
    need(type(project) is str and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest",project),
         "owned project authority required")
    need(os.environ.get("CITIBIKE_HOST_REPO")==str(ROOT),"bound source root differs")
    need(os.environ.get("AIR02_MATRIX_SCENARIO")==scenario,"deployment scenario differs from authority")
    return authorization_binding(AUTH_DIR/"gate-a.json",project,scenario,run_id)

def validate_dag_mount(mounts,scenario):
    source=ROOT/("tests/integration/air02_dags" if scenario in FAIL else "infra/airflow/dags")
    found=[m for m in mounts if m.get("Destination")=="/opt/airflow/dags"]
    need(len(found)==1 and found[0].get("Type")=="bind"
         and found[0].get("Source")==str(source) and found[0].get("RW") is False,
         "actual DAG mount must be the exact reviewed read-only scenario directory")

FAULT_PREFIX="AIR02_MATRIX_FAULT "
VALIDATION_SENTINEL="AIR02_MATRIX_CONTROLLED_VALIDATE_FAILURE"

def controlled_fault_command(scenario):
    need(scenario in FAIL and scenario!="summary-failure","unsupported controlled child fault")
    code={"fail-download65":65,"fail-bronze67":67,"fail-silver68":68}[scenario]
    source=('import json,os; p={"scenario":'+repr(scenario)+',"dag_id":os.environ["AIRFLOW_CTX_DAG_ID"],'
            '"run_id":os.environ["AIRFLOW_CTX_DAG_RUN_ID"],"task_id":os.environ["AIRFLOW_CTX_TASK_ID"],'
            '"try_number":int(os.environ["AIRFLOW_CTX_TRY_NUMBER"]),'
            '"execution_id":os.environ["AIR02_EXECUTION_ID"],"exit_code":'+str(code)+'}; '
            'print('+repr(FAULT_PREFIX)+'+json.dumps(p,sort_keys=True),flush=True); '
            'raise SystemExit('+str(code)+')')
    # No caller input enters this command: only the fixed scenario enum above.
    return "exec python3 -c "+__import__("shlex").quote(source)

def verify_controlled_failure(snapshot,scenario,evidence):
    sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
    import air02_contracts as contracts
    task=FAIL[scenario]; row=snapshot["tasks"][task]; identity=row.get("execution")
    need(row["state"]=="failed" and type(identity) is dict,"selected failed attempt has no execution identity")
    expected_identity={"dag_id":DAG,"run_id":snapshot["run_id"],"task_id":task,
                       "map_index":-1,"try_number":row["try_number"],"ti_start_date":row["start"],
                       "execution_id":identity.get("execution_id")}
    need(identity==expected_identity and type(identity["try_number"]) is int and identity["try_number"]>=1,
         "selected failed task identity/start/attempt mismatch")
    contracts.validate_execution_id(identity["execution_id"])
    for prior in TASKS[:TASKS.index(task)]:
        upstream=snapshot["tasks"][prior]
        need(upstream["state"]=="success" and type(upstream.get("result")) is dict
             and upstream["result"]["producer"]==upstream.get("execution"),
             "controlled failure prerequisite is not current SUCCESS")
        need(timestamp_ns(upstream["end"])<=timestamp_ns(row["start"]),
             "selected fault began before its prerequisite succeeded")
    deps=contracts.PRODUCER_DEPENDENCIES[task]
    expected_refs={dep:contracts.result_ref(snapshot["tasks"][dep]["result"]) for dep in deps}
    need(evidence.get("prerequisite_refs")==expected_refs,"persistent-log prerequisite proof differs")
    path="/opt/airflow/logs/dag_id="+DAG+"/run_id="+snapshot["run_id"]+"/task_id="+task+"/attempt="+str(row["try_number"])+".log"
    need(evidence.get("path")==path and type(evidence.get("sha256")) is str
         and re.fullmatch(r"[0-9a-f]{64}",evidence["sha256"]),"exact persistent attempt log witness missing")
    expected={key:identity[key] for key in ("dag_id","run_id","task_id","try_number","execution_id")}
    expected["scenario"]=scenario
    if scenario=="summary-failure":
        expected["fault"]="controlled-validation-exception"
        need(evidence.get("sentinels")==[VALIDATION_SENTINEL],"actual fail_validation exception sentinel missing")
        need(evidence.get("exit_codes")==[],"unexpected Bash exit in Python validation fault")
    else:
        code={"fail-download65":65,"fail-bronze67":67,"fail-silver68":68}[scenario]
        expected["exit_code"]=code
        need(evidence.get("exit_codes")==[code],"actual controlled Bash exit was not observed")
    need(evidence.get("marker_payloads")==[expected],
         "actual controlled fault marker missing/stale/wrong cause")
    return {"scenario":scenario,"task_id":task,"attempt":row["try_number"],
            "execution_id":identity["execution_id"],"log_sha256":evidence["sha256"],"verified":True}

def validate_fault_signature(dag,scenario):
    need(set(dag.task_ids)==set(TASKS),"unexpected active parsed DAG task set")
    if scenario in FAIL and scenario!="summary-failure":
        expected=controlled_fault_command(scenario)
        need(dag.get_task(FAIL[scenario]).bash_command==expected,
             "active parsed DAG does not contain the exact controlled fault command")
    elif scenario=="summary-failure":
        task=dag.get_task(TASKS[0])
        fn=getattr(task,"python_callable",None)
        name=getattr(fn,"__name__",None) or getattr(task,"python_callable_name","")
        need(name.rsplit(".",1)[-1]=="fail_validation","active validation fault is not bound")

def inspect_artifact(raw):
    need(len(raw.encode())<=4194304,"inspect diagnostic size limit")
    rows=json.loads(raw)
    need(type(rows) is list and all(type(row) is dict for row in rows),"invalid inspect response")
    labels=("com.docker.compose.project","com.docker.compose.service","com.docker.compose.oneoff")
    clean=[]
    for row in rows:
        clean.append({"Id":row.get("Id"),"Image":row.get("Image"),
            "State":{k:row.get("State",{}).get(k) for k in ("Running","Status")},
            "Config":{"Labels":{k:row.get("Config",{}).get("Labels",{}).get(k) for k in labels}},
            "Mounts":[{k:m.get(k) for k in ("Type","Source","Destination","RW")}
                      for m in row.get("Mounts",[])]})
    return json.dumps(clean,sort_keys=True)

def inside(mode,runid,scenario=None,*,metadata=None):
    # This branch is the actual runtime query path. The narrow model/session DI
    # seam allows bare-Python guard tests without fake Airflow modules or a DB.
    # Cleanup may read paused=True while its own run is still active; only the
    # initial preflight applies require_initial_idle to this observation.
    if mode=="idle":
        if metadata is None:
            from airflow.models import DagModel,DagRun
            from airflow.utils.session import create_session
        else:
            DagModel,DagRun,create_session=metadata
        with create_session() as session:
            model=session.query(DagModel).filter_by(dag_id=DAG).one_or_none()
            active=session.query(DagRun).filter(DagRun.state.in_(("queued","running"))).count()
            return {"paused":None if model is None else model.is_paused,
                    "active_runs":active,
                    "unsafe_unpaused_dags":unsafe_unpaused_dags(session.query(DagModel).all())}

    if mode=="authorization":
        return bound_authorization(scenario,runid)
    # There is no public/internal DB mutation transport until a scoped,
    # read-only mounted authorization proof is implemented and independently
    # checked against project/source/DAG/run identity. Prefixes are not authority.
    need(mode not in ("clear-producer","clear-all"),
         "BLOCKED: scoped authorization transport for clear/retry is not implemented")

    sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
    import air02_tasks as tasks
    from airflow.models import DagBag,DagRun,DagModel,TaskInstance,XCom
    from airflow.utils.session import create_session
    if mode=="manifest": return manifest()
    if mode=="deployment":
        import air02_resources as resources
        import citibike_job as launcher
        cfg=launcher.load_config(dict(os.environ))
        import air02_launch
        validate_deployment_files(list(cfg.compose_files),scenario)
        observed_cfg=air02_launch.observation_config(cfg)
        info,context,rendered=resources.docker_observations(observed_cfg)
        return {"repo":cfg.repo,"compose_files":list(cfg.compose_files),
                "identity":resources.observe_identity(observed_cfg),
                "resolved_repo_bind":resolved_repository_bind(rendered),
                "daemon_platform":daemon_platform(info)}
    if mode=="dag-shape":
        from airflow.models.serialized_dag import SerializedDagModel
        bag=DagBag(dag_folder="/opt/airflow/dags",include_examples=False,safe_mode=False)
        need(not bag.import_errors and set(bag.dags)=={DAG},"actual mounted DAG import failed")
        parsed=bag.dags[DAG]
        expected="/opt/airflow/dags/"+("air02_test_pipeline.py" if scenario in FAIL else "batch_pipeline.py")
        need(str(Path(parsed.fileloc).resolve())==expected,"parsed DAG file mismatch")
        validate_fault_signature(parsed,scenario)
        with create_session() as session:
            stored=session.query(SerializedDagModel).filter_by(dag_id=DAG).one()
            active=stored.dag
            need(str(Path(active.fileloc).resolve())==expected,"serialized DAG file mismatch")
            validate_fault_signature(active,scenario)
            if scenario not in FAIL:
                need(all(active.get_task(t).bash_command==parsed.get_task(t).bash_command
                         for t in TASKS[1:-1]),"active serialized commands differ from parsed source")
        return {"scenario":scenario,"fileloc":expected,"verdict":"PASS"}
    if mode=="bootstrap":
        import air02_trino as trino
        client=trino.TrinoClient(os.environ.get("AIR02_TRINO_ENDPOINT","http://trino:8080"))
        for key in trino.TABLES:
            try: client.query("SELECT snapshot_id FROM "+trino._metadata_table(key,"refs"),time.monotonic()+60)
            except trino.TrinoError as exc: need(exc.error_name=="TABLE_NOT_FOUND","unknown bootstrap state")
            else: raise RuntimeError("March/October controls require a fresh absent-table catalog")
        return {"absent":list(trino.TABLES)}
    with create_session() as session:
        need(runid and runid.startswith("manual__air02_matrix_"),"foreign run ID")
        if mode=="run-absence":
            existing=session.query(DagRun).filter_by(dag_id=DAG,run_id=runid).one_or_none()
            return {"absent":existing is None}
        run=session.query(DagRun).filter_by(dag_id=DAG,run_id=runid).one()
        tis=session.query(TaskInstance).filter_by(dag_id=DAG,run_id=runid).all()
        need({ti.task_id for ti in tis}==set(TASKS),"unexpected task set")
        if mode=="fault-log":
            bound_authorization(scenario,runid)
            need(scenario in FAIL,"fault-log requires an exact fault scenario")
            task_id=FAIL[scenario]
            ti=next(ti for ti in tis if ti.task_id==task_id)
            need(ti.state=="failed","persistent fault proof requires FAILED")
            path=Path("/opt/airflow/logs")/("dag_id="+DAG)/("run_id="+runid)/("task_id="+task_id)/("attempt=%d.log"%ti.try_number)
            need(path.is_file() and path.stat().st_size<=524288,"bounded persistent failed-attempt log missing")
            raw=path.read_bytes(); text=raw.decode("utf-8")
            markers=[]; codes=[]; sentinels=[]
            for line in text.splitlines():
                payload=line.rsplit(" - ",1)[-1].strip()
                if payload.startswith(FAULT_PREFIX):
                    markers.append(json.loads(payload[len(FAULT_PREFIX):]))
                if re.fullmatch(r"Command exited with return code [0-9]+",payload):
                    codes.append(int(payload.rsplit(" ",1)[-1]))
                if payload in ("airflow.exceptions.AirflowException: "+VALIDATION_SENTINEL,
                               "AirflowException: "+VALIDATION_SENTINEL):
                    sentinels.append(VALIDATION_SENTINEL)
            # Use the actual frozen helper to validate prerequisites from fresh
            # metadata, not the failed consumer's claim or an old result.
            deps=tasks.validate_dependencies({"dag_run":run},
                tasks.contracts.PRODUCER_DEPENDENCIES[task_id])
            return {"path":str(path),"sha256":hashlib.sha256(raw).hexdigest(),
                    "marker_payloads":markers,"exit_codes":codes,"sentinels":sentinels,
                    "prerequisite_refs":{dep:tasks.contracts.result_ref(value) for dep,value in deps.items()}}
        need(mode=="snapshot","unknown internal operation")
        value={"run_id":runid,"state":run.state,"tasks":{}}
        for ti in tis:
            def pull(key): return XCom.get_one(dag_id=DAG,run_id=runid,task_id=ti.task_id,map_index=ti.map_index,key=key,session=session)
            value["tasks"][ti.task_id]={"state":ti.state,"try_number":ti.try_number,"start":ti.start_date.isoformat() if ti.start_date else None,"end":ti.end_date.isoformat() if ti.end_date else None,"execution":pull(tasks.EXECUTION_KEY),"result":pull("return_value")}
    try: value["lineage"]=tasks.status(runid)
    except Exception as exc: value["lineage"]={"verdict":"STALE","reason":str(exc)[:512]}
    return value

def validate_gate_a(path,project):
    path=path.resolve(); proof=json.loads(path.read_text())
    need(proof.get("contract_version")==1 and proof.get("verdict")=="PASS" and proof.get("approved_for_scheduler_matrix") is True,"current approved Gate A evidence required; placeholders BLOCKED")
    need(proof.get("project")==project and proof.get("source_files")==manifest(),"Gate A source/project drift")
    need(set(proof.get("checks",{}))==CHECKS,"Gate A checkpoints missing")
    for name,check in proof["checks"].items():
        artifact=(path.parent/check["artifact"]).resolve()
        need(path.parent in artifact.parents and artifact.is_file() and check.get("verdict")=="PASS" and sha(artifact)==check.get("sha256"),"Gate A artifact invalid: "+name)
    return proof

def timestamp_ns(value):
    need(isinstance(value,str),"missing observed TI timestamp")
    stamp=datetime.fromisoformat(value.replace("Z","+00:00"))
    need(stamp.tzinfo is not None,"naive TI timestamp")
    delta=stamp.astimezone(timezone.utc)-datetime(1970,1,1,tzinfo=timezone.utc)
    return (delta.days*86400+delta.seconds)*1000000000+delta.microseconds*1000

def validate_dispatch(records,snapshots):
    # This scoped oracle assumes no concurrent operator metadata mutation.
    # It does not claim to solve the general clear-during-dispatch race.
    sys.path.insert(0,str(ROOT/"infra/airflow/launcher"))
    import air02_contracts as contracts
    latest={}
    seen={}
    for snapshot in snapshots:
        run=snapshot["run_id"]; latest[run]=snapshot
        for task,row in snapshot["tasks"].items():
            execution=row.get("execution")
            if execution:
                key=(run,task)
                previous=seen.setdefault(key,execution["execution_id"])
                need(previous==execution["execution_id"],
                     "INCONCLUSIVE: execution changed in controlled no-clear scenario")
    expected={}
    for run,snapshot in latest.items():
        for task,row in snapshot["tasks"].items():
            if row["state"]!="success": continue
            value=row.get("result"); execution=row.get("execution")
            need(type(value) is dict and value.get("producer")==execution,
                 "SUCCESS task has stale execution/result")
            need(value["producer"]["try_number"]==row["try_number"],
                 "SUCCESS task attempt does not match result")
            need(timestamp_ns(value["producer"]["ti_start_date"])==timestamp_ns(row["start"]),
                 "SUCCESS task start does not match result")
            need(timestamp_ns(row["start"])<=timestamp_ns(row["end"]),"invalid TI interval")
            deps=contracts.PRODUCER_DEPENDENCIES[task]
            need(set(value["consumes"])==set(deps),"consumer dependency set differs")
            for dep in deps:
                upstream=snapshot["tasks"][dep]
                need(upstream["state"]=="success" and upstream.get("result")
                     and upstream["result"]["producer"]==upstream.get("execution"),
                     "dispatch producer is not current SUCCESS")
                need(value["consumes"][dep]==contracts.result_ref(upstream["result"]),
                     "consumer did not consume exact current producer UUID/digest")
                need(timestamp_ns(upstream["end"])<=timestamp_ns(row["start"]),
                     "local/child task started before required producer SUCCESS end_date")
            if task in TASKS[2:6]:
                name=value["result"]["job_id"]; expected[name]=(run,task)
    need(set(records)==set(expected),"missing/unexpected lifecycle: INCONCLUSIVE")
    for name,(run,task) in expected.items():
        events=records[name]["events"]; attrs=records[name]["attrs"]
        need(set(events)=={"create","start","die"},"partial lifecycle")
        row=latest[run]["tasks"][task]
        need(timestamp_ns(row["start"])<=events["create"]<=events["start"]
             <=events["die"]<=timestamp_ns(row["end"]),"Docker lifecycle outside consumer TI interval")
        need((attrs.get("org.citibike.airflow.run_id"),
              attrs.get("org.citibike.airflow.task_id"))==(run,task),"event/TI ownership mismatch")
        for dep in contracts.PRODUCER_DEPENDENCIES[task]:
            need(timestamp_ns(latest[run]["tasks"][dep]["end"])<=events["create"],
                 "forbidden dispatch before required producer SUCCESS end_date")
    return expected

class Driver:
    def __init__(self,args):
        self.a=args; self.out=args.output; self.scheduler=None; self.n=0
        self.collector=None; self.streams=[]; self.runs=[]; self.unpaused=False
    def cmd(self,argv):
        self.n+=1; stem=self.out/("command-%04d"%self.n)
        stem.with_suffix(".json").write_text(json.dumps(argv))
        measurement={"argv":argv,"timeout_seconds":120,"start_wall_ns":time.time_ns(),
                     "start_monotonic_ns":time.monotonic_ns(),"outcome":"UNKNOWN"}
        try:
            proc=subprocess.run(argv,capture_output=True,text=True,timeout=120,check=False)
            measurement.update(outcome="completed",returncode=proc.returncode)
        except BaseException as exc:
            measurement["outcome"]=type(exc).__name__
            raise
        finally:
            measurement.update(end_wall_ns=time.time_ns(),end_monotonic_ns=time.monotonic_ns())
            measurement["elapsed_seconds"]=(measurement["end_monotonic_ns"]-measurement["start_monotonic_ns"])/1e9
            stem.with_suffix(".measurement.json").write_text(json.dumps(measurement,sort_keys=True))
        # Inspect Env is needed transiently for admission, but must never be
        # archived. Parse/bound first, then persist only the explicit whitelist.
        if argv[:2]==["docker","inspect"]:
            try: saved_stdout=inspect_artifact(proc.stdout)
            except (ValueError,TypeError,RuntimeError):
                stem.with_suffix(".stdout").write_text('{"inspect":"invalid/redacted"}')
                stem.with_suffix(".stderr").write_text("inspect diagnostics redacted")
                raise RuntimeError("invalid bounded inspect response; raw output was not archived")
            saved_stderr="inspect diagnostics redacted"
        elif argv[:2]==["docker","info"]:
            try: saved_stdout=json.dumps(daemon_platform(json.loads(proc.stdout)),sort_keys=True)
            except (ValueError,RuntimeError): saved_stdout='{"docker_info":"invalid/redacted"}'
            saved_stderr="Docker info diagnostics redacted"
        else:
            saved_stdout,saved_stderr=proc.stdout,proc.stderr
        for ext,text in ((".stdout",saved_stdout),(".stderr",saved_stderr)):
            need(len(text.encode())<=4194304,"diagnostic size limit")
            stem.with_suffix(ext).write_text(text)
        need(proc.returncode==0,"command failed: "+str(stem))
        if self.collector: need(self.collector.poll() is None,"event collector exited")
        return proc.stdout
    def remote(self,mode,runid=None):
        argv=["docker","exec",self.scheduler,"python3","-B",str(ROOT/"tests/integration/air02_scheduler_matrix.py"),"--inside",mode]
        if runid: argv+=["--run-id",runid]
        argv+=["--scenario",self.a.scenario]
        lines=[x[18:] for x in self.cmd(argv).splitlines() if x.startswith("AIR02_MATRIX_DATA ")]
        need(len(lines)==1,"missing/duplicate metadata result")
        return json.loads(lines[0])
    def preflight(self):
        proof=validate_gate_a(self.a.gate_a_evidence,self.a.project)
        path=self.a.gate_a_evidence.resolve()
        need(proof.get("controlled_no_concurrent_operator_changes") is True,
             "controlled no-concurrent-operator-change fixture scope must be authorized")
        self.plan=validate_plan(proof,self.a.scenario)
        self.bound_source=proof["source_files"]
        need(type(proof.get("launcher_identity")) is dict,
             "Gate A current resolved launcher identity is missing")
        self.launcher_identity=proof["launcher_identity"]
        need(os.environ.get("AIR02_COMPOSE_PROJECT")==self.a.project,"project environment mismatch")
        need(os.environ.get("CITIBIKE_HOST_REPO")==str(ROOT),"exact host source root required")
        ids=self.cmd(["docker","ps","-aq","--filter","label=com.docker.compose.project="+self.a.project]).split()
        need(ids,"owned stack missing")
        rows=json.loads(self.cmd(["docker","inspect"]+ids)); services={}
        for row in rows:
            labels=row["Config"].get("Labels",{})
            need(labels.get("com.docker.compose.project")==self.a.project,"foreign container")
            if labels.get("com.docker.compose.oneoff")=="True":
                need(not row["State"]["Running"],"existing active one-off")
            else: services.setdefault(labels.get("com.docker.compose.service"),[]).append(row)
        need(len(services.get("airflow-scheduler",[]))==1,"unique scheduler required")
        scheduler=services["airflow-scheduler"][0]
        need(scheduler["State"]["Running"],"scheduler stopped")
        self.scheduler=scheduler["Id"]
        env=dict(x.split("=",1) for x in scheduler["Config"]["Env"] if "=" in x)
        need(env.get("CITIBIKE_COMPOSE_PROJECT")==self.a.project and env.get("CITIBIKE_HOST_REPO")==str(ROOT),"scheduler ownership/source mismatch")
        need(env.get("AIR02_MATRIX_SCENARIO")==self.a.scenario,"trusted deployment scenario mismatch")
        validate_dag_mount(scheduler["Mounts"],self.a.scenario)
        authority=[m for m in scheduler["Mounts"] if m.get("Destination")==str(AUTH_DIR)]
        need(len(authority)==1 and authority[0].get("Type")=="bind" and authority[0].get("RW") is False
             and Path(authority[0]["Source"]).resolve()==path.parent and path.name=="gate-a.json",
             "host Gate A proof is not the actual readonly directory bind")
        current=self.remote("deployment")
        need(current==self.launcher_identity,"deployment differs from Gate A")
        host_info=json.loads(self.cmd(["docker","info","--format","{{json .}}"]))
        need(daemon_platform(host_info)==current["daemon_platform"],"host/scheduler Docker daemon/platform differs")
        self.repository_mapping=verify_repository_mount(scheduler["Mounts"],current["resolved_repo_bind"],
            current["identity"],host_info,self.remote("manifest")==manifest())
        self.handshake()
        self.revalidate()
        for service in ("airflow-init","airflow-scheduler","airflow-webserver","spark-master","spark-worker","trino","minio","iceberg-rest"):
            need(len(services.get(service,[]))==1 and proof.get("images",{}).get(service)==services[service][0]["Image"],"Gate A image drift: "+service)
        need(len({services[x][0]["Image"] for x in ("airflow-init","airflow-scheduler","airflow-webserver")})==1,"Airflow image mismatch")
        require_initial_idle(self.remote("idle"))
        self.remote("bootstrap")
        # A durable exact plan exists before any trigger. Resume is deliberately
        # unsupported: an already-existing planned run causes a hard block.
        with (self.out/"run-plan.json").open("x") as stream:
            json.dump({"project":self.a.project,"scenario":self.a.scenario,
                       "authorization":self.authorization,"plan":self.plan},stream,sort_keys=True)
            stream.flush(); os.fsync(stream.fileno())
        (self.out/"identity.json").write_text(json.dumps({"project":self.a.project,"source_files":manifest(),"gate_a_sha256":sha(path),"images":proof["images"],"repository_mapping":self.repository_mapping},indent=2))
    def handshake(self,run_id=None):
        host=authorization_binding(self.a.gate_a_evidence,self.a.project,self.a.scenario,run_id)
        bound=self.remote("authorization",run_id)
        need(host==bound,"host Gate A proof differs from actual readonly bound proof")
        if hasattr(self,"authorization"):
            need(host==self.authorization,"authorized Gate A/plan changed during this attempt")
        self.authorization=host
        return host
    def mutate(self,argv,action,run_id=None):
        binding=self.handshake(run_id)
        self.revalidate()
        need(self.handshake(run_id)==binding,"Gate A proof changed before mutation")
        with (self.out/"mutation-authorizations.jsonl").open("a") as stream:
            stream.write(json.dumps({"action":action,"checked_at_ns":time.time_ns(),"binding":binding})+"\n")
        return self.cmd(argv)
    def revalidate(self):
        need(manifest()==self.bound_source and self.remote("manifest")==self.bound_source,
             "full host/scheduler source drift before mutation")
        need(self.remote("deployment")==self.launcher_identity,
             "current resolved launcher tags/config/mounts differ from Gate A")
        self.remote("dag-shape")
    def pause(self,paused):
        if not paused:
            self.revalidate()
            # A timeout may follow a successfully applied action.
            self.unpaused=True
        self.mutate(["docker","exec",self.scheduler,"airflow","dags","pause" if paused else "unpause",DAG],
                    "pause" if paused else "unpause")
        if paused:
            need(self.remote("idle")["paused"] is True,"could not confirm restored pause")
            self.unpaused=False
    def events(self):
        for name in ("events.jsonl","events.stderr"): self.streams.append((self.out/name).open("wb"))
        self.collector=subprocess.Popen(["docker","events","--since",str(int(time.time())-1),"--filter","type=container","--filter","label=com.docker.compose.project="+self.a.project,"--format","{{json .}}"],stdout=self.streams[0],stderr=self.streams[1])
        self.witness()
    def witness(self):
        before=time.time_ns(); self.cmd(["docker","exec",self.scheduler,"true"])
        end=time.monotonic()+10
        while time.monotonic()<end:
            need(self.collector.poll() is None,"event collector died")
            events=[json.loads(x) for x in (self.out/"events.jsonl").read_text().splitlines() if x]
            if any(e.get("timeNano",0)>=before and e.get("Action","").startswith("exec_die") for e in events): return
            time.sleep(.2)
        raise RuntimeError("no fresh owned event-stream witness")
    def snapshot(self,runid):
        value=self.remote("snapshot",runid); encoded=json.dumps(value,sort_keys=True)
        path=self.out/(runid+"-latest.json")
        if not path.exists() or path.read_text()!=encoded:
            path.write_text(encoded)
            with (self.out/"timeline.jsonl").open("a") as f: f.write(encoded+"\n")
        return value
    def wait(self,runid):
        end=time.monotonic()+self.a.timeout_seconds
        while time.monotonic()<end:
            value=self.snapshot(runid)
            if value["state"] in ("success","failed") and all(x["state"] in ("success","failed","upstream_failed","skipped") for x in value["tasks"].values()): return value
            time.sleep(2)
        raise RuntimeError("timeout; jobs may still run; no stop/idle inferred")
    def trigger(self,month):
        self.revalidate()
        need(len(self.runs)<len(self.plan["runs"]),"run plan exhausted")
        entry=self.plan["runs"][len(self.runs)]
        need(entry["month"]==month,"trigger month differs from exact authorized order")
        runid=entry["run_id"]
        need(self.remote("run-absence",runid)=={"absent":True},
             "planned run already exists; inspect/resume deliberately, never blind replay")
        self.runs.append(runid)
        self.mutate(["docker","exec",self.scheduler,"airflow","dags","trigger","--run-id",runid,
                     "--conf",json.dumps({"month":month}),DAG],"trigger",runid)
        if not self.unpaused: self.pause(False)
        return runid,self.wait(runid)
    def success(self,value):
        need(value["state"]=="success" and all(x["state"]=="success" for x in value["tasks"].values()) and value["lineage"]["verdict"]=="PASS","run is not complete/current SUCCESS")
    def exercise(self):
        scenario=self.a.scenario
        if scenario=="happy-replay":
            for month in ("2026-03","2026-10","2026-03"): self.success(self.trigger(month)[1])
        elif scenario in FAIL:
            run_id,value=self.trigger("2026-03"); failed=FAIL[scenario]
            need(value["state"]=="failed" and value["tasks"][failed]["state"]=="failed","selected failure not observed")
            need(all(value["tasks"][x]["state"]=="upstream_failed" for x in TASKS[TASKS.index(failed)+1:-1]),"downstream not blocked")
            need(value["tasks"][TASKS[-1]]["state"]=="failed" and value["lineage"]["verdict"]=="STALE","summary masked failure")
            evidence=self.remote("fault-log",run_id)
            verified=verify_controlled_failure(value,scenario,evidence)
            (self.out/"controlled-fault-witness.json").write_text(json.dumps(
                {"verification":verified,"persistent_log":evidence},indent=2))
        else:
            raise RuntimeError("BLOCKED: clear/retry authorization transport not implemented")
    def oracle(self):
        need(manifest()==self.bound_source,"source drift during scheduler execution")
        self.witness(); records={}
        for line in (self.out/"events.jsonl").read_text().splitlines():
            event=json.loads(line); attrs=event.get("Actor",{}).get("Attributes",{})
            if attrs.get("com.docker.compose.oneoff")!="True": continue
            need(attrs.get("org.citibike.airflow.run_id") in self.runs and attrs.get("org.citibike.airflow.dag_id")==DAG,"foreign/unexpected one-off")
            name=attrs.get("name"); row=records.setdefault(name,{"attrs":attrs,"events":{}})
            if event.get("Action") in ("create","start","die"):
                action=event["Action"]; need(action not in row["events"],"duplicate lifecycle")
                row["events"][action]=event["timeNano"]
        snapshots=[json.loads(line) for line in (self.out/"timeline.jsonl").read_text().splitlines()]
        expected=validate_dispatch(records,snapshots)
        spans=[]
        for name,row in records.items():
            events=row["events"]; need(set(events)=={"create","start","die"},"partial lifecycle")
            need(events["create"]<=events["start"]<=events["die"],"unordered lifecycle")
            need((row["attrs"].get("org.citibike.airflow.run_id"),row["attrs"].get("org.citibike.airflow.task_id"))==expected[name],"event/TI ownership mismatch")
            spans.append((events["start"],events["die"],name))
        spans.sort(); need(all(a[1]<=b[0] for a,b in zip(spans,spans[1:])),"parallel Batch one-offs")
        (self.out/"event-oracle.json").write_text(json.dumps({"verdict":"PASS","intervals":spans,"zero_expected":not expected},indent=2))
    def close(self):
        error=None
        collector=self.collector
        # An already-failed collector must not prevent the scheduling safety
        # action. Existing running tasks are preserved and never killed here.
        self.collector=None
        if self.unpaused:
            try:
                try: paused=self.remote("idle")["paused"] is True
                except Exception: paused=False
                if not paused:
                    self.pause(True)
                else:
                    self.unpaused=False
            except Exception as exc: error="could not restore pause: "+str(exc)
        if collector:
            collector.terminate()
            try: collector.wait(timeout=10)
            except subprocess.TimeoutExpired: collector.kill(); collector.wait(timeout=5)
        for stream in self.streams: stream.close()
        return error

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inside",choices=("authorization","manifest","deployment","dag-shape","bootstrap","idle","run-absence","snapshot","fault-log")); parser.add_argument("--run-id")
    parser.add_argument("--project"); parser.add_argument("--output",type=Path); parser.add_argument("--gate-a-evidence",type=Path)
    parser.add_argument("--scenario",choices=tuple(FAIL)+("happy-replay","clear-retry","full","recovery","real"))
    parser.add_argument("--timeout-seconds",type=int,default=1800); args=parser.parse_args()
    if args.inside:
        print("AIR02_MATRIX_DATA "+json.dumps(inside(args.inside,args.run_id,args.scenario),default=str)); return 0
    need(args.project and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,50}-itest",args.project),"owned -itest project required")
    need(args.output and args.output.is_absolute() and not args.output.exists(),"fresh absolute output required")
    need(args.gate_a_evidence and args.scenario and 1<=args.timeout_seconds<=14400,"explicit proof/scenario/bounded wait required")
    args.output=args.output.resolve(); need(args.output!=ROOT and ROOT not in args.output.parents,"evidence must be outside source")
    args.output.mkdir(); driver=Driver(args)
    report={"project":args.project,"scenario":args.scenario,"verdict":"BLOCKED","runs":driver.runs}
    try:
        if args.scenario in ("full","recovery","real","clear-retry"):
            report["cases"]=[{"case":"recovery_scheduler_kill_pending_intent_fault_matrix","verdict":"BLOCKED"},{"case":"real_archive_distributed_idempotency","verdict":"BLOCKED"}]
            raise RuntimeError("mandatory recovery/real controls and scoped clear/retry transport remain unimplemented")
        driver.preflight(); driver.events(); driver.exercise(); driver.oracle()
        report.update(verdict="PASS",
                      scope="selected controlled fixture only; no concurrent operator changes; no general concurrency, Gate A/B/R or full-matrix claim")
        code=0
    except Exception as exc:
        report.update(reason=str(exc),jobs_may_be_running=bool(driver.runs)); code=1
    finally:
        cleanup_error=driver.close()
        if cleanup_error:
            report.update(verdict="BLOCKED",cleanup_error=cleanup_error); code=1
        (args.output/"summary.json").write_text(json.dumps(report,indent=2))
    print(json.dumps(report)); return code

if __name__=="__main__": raise SystemExit(main())
