"""Read-only AIR02 capacity attestation and final admission (stdlib only)."""
import hashlib
import json
import os
import re
import subprocess
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

REALMS = ("docker", "minio", "spark_driver", "spark_worker", "launcher_log")
SERVICES = ("minio", "spark-worker", "spark-batch", "spark-batch-silver",
            "airflow-scheduler", "trip-downloader", "dbt")
# docker-compose.yml names every checkout's project "citibike", so on it the services
# that mount repository code must also come from the checkout being attested.
SHARED_PROJECT = "citibike"
CHECKOUT_SERVICES = ("spark-worker", "airflow-scheduler")
MAX_REPORT = 65536
MAX_METADATA = 16384


class ResourceError(ValueError):
    pass


def _need(condition, message):
    if not condition:
        raise ResourceError(message)


def canonical(value):
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"),
                          ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, TypeError, UnicodeError) as exc:
        raise ResourceError("report is not strict JSON: " + str(exc)) from exc


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        _need(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def parse_json(data):
    try:
        value = json.loads(data, object_pairs_hook=_pairs,
                           parse_constant=lambda value: (_ for _ in ()).throw(
                               ResourceError("nonfinite JSON number")))
        canonical(value)
        return value
    except (ValueError, TypeError, UnicodeError) as exc:
        raise ResourceError("invalid JSON: " + str(exc)) from exc


def read_report(path):
    try:
        with open(path, "rb") as stream:
            data = stream.read(MAX_REPORT + 1)
    except OSError as exc:
        raise ResourceError("report unreadable: " + str(exc)) from exc
    _need(len(data) <= MAX_REPORT, "report exceeds 64 KiB")
    report = parse_json(data)
    _need(isinstance(report, dict), "report must be an object")
    return report


def write_report(path, report):
    data = canonical(report)
    _need(len(data) <= MAX_REPORT, "report exceeds 64 KiB")
    target = Path(path)
    temporary = None
    try:
        fd, temporary = tempfile.mkstemp(prefix="." + target.name + ".", dir=str(target.parent))
        with os.fdopen(fd, "wb") as stream:
            # Attestations contain deployment metadata only. The read-only bind
            # is consumed by a different, non-root scheduler UID.
            os.fchmod(stream.fileno(), 0o644)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)
        temporary = None
        directory = os.open(str(target.parent), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except OSError as exc:
        raise ResourceError("atomic report publication failed: " + str(exc)) from exc
    finally:
        if temporary is not None:
            try:
                os.unlink(temporary)
            except OSError:
                pass


def timestamp(value):
    if isinstance(value, datetime):
        result = value
    else:
        _need(isinstance(value, str), "timestamp must be a timezone-aware string")
        try:
            result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ResourceError("invalid timestamp") from exc
    _need(result.tzinfo is not None and result.utcoffset() is not None, "timestamp has no timezone")
    return result.astimezone(timezone.utc)


def utc_now(now=None):
    return datetime.now(timezone.utc) if now is None else timestamp(now)


def fresh(observed, now=None):
    observed = timestamp(observed)
    age = (utc_now(now) - observed).total_seconds()
    _need(-5 <= age <= 300, "resource observation is stale or in the future")
    return observed


def _integer(value, field):
    _need(type(value) is int and value >= 0, field + " must be a nonnegative integer")
    return value


def _months(values):
    _need(isinstance(values, list) and bool(values), "dataset_months is missing")
    _need(all(isinstance(v, str) and re.fullmatch(r"2026-(?:0[1-9]|1[0-2])", v)
              for v in values), "dataset_months exceeds the AIR02 month domain")
    _need(len(values) == len(set(values)), "duplicate dataset month")
    return set(values)


def validate_report(report, expected_identity, stage, month, now=None):
    _need(isinstance(report, dict), "report must be an object")
    _need(len(canonical(report)) <= MAX_REPORT, "report exceeds 64 KiB")
    _need(type(report.get("report_version")) is int and report["report_version"] == 1,
          "unsupported report version")
    try:
        _need(str(uuid.UUID(report.get("report_id", ""))) == report["report_id"],
              "report_id must be a canonical UUID")
    except (ValueError, TypeError, AttributeError) as exc:
        raise ResourceError("invalid report_id") from exc
    checked = utc_now(now)
    fresh(report.get("observed_at"), checked)
    _need(isinstance(expected_identity, dict) and bool(expected_identity),
          "independently observed identity required")
    actual_expected = {key: value for key, value in expected_identity.items()
                       if key != "required_dataset_months"}
    _need(bool(actual_expected) and report.get("identity") == actual_expected,
          "resource identity changed")
    _need(isinstance(month, str) and re.fullmatch(r"2026-(?:0[1-9]|1[0-2])", month),
          "month exceeds the AIR02 month domain")
    _need(report.get("month") == month, "resource month mismatch")
    dataset = _months(report.get("dataset_months"))
    _need(month in dataset, "resource dataset omits requested month")
    required = expected_identity.get("required_dataset_months")
    if stage in ("spark_silver", "dbt_gold_and_quality"):
        _need(required is not None, "full input union is unknown for Silver/Gold admission")
    if required is not None:
        _need(_months(required) <= dataset, "resource budget omits existing input months")
    if actual_expected.get("resource_contract") == 2:
        quota = report.get("minio_quota")
        _need(isinstance(quota, dict) and quota.get("daemon_id") == actual_expected.get("daemon_id")
              and quota.get("project") == actual_expected.get("project")
              and quota.get("container_id") == actual_expected.get("minio_container_id")
              and quota.get("mc_image_id") == actual_expected.get("mc_image_id")
              and quota.get("server_image_id") == actual_expected.get("images", {}).get("minio", {}).get("id")
              and quota.get("tenant_applicability") == "fixed-standalone-no-external-manager",
              "actual MinIO quota/topology proof is missing or changed")
        fresh(quota.get("observed_at"), checked)
        require_disabled_quotas(quota.get("buckets"))
        runtime = report.get("spark_runtime")
        validate_spark_runtime(runtime)
        _need(digest(runtime) == actual_expected.get("spark_runtime_sha256"),
              "effective Spark runtime differs from independent observation")
    realms = REALMS + (("physical_host",) if actual_expected.get("platform") == "docker-desktop" else ())
    mappings = report.get("mappings")
    permissions = report.get("permissions")
    domains = report.get("domains")
    _need(isinstance(mappings, dict) and set(realms) <= set(mappings), "missing resource realm")
    _need(isinstance(permissions, dict) and all(permissions.get(r) is True for r in realms),
          "resource realm is not writable/observable")
    _need(isinstance(domains, dict) and bool(domains), "missing capacity domains")
    used = set()
    for realm in realms:
        domain = mappings[realm]
        _need(isinstance(domain, str) and domain in domains, "realm has unknown backing domain")
        used.add(domain)
    _need(set(domains) == used, "capacity domain is unbound or duplicated")
    _need(isinstance(stage, str) and bool(stage), "stage must be a nonempty string")
    if actual_expected.get("platform") == "docker-desktop":
        virtual = {mappings[realm] for realm in REALMS}
        _need(len(virtual) == 1 and mappings["physical_host"] not in virtual,
              "Desktop requires one shared virtual domain and a separate physical domain")
        physical = domains[mappings["physical_host"]]
        _need(isinstance(physical, dict), "invalid Desktop physical domain")
        virtual_domain = domains[mappings["docker"]]
        _need(isinstance(virtual_domain, dict) and type(virtual_domain.get("free_inodes")) is int
              and virtual_domain["free_inodes"] > 0, "Desktop Linux inode capacity is unknown")
        _need(physical.get("docker_context") == "desktop-linux"
              and physical.get("docker_endpoint") == "npipe:////./pipe/dockerDesktopLinuxEngine"
              and physical.get("path_ancestors_no_reparse") is True
              and physical.get("path_validation_origin") == "VHDX leaf and every ancestor through drive root",
              "Desktop physical proof lacks local endpoint or ancestor validation")
        _need(physical.get("capacity_origin") == "System.IO.DriveInfo.AvailableFreeSpace"
              and physical.get("quota_unlimited") is False
              and physical.get("quota_free_bytes") == physical.get("free_bytes")
              and physical.get("free_inodes") == 0 and physical.get("reserve_inodes") == 0
              and isinstance(physical.get("desktop_proof_sha256"), str)
              and re.fullmatch(r"[0-9a-f]{64}", physical["desktop_proof_sha256"])
              and "quota_observed_at" in physical,
              "Desktop physical quota/proof is missing or unobservable")
    stages = report.get("stage_demands")
    _need(isinstance(stages, dict) and isinstance(stages.get(stage), dict),
          "missing planned stage peak budget")
    demands = stages[stage]
    _need(set(demands) == used, "stage peak must cover each backing domain exactly once")
    backing_ids = []
    for domain_id, domain in domains.items():
        _need(isinstance(domain, dict), "invalid capacity domain")
        available = _integer(domain.get("free_bytes"), "free_bytes")
        inodes = _integer(domain.get("free_inodes"), "free_inodes")
        reserve = _integer(domain.get("reserve_bytes"), "reserve_bytes")
        reserve_inodes = _integer(domain.get("reserve_inodes"), "reserve_inodes")
        if "quota_observed_at" in domain:
            fresh(domain["quota_observed_at"], checked)
        unlimited = domain.get("quota_unlimited")
        _need(type(unlimited) is bool, "quota status is unknown")
        if not unlimited:
            available = min(available, _integer(domain.get("quota_free_bytes"), "quota_free_bytes"))
        else:
            _need(domain.get("quota_free_bytes") is None, "unlimited quota has conflicting limit")
        if "backing_id" in domain:
            _need(isinstance(domain["backing_id"], str) and domain["backing_id"],
                  "invalid backing identity")
            backing_ids.append(domain["backing_id"])
        demand = demands[domain_id]
        _need(isinstance(demand, dict), "invalid domain stage demand")
        needed = _integer(demand.get("bytes"), "stage bytes")
        needed_inodes = _integer(demand.get("inodes"), "stage inodes")
        if actual_expected.get("platform") == "docker-desktop" and domain_id == mappings["physical_host"]:
            _need(needed_inodes == 0, "existing VHDX growth consumes no new host inode")
            virtual_id = mappings["docker"]
            _need(needed >= _integer(demands[virtual_id].get("bytes"), "virtual stage bytes"),
                  "Desktop physical growth budget omits planned virtual stage peak")
        _need(available >= needed + reserve, "insufficient capacity bytes in " + domain_id)
        _need(inodes >= needed_inodes + reserve_inodes, "insufficient capacity inodes in " + domain_id)
    _need(len(set(backing_ids)) == len(backing_ids), "shared backing capacity counted more than once")
    proof = {"report_id": report["report_id"], "report_sha256": digest(report),
             "observed_at": report["observed_at"], "checked_at": checked.isoformat(),
             "stage": stage, "verdict": "PASS"}
    _need(len(canonical(proof)) <= MAX_METADATA, "admission metadata exceeds 16 KiB")
    return proof


def _run(argv, timeout, runner=None, env=None):
    runner = runner or subprocess.run
    try:
        options = {"stdout": subprocess.PIPE, "stderr": subprocess.PIPE, "text": True,
                   "timeout": timeout, "check": False}
        if env is not None:
            options["env"] = env
        result = runner(argv, **options)
    except (OSError, subprocess.SubprocessError) as exc:
        raise ResourceError("read-only Docker observation failed") from exc
    _need(result.returncode == 0, "read-only Docker observation failed: " + " ".join(argv[:3]))
    output = result.stdout
    _need(isinstance(output, str) and len(output.encode("utf-8")) <= 4 * 1024 * 1024,
          "Docker observation exceeds bounded output size")
    return output


def compose_argv(cfg):
    argv = ["docker", "compose", "-p", cfg.project, "--project-directory", cfg.repo]
    for item in cfg.compose_files:
        argv.extend(["-f", os.path.join(cfg.repo, item)])
    return argv + ["--profile", "tools", "--profile", "airflow"]


def docker_observations(cfg, runner=None):
    timeout = getattr(cfg, "docker_timeout", 60)
    _need(type(timeout) is int and 1 <= timeout <= 600, "invalid Docker observation timeout")
    info = parse_json(_run(["docker", "info", "--format", "{{json .}}"], timeout, runner))
    context = _run(["docker", "context", "show"], timeout, runner).strip()
    config = parse_json(_run(compose_argv(cfg) + ["config", "--format", "json"], timeout, runner))
    _need(isinstance(info, dict) and isinstance(info.get("ID"), str) and info["ID"],
          "Docker daemon identity unknown")
    _need(context and "\n" not in context, "Docker context unknown")
    _need(isinstance(config, dict) and isinstance(config.get("services"), dict),
          "Compose configuration unknown")
    _need(config.get("name") == cfg.project, "Compose project identity mismatch")
    return info, context, config


def observe_identity(cfg, runner=None):
    info, context, config = docker_observations(cfg, runner)
    selected = {}
    mounts = {}
    images = {}
    timeout = getattr(cfg, "docker_timeout", 60)
    for name in SERVICES:
        service = config["services"].get(name)
        _need(isinstance(service, dict), "required Compose service missing: " + name)
        reference = service.get("image")
        _need(isinstance(reference, str) and reference, "service image unknown")
        image = parse_json(_run(["docker", "image", "inspect", reference,
                                 "--format", "{{json .Id}}"], timeout, runner))
        _need(isinstance(image, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", image),
              "image content identity unknown")
        images[name] = {"reference": reference, "id": image}
        keys = ("image", "entrypoint", "command", "volumes", "hostname", "user",
                "mem_limit", "mem_reservation", "working_dir", "profiles", "read_only",
                "storage_opt")
        # Environment is deliberately excluded: the render may contain credentials.
        selected[name] = {key: service.get(key) for key in keys}
        selected[name]["resources"] = service.get("deploy", {}).get("resources")
        selected[name]["runtime_environment"] = {
            key: service.get("environment", {}).get(key)
            for key in ("TMP_DIR", "PYTHONPATH", "SPARK_WORKER_MEMORY", "SPARK_WORKER_CORES",
                        "SPARK_LOCAL_DIRS", "SPARK_WORKER_DIR", "SPARK_CONF_DIR", "TRIP_RAW_ROOT",
                        "RAW_BUCKET", "WAREHOUSE_BUCKET", "CHECKPOINT_BUCKET", "QUARANTINE_BUCKET")}
        mounts[name] = service.get("volumes", [])
    runtime = observe_spark_runtime(cfg, images, runner)
    server_id, _ = standalone_minio(cfg, images, config, runner)
    client_ref = config["services"].get("minio-init", {}).get("image")
    _need(client_ref == MC_REFERENCE, "unsupported MinIO client image reference")
    client_id = parse_json(_run(["docker", "image", "inspect", client_ref,
                                 "--format", "{{json .Id}}"], timeout, runner))
    _need(isinstance(client_id, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", client_id),
          "cached MinIO client image identity is unknown")
    selected["resource_runtime"] = {"spark": runtime, "minio_server_id": server_id,
                                     "mc_image_id": client_id}
    identity = {"project": cfg.project, "daemon_id": info["ID"], "context": context,
                "config_sha256": digest(selected), "images": images,
                "mounts_sha256": digest(mounts)}
    identity["resource_contract"] = 2
    identity["spark_runtime_sha256"] = digest(runtime)
    identity["mc_image_id"] = client_id
    identity["minio_container_id"] = server_id
    if "docker desktop" in str(info.get("OperatingSystem", "")).lower():
        identity["platform"] = "docker-desktop"
    return identity

SPARK_DEFAULTS_SHA256 = "ebfb8dc3bdffbe38a09ceba22062f568c554100b58521a9a0b6f68fb39a76232"
BUCKETS = ("raw", "warehouse", "quarantine", "checkpoints")
MC_REFERENCE = "bitnamilegacy/minio-client:2025.4.16"
SPARK_RUNTIME_SCRIPT = r"""
import hashlib,json,os,pathlib
root=pathlib.Path('/opt/spark/conf')
with (root/'spark-defaults.conf').open('rb') as source: data=source.read(65537)
if len(data)>65536: raise ValueError('mounted Spark configuration exceeds limit')
keys=('TMP_DIR','TMPDIR','SPARK_LOCAL_DIRS','SPARK_EXECUTOR_DIRS','SPARK_WORKER_DIR','SPARK_HOME','SPARK_CONF_DIR','SPARK_WORKER_OPTS','SPARK_DAEMON_JAVA_OPTS','JAVA_TOOL_OPTIONS','_JAVA_OPTIONS','JDK_JAVA_OPTIONS')
workers=[]
for p in pathlib.Path('/proc').iterdir():
 if p.name.isdigit():
  try:
   args=(p/'cmdline').read_bytes().decode().split(chr(0))
   if 'org.apache.spark.deploy.worker.Worker' in args and (p/'exe').resolve(strict=True).name == 'java':
    environment=dict(x.split('=',1) for x in (p/'environ').read_bytes().decode().split(chr(0)) if '=' in x)
    workers.append((args,{k:environment[k] for k in keys if k in environment}))
  except (FileNotFoundError,PermissionError,ProcessLookupError): pass
if len(workers)!=1: raise ValueError('effective worker process unknown')
args,environment=workers[0]
bad=any(x in ('-d','--work-dir','--properties-file') or x.startswith(('-d=','--work-dir=','--properties-file=','-Dspark.local.dir=','-Dspark.worker.dir=','-Djava.io.tmpdir=')) for x in args)
paths={}
for name in ('/tmp','/opt/spark/work'):
 p=pathlib.Path(name)
 paths[name]={'device':p.stat().st_dev,'writable':os.access(name,os.W_OK),'searchable':os.access(name,os.X_OK),'canonical':str(p.resolve())}
print(json.dumps({'config_sha256':hashlib.sha256(data).hexdigest(),'spark_env_present':((root/'spark-env.sh').exists() or (root/'spark-env.sh').is_symlink()),'environment':environment,'argv_override':bad,'paths':paths}))
"""


def require_disabled_quotas(values):
    _need(isinstance(values, dict) and set(values) == set(BUCKETS),
          "all four actual MinIO bucket quota observations are required")
    for bucket in BUCKETS:
        _need(values[bucket] == {"status": "success", "bucket": bucket},
              "limited or unknown MinIO bucket quota is unsupported")
    return True


def validate_spark_runtime(proof):
    _need(isinstance(proof, dict) and proof.get("config_sha256") == SPARK_DEFAULTS_SHA256
          and proof.get("spark_env_present") is False and not proof.get("argv_override", False),
          "actual mounted Spark configuration or worker arguments differ from accepted defaults")
    environment = proof.get("environment")
    _need(isinstance(environment, dict), "effective worker environment is unknown")
    allowed = {"TMP_DIR": "/tmp", "TMPDIR": "/tmp", "SPARK_HOME": "/opt/spark",
               "SPARK_CONF_DIR": "/opt/spark/conf"}
    for key, value in environment.items():
        _need(not value or (key in allowed and value == allowed[key]),
              "unsupported effective Spark worker override: " + key)
    paths = proof.get("paths")
    _need(isinstance(paths, dict) and set(paths) == {"/tmp", "/opt/spark/work"},
          "effective worker scratch/work paths are unknown")
    devices = set()
    for name, value in paths.items():
        _need(isinstance(value, dict) and value.get("writable") is True
              and value.get("searchable") is True and value.get("canonical", name) == name,
              "worker scratch/work permission or canonical path is unsupported")
        devices.add(_integer(value.get("device"), "worker filesystem identity"))
    _need(len(devices) == 1, "worker scratch/work are on different backing filesystems")
    return True


def owned_labels(cfg, service, labels):
    if (labels.get("com.docker.compose.project") != cfg.project
            or labels.get("com.docker.compose.service") != service):
        return False
    # MinIO is exempt: Compose keeps a container without repository mounts, and its old
    # working_dir label, when the project is started again from another checkout.
    return (cfg.project != SHARED_PROJECT or service not in CHECKOUT_SERVICES
            or labels.get("com.docker.compose.project.working_dir") == cfg.repo.rstrip("/"))


def owned_service(cfg, service, expected_image, runner=None):
    ids = _run(compose_argv(cfg) + ["ps", "--all", "--quiet", service],
               cfg.docker_timeout, runner).split()
    _need(len(ids) == 1 and re.fullmatch(r"[0-9a-f]{12,64}", ids[0]),
          "exactly one existing owned resource service is required")
    data = parse_json(_run(["docker", "inspect", ids[0], "--format", "{{json .}}"],
                           cfg.docker_timeout, runner))
    labels = data.get("Config", {}).get("Labels", {})
    _need(owned_labels(cfg, service, labels)
          and data.get("State", {}).get("Running") is True and data.get("Image") == expected_image,
          "actual resource service ownership/checkout/image/running state changed: " + service)
    return ids[0], data


def observe_spark_runtime(cfg, images, runner=None):
    container, data = owned_service(cfg, "spark-worker", images["spark-worker"]["id"], runner)
    proof = parse_json(_run(["docker", "exec", container, "python3", "-c", SPARK_RUNTIME_SCRIPT],
                            cfg.docker_timeout, runner))
    validate_spark_runtime(proof)
    for mount in data.get("Mounts", []):
        target = mount.get("Destination", "")
        _need(not any(name == target or name.startswith(target.rstrip("/") + "/")
                      for name in ("/tmp", "/opt/spark/work")),
              "custom Spark scratch/work mounts are unsupported")
    return proof


def standalone_minio(cfg, images, config, runner=None):
    container, data = owned_service(cfg, "minio", images["minio"]["id"], runner)
    expected = ["server", "/bitnami/minio/data", "--address", ":9000", "--console-address", ":9001"]
    service = config["services"].get("minio", {})
    _need(service.get("entrypoint") == ["minio"] and service.get("command") == expected
          and data.get("Config", {}).get("Entrypoint") == ["minio"]
          and data.get("Config", {}).get("Cmd") == expected,
          "tenant applicability unknown: only the fixed standalone MinIO topology is supported")
    _need(not any("TENANT" in key.upper() for key in service.get("environment", {})),
          "external MinIO tenant management is unsupported")
    return container, data
