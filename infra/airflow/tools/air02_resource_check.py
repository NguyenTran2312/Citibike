#!/usr/bin/env python3
"""Collect AIR02 resource evidence on the Docker host without changing services.

Trusted inventory schema (never DagRun conf):
  inventory_version: 1
  config: {project, repo, compose_files, docker_timeout: 60}
    project is citibike or ends in -itest. On citibike, spark-worker and
    airflow-scheduler must have been started from the checkout in repo.
  month, dataset_months, mappings: {<realm>: <domain>}
  bindings: {<realm>: {kind: docker_root|volume|bind|container_layer,
                       service: <fixed-service>, target: <absolute-container-path>}}
  domains: {<domain>: {reserve_bytes, reserve_inodes, quota_proof: <absolute-file>}}
  stage_demands: {<stage>: {<domain>: {bytes, inodes}}}

quota_proof is independently obtained, fresh JSON:
  {observed_at, origin, daemon_id, domain_id, backing_id: "dev:<stat.st_dev>",
   quota_unlimited: bool, quota_free_bytes: int|null}
Its exact file digest is recorded. An operator must supply actual quota evidence;
missing/old/unobservable evidence is NOT_READY. Silver/Gold budgets declare the
full dataset scope. Final launcher admission independently compares the actual
Bronze union for Silver, or the actual Silver union for Gold.

Native Linux uses verified local paths. Docker Desktop uses --desktop-proof
from air02_desktop_storage.ps1 plus fixed probes in existing owned services.
VM capacity and Windows physical capacity remain separate admission domains;
unobservable or stale mappings are NOT_READY.
"""
import argparse
import importlib.util
import os
import re
import socket
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

_MODULE = Path(__file__).resolve().parents[1] / "launcher" / "air02_resources.py"
_SPEC = importlib.util.spec_from_file_location("air02_resources_collector", _MODULE)
R = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(R)


def _path(value):
    R._need(isinstance(value, str) and os.path.isabs(value), "backing path must be absolute")
    result = Path(value).resolve(strict=True)
    R._need(result.is_dir(), "backing path is not a directory")
    return result


def _service(config, name):
    R._need(name in R.SERVICES, "resource service is not allowlisted")
    value = config["services"].get(name)
    R._need(isinstance(value, dict), "resource service missing")
    return value


def _effective_user(cfg, service, image_id, runner=None):
    if "user" in service:
        return str(service["user"])
    user = R.parse_json(R._run(["docker", "image", "inspect", image_id,
                               "--format", "{{json .Config.User}}"], cfg.docker_timeout, runner))
    R._need(isinstance(user, str) and len(user) <= 128, "image default user is unobservable")
    return user


def _running_container(cfg, service, runner=None, expected_image=None, expected_user=None,
                       expected_target=None, expected_source=None):
    ids = R._run(R.compose_argv(cfg) + ["ps", "--all", "--quiet", service],
                 cfg.docker_timeout, runner).split()
    R._need(len(ids) == 1 and re.fullmatch(r"[0-9a-f]{12,64}", ids[0]),
            "exactly one existing owned resource container is required")
    data = R.parse_json(R._run(["docker", "inspect", ids[0], "--format", "{{json .}}"],
                               cfg.docker_timeout, runner))
    labels = data.get("Config", {}).get("Labels", {})
    R._need(R.owned_labels(cfg, service, labels)
            and data.get("State", {}).get("Running") is True,
            "resource container ownership/checkout/running state unknown: " + service)
    if expected_image is not None:
        R._need(data.get("Image") == expected_image, "resource container image drifted")
    if expected_user is not None:
        R._need(data.get("Config", {}).get("User") == expected_user,
                "resource container user drifted")
    R._need(not data.get("HostConfig", {}).get("ReadonlyRootfs", False),
            "resource container root filesystem is read-only")
    if expected_target is not None:
        mounts = data.get("Mounts")
        R._need(isinstance(mounts, list), "actual resource mounts unknown")
        covering = [mount for mount in mounts
                    if expected_target == mount.get("Destination")
                    or expected_target.startswith(mount.get("Destination", "") + "/")]
        if expected_source is None:
            R._need(not covering, "container-layer target has an unexpected actual mount")
        else:
            R._need(len(covering) == 1 and covering[0].get("RW") is True
                    and os.path.realpath(covering[0].get("Source", "")) == str(expected_source),
                    "actual resource mount does not match its capacity source")
    return ids[0]


def _binding_path(cfg, config, info, binding, runner=None):
    kind = binding.get("kind")
    if kind == "docker_root":
        return _path(info.get("DockerRootDir")), None, None
    name = binding.get("service")
    service = _service(config, name)
    target = binding.get("target")
    R._need(isinstance(target, str) and target.startswith("/")
            and ".." not in target.split("/"), "invalid resource target")
    if kind == "container_layer":
        R._need(target == "/tmp", "only fixed /tmp container-layer probes are supported")
        R._need(not service.get("read_only", False) and not service.get("storage_opt"),
                "container layer is read-only or has unknown quota")
        R._need(not any(target == v.get("target") or target.startswith(v.get("target", "") + "/")
                        for v in service.get("volumes", [])),
                "container-layer target is covered by a mount")
        return _path(info.get("DockerRootDir")), name, target
    matches = [v for v in service.get("volumes", [])
               if v.get("target") == target and v.get("type") == kind]
    R._need(kind in ("volume", "bind") and len(matches) == 1, "resource binding not in Compose")
    mount = matches[0]
    R._need(not mount.get("read_only", False), "resource mount is read-only")
    source = mount.get("source")
    if kind == "volume":
        definition = config.get("volumes", {}).get(source, {})
        actual_name = definition.get("name")
        R._need(isinstance(actual_name, str) and actual_name, "actual Docker volume name unknown")
        volume = R.parse_json(R._run(
            ["docker", "volume", "inspect", actual_name, "--format", "{{json .}}"],
            cfg.docker_timeout, runner))
        R._need(volume.get("Name") == actual_name and volume.get("Driver") == "local"
                and not volume.get("Options"), "volume backing driver/options are unobservable")
        source = volume.get("Mountpoint")
    return _path(source), name, target


def _permission(cfg, config, identity, realm, service, target, path, runner=None):
    R._need(os.access(str(path), os.R_OK | os.W_OK | os.X_OK),
            "local backing permission is not writable/observable")
    if service is None:
        R._need(realm == "docker", "non-Docker realm needs an actual service binding")
        return {"origin": "os.access", "path": str(path), "uid": os.geteuid()}
    probe_service = service
    if realm == "spark_driver":
        R._need(service == "spark-batch" and target == "/tmp",
                "driver probe requires fixed spark-batch /tmp")
        probe_service = "spark-worker"
        peer = _service(config, probe_service)
        driver = _service(config, service)
        R._need(identity["images"][service]["id"] == identity["images"][probe_service]["id"]
                and peer.get("user") == driver.get("user")
                and str(driver.get("user")) in ("0", "0:0", "root")
                and not peer.get("read_only", False),
                "driver /tmp permission peer does not match root image/user")
    expected_services = {"minio": "minio", "spark_worker": "spark-worker",
                         "launcher_log": "airflow-scheduler"}
    if realm in expected_services:
        R._need(service == expected_services[realm], "realm service binding mismatch")
    container = _running_container(cfg, probe_service, runner,
                                   identity["images"][probe_service]["id"],
                                   _effective_user(cfg, _service(config, probe_service),
                                                   identity["images"][probe_service]["id"], runner),
                                   target, None if target == "/tmp" else path)
    R._run(["docker", "exec", container, "test", "-w", target], cfg.docker_timeout, runner)
    R._run(["docker", "exec", container, "test", "-x", target], cfg.docker_timeout, runner)
    return {"origin": "docker exec test -w/-x", "service": probe_service,
            "container_id": container, "target": target,
            "permission_peer_for_driver": realm == "spark_driver"}



def _windows_path(value):
    from pathlib import PureWindowsPath
    R._need(isinstance(value, str) and bool(value), "Windows proof path is missing")
    path = PureWindowsPath(value)
    R._need(path.is_absolute() and path.drive and not str(path).startswith("\\\\")
            and ".." not in path.parts, "Windows proof path must be an absolute local drive path")
    return path


def validate_desktop_proof(proof, identity, now=None):
    from pathlib import PureWindowsPath
    R._need(isinstance(proof, dict) and type(proof.get("proof_version")) is int
            and proof["proof_version"] == 1 and proof.get("platform") == "docker-desktop",
            "invalid Desktop proof version/platform")
    R.fresh(proof.get("observed_at"), now)
    R._need(proof.get("daemon_id") == identity["daemon_id"], "Desktop proof daemon mismatch")
    R._need(proof.get("docker_context") == "desktop-linux"
            and proof.get("docker_endpoint") == "npipe:////./pipe/dockerDesktopLinuxEngine",
            "Desktop physical proof did not observe the exact local Desktop Linux engine")
    R._need(proof.get("path_ancestors_no_reparse") is True
            and proof.get("path_validation_origin") == "VHDX leaf and every ancestor through drive root",
            "Desktop physical proof did not reject redirected VHDX ancestors")
    settings = _windows_path(proof.get("settings_path"))
    R._need(tuple(part.lower() for part in settings.parts[-4:]) ==
            ("appdata", "roaming", "docker", "settings-store.json"),
            "Desktop settings proof path is not the standard user settings")
    profile = PureWindowsPath(*settings.parts[:-4])
    custom = proof.get("custom_wsl_distro_dir")
    base = _windows_path(custom) if custom else profile / "AppData/Local/Docker/wsl"
    vhdx = _windows_path(proof.get("vhdx_path"))
    R._need(vhdx == base / "disk/docker_data.vhdx", "Desktop VHDX does not match current settings")
    drive = _windows_path(proof.get("host_drive_root"))
    R._need(drive == PureWindowsPath(vhdx.anchor), "Desktop host drive mismatches VHDX")
    R._integer(proof.get("available_bytes"), "Windows available bytes")
    R._need(R._integer(proof.get("vhdx_length_bytes"), "VHDX length") > 0,
            "Desktop VHDX does not exist")
    R._need(proof.get("vhdx_readonly") is False
            and proof.get("capacity_origin") == "System.IO.DriveInfo.AvailableFreeSpace"
            and proof.get("mapping_origin") == "Docker Desktop settings-store.json"
            and isinstance(proof.get("settings_sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", proof["settings_sha256"]),
            "Desktop mapping/capacity origin is unobservable")
    return proof


def _desktop_container(cfg, config, identity, name, target, volume=None, runner=None):
    service = _service(config, name)
    R._need(not service.get("read_only", False) and not service.get("storage_opt"),
            "Desktop writable layer has read-only/unknown storage limits")
    ids = R._run(R.compose_argv(cfg) + ["ps", "--all", "--quiet", name],
                 cfg.docker_timeout, runner).split()
    R._need(len(ids) == 1 and re.fullmatch(r"[0-9a-f]{12,64}", ids[0]),
            "one existing owned Desktop service is required")
    data = R.parse_json(R._run(["docker", "inspect", ids[0], "--format", "{{json .}}"],
                               cfg.docker_timeout, runner))
    labels = data.get("Config", {}).get("Labels", {})
    R._need(R.owned_labels(cfg, name, labels)
            and data.get("State", {}).get("Running") is True
            and data.get("Image") == identity["images"][name]["id"]
            and data.get("Config", {}).get("User", "") == _effective_user(
                cfg, service, identity["images"][name]["id"], runner)
            and data.get("HostConfig", {}).get("ReadonlyRootfs") is False
            and not data.get("HostConfig", {}).get("StorageOpt"),
            "Desktop resource witness ownership/checkout/image/user/storage state mismatch: " + name)
    mounts = data.get("Mounts")
    R._need(isinstance(mounts, list), "Desktop actual mounts unknown")
    covering = [mount for mount in mounts if target == mount.get("Destination")
                or target.startswith(mount.get("Destination", "") .rstrip("/") + "/")]
    if volume is None:
        R._need(not covering, "Desktop layer path has an external/unknown mount")
        # Current containerd engines expose Driver and omit legacy GraphDriver.
        # Accept actual container evidence, rejecting absent or conflicting fields.
        graph = data.get("GraphDriver") or {}
        drivers = [value for value in (data.get("Driver"), graph.get("Name")) if value]
        R._need(bool(drivers) and all(str(value).lower() in ("overlay2", "overlayfs", "overlay")
                                     for value in drivers),
                "Desktop default writable-layer backing is unobservable")
    else:
        R._need(len(covering) == 1 and covering[0].get("Type") == "volume"
                and covering[0].get("Name") == volume and covering[0].get("RW") is True,
                "Desktop resource is not the expected writable managed volume")
        details = R.parse_json(R._run(
            ["docker", "volume", "inspect", volume, "--format", "{{json .}}"],
            cfg.docker_timeout, runner))
        R._need(details.get("Name") == volume and details.get("Driver") == "local"
                and not details.get("Options")
                and details.get("Mountpoint") == "/var/lib/docker/volumes/" + volume + "/_data"
                and covering[0].get("Source") == details["Mountpoint"],
                "Desktop external/custom volume backing is unsupported")
    return ids[0]


def _df_available(cfg, container, target, inode=False, runner=None):
    option = "-Pi" if inode else "-Pk"
    output = R._run(["docker", "exec", container, "df", option, target],
                    cfg.docker_timeout, runner)
    rows = [line.split() for line in output.splitlines() if line.strip()]
    R._need(len(rows) >= 2 and len(rows[-1]) >= 6 and rows[-1][3].isdigit(),
            "Desktop df capacity/inodes are unobservable")
    value = int(rows[-1][3])
    if inode:
        R._need(value > 0, "Desktop Linux inode capacity is unknown or exhausted")
    return value if inode else value * 1024



def collect_minio_quota(cfg, identity, config, observed, runner=None):
    from urllib.parse import quote
    container, data = R.standalone_minio(cfg, identity["images"], config, runner)
    R._need(container == identity.get("minio_container_id"), "MinIO server changed during quota read")
    network = config.get("networks", {}).get("citibike", {})
    network_name = network.get("name")
    R._need(isinstance(network_name, str) and network_name and not network.get("external")
            and network_name in data.get("NetworkSettings", {}).get("Networks", {}),
            "owned MinIO network topology is unknown")
    actual_network = R.parse_json(R._run(
        ["docker", "network", "inspect", network_name, "--format", "{{json .}}"],
        cfg.docker_timeout, runner))
    R._need(actual_network.get("Name") == network_name
            and actual_network.get("Labels", {}).get("com.docker.compose.project") == cfg.project,
            "MinIO network ownership differs from the accepted project")
    variables = dict(item.split("=", 1) for item in data.get("Config", {}).get("Env", []) if "=" in item)
    user, password = variables.get("MINIO_ROOT_USER"), variables.get("MINIO_ROOT_PASSWORD")
    R._need(bool(user) and bool(password) and not any(key.endswith("_FILE") for key in variables
            if key.startswith("MINIO_ROOT_")), "MinIO admin credential source is unsupported")
    environment = dict(os.environ)
    environment["MC_HOST_air02"] = "http://{}:{}@minio:9000".format(
        quote(user, safe=""), quote(password, safe=""))
    values = {}
    for bucket in R.BUCKETS:
        # The cached client is an ephemeral read-only command, not a daemon.
        # The in-container timeout bounds it even if the CLI connection is lost.
        argv = ["docker", "run", "--rm", "--pull", "never", "--read-only",
                "--network", network_name, "--cap-drop", "ALL",
                "--security-opt", "no-new-privileges",
                "--tmpfs", "/tmp:rw,noexec,nosuid,size=16m",
                "--env", "MC_CONFIG_DIR=/tmp/.mc", "--env", "MC_HOST_air02",
                "--entrypoint", "/usr/bin/timeout", identity["mc_image_id"],
                str(max(1, min(20, cfg.docker_timeout - 3))), "mc", "--json",
                "quota", "info", "air02/" + bucket]
        values[bucket] = R.parse_json(R._run(argv, cfg.docker_timeout, runner, env=environment))
    R.require_disabled_quotas(values)
    return {"observed_at": observed.isoformat(), "daemon_id": identity["daemon_id"],
            "project": cfg.project, "container_id": container,
            "server_image_id": identity["images"]["minio"]["id"],
            "mc_image_id": identity["mc_image_id"],
            "tenant_applicability": "fixed-standalone-no-external-manager", "buckets": values}


def collect_spark_runtime(cfg, identity, config, runner=None):
    # Compose overrides could affect future drivers without affecting the running worker.
    for name in ("spark-batch", "spark-batch-silver", "spark-worker"):
        service = _service(config, name)
        environment = service.get("environment", {})
        command = service.get("command", [])
        R._need(isinstance(command, list), "unsupported Spark command form")
        for argument in command:
            R._need(isinstance(argument, str) and argument != "-d" and not argument.startswith("-d=")
                    and not any(token in argument for token in (
                "spark.local.dir", "spark.worker.dir", "java.io.tmpdir", "extraJavaOptions",
                "--properties-file", "--driver-java-options", "--work-dir")),
                "custom Spark command storage/JVM overrides are unsupported")
        for key, expected in (("RAW_BUCKET", "raw"), ("WAREHOUSE_BUCKET", "warehouse"),
                              ("CHECKPOINT_BUCKET", "checkpoints"), ("QUARANTINE_BUCKET", "quarantine"),
                              ("TRIP_RAW_ROOT", "s3a://raw")):
            R._need(environment.get(key) in (None, "", expected), "custom MinIO bucket scope is unsupported")
        for key in ("SPARK_LOCAL_DIRS", "SPARK_EXECUTOR_DIRS", "SPARK_WORKER_DIR", "SPARK_SUBMIT_OPTS",
                    "SPARK_WORKER_OPTS", "SPARK_DAEMON_JAVA_OPTS", "JAVA_TOOL_OPTIONS",
                    "_JAVA_OPTIONS", "JDK_JAVA_OPTIONS"):
            R._need(not environment.get(key), "unsupported Spark Compose runtime override: " + key)
        for key, expected in (("TMP_DIR", "/tmp"), ("TMPDIR", "/tmp"),
                              ("SPARK_CONF_DIR", "/opt/spark/conf"), ("SPARK_HOME", "/opt/spark")):
            R._need(environment.get(key) in (None, "", expected), "unsupported Spark default path")
    proof = R.observe_spark_runtime(cfg, identity["images"], runner)
    R._need(R.digest(proof) == identity.get("spark_runtime_sha256"),
            "actual worker runtime differs from independent identity")
    return proof


def _collect_desktop(inventory, cfg, identity, config, proof, observed, runner=None):
    R._need(proof is not None, "Desktop requires fresh physical host VHDX proof")
    proof_file = None
    if isinstance(proof, (str, Path)):
        proof_path = Path(proof)
        with proof_path.open("rb") as stream:
            proof_bytes = stream.read(R.MAX_REPORT + 1)
        R._need(len(proof_bytes) <= R.MAX_REPORT, "Desktop proof exceeds 64 KiB")
        proof = R.parse_json(proof_bytes)
        modified = proof_path.stat().st_mtime
        from datetime import datetime, timezone
        modified_at = datetime.fromtimestamp(modified, timezone.utc).isoformat()
        R.fresh(modified_at, observed)
        proof_file = {"mtime": modified_at,
                      "file_sha256": __import__("hashlib").sha256(proof_bytes).hexdigest()}
    proof = validate_desktop_proof(proof, identity, observed)
    mappings = inventory.get("mappings")
    bindings = inventory.get("bindings")
    supplied = inventory.get("domains")
    realms = R.REALMS + ("physical_host",)
    R._need(isinstance(mappings, dict) and set(realms) <= set(mappings)
            and isinstance(bindings, dict) and set(R.REALMS) <= set(bindings),
            "Desktop physical and virtual realm bindings are required")
    R._need(all(isinstance(mappings[r], str) for r in realms),
            "Desktop domain IDs must be strings")
    virtual_ids = {mappings[r] for r in R.REALMS}
    R._need(len(virtual_ids) == 1 and mappings["physical_host"] not in virtual_ids,
            "Desktop capacity must aggregate one virtual domain and one physical bottleneck")
    virtual_id = mappings["docker"]
    physical_id = mappings["physical_host"]
    R._need(isinstance(supplied, dict) and set(supplied) == {virtual_id, physical_id},
            "Desktop domain inventory mismatch")
    observations = []
    permissions = {"physical_host": True}
    expected_services = {"docker": "airflow-scheduler", "minio": "minio",
                         "spark_worker": "spark-worker", "launcher_log": "airflow-scheduler",
                         "spark_driver": "spark-batch"}
    for realm in R.REALMS:
        binding = bindings[realm]
        R._need(isinstance(binding, dict) and binding.get("service") == expected_services[realm],
                "Desktop realm service binding mismatch")
        name = binding["service"]
        target = binding.get("target")
        kind = binding.get("kind")
        R._need(isinstance(target, str) and target.startswith("/")
                and ".." not in target.split("/"), "invalid Desktop resource target")
        service = _service(config, name)
        volume = None
        if realm == "spark_driver":
            R._need(target == (service.get("environment", {}).get("TMP_DIR") or "/tmp")
                    and target == "/tmp" and kind == "container_layer",
                    "Desktop driver temporary path must use default writable /tmp")
            peer = _service(config, "spark-worker")
            R._need(identity["images"][name]["id"] == identity["images"]["spark-worker"]["id"]
                    and service.get("user") == peer.get("user")
                    and str(service.get("user")) in ("0", "0:0", "root")
                    and not service.get("read_only", False) and not service.get("storage_opt")
                    and not any(target == m.get("target") or target.startswith(
                        m.get("target", "").rstrip("/") + "/") for m in service.get("volumes", [])),
                    "Desktop driver permission peer/config does not match")
            name = "spark-worker"
        if kind == "volume":
            matches = [mount for mount in service.get("volumes", [])
                       if mount.get("target") == target and mount.get("type") == "volume"
                       and not mount.get("read_only", False)]
            R._need(len(matches) == 1, "Desktop resource volume not in Compose")
            definition = config.get("volumes", {}).get(matches[0].get("source"), {})
            R._need(not definition.get("external") and not definition.get("driver_opts"),
                    "Desktop external/custom data volume unsupported")
            volume = definition.get("name")
            R._need(isinstance(volume, str) and bool(volume), "Desktop actual volume name unknown")
        else:
            R._need(kind == "container_layer" and target == "/tmp"
                    and realm in ("docker", "spark_worker", "spark_driver"),
                    "Desktop external bind/data/tmp storage is unsupported")
        container = _desktop_container(cfg, config, identity, name, target, volume, runner)
        R._run(["docker", "exec", container, "test", "-w", target], cfg.docker_timeout, runner)
        R._run(["docker", "exec", container, "test", "-x", target], cfg.docker_timeout, runner)
        observations.append({"realm": realm, "service": name, "container_id": container,
                             "target": target, "free_bytes": _df_available(cfg, container, target, runner=runner),
                             "free_inodes": _df_available(cfg, container, target, inode=True, runner=runner),
                             "origin": "owned docker exec df -Pk/-Pi and test -w/-x"})
        permissions[realm] = True
    runtime = collect_spark_runtime(cfg, identity, config, runner)
    quotas = collect_minio_quota(cfg, identity, config, observed, runner)
    worker = _desktop_container(cfg, config, identity, "spark-worker", "/opt/spark/work", runner=runner)
    observations.append({"realm": "spark_worker_work", "service": "spark-worker", "container_id": worker,
                         "target": "/opt/spark/work",
                         "free_bytes": _df_available(cfg, worker, "/opt/spark/work", runner=runner),
                         "free_inodes": _df_available(cfg, worker, "/opt/spark/work", inode=True, runner=runner),
                         "origin": "actual worker work directory df and effective process proof"})
    free_bytes = min(item["free_bytes"] for item in observations)
    free_inodes = min(item["free_inodes"] for item in observations)
    proof_sha = R.digest(proof)
    domains = {
        virtual_id: {"backing_id": identity["daemon_id"] + ":docker-data-vhdx",
                     "free_bytes": free_bytes, "free_inodes": free_inodes,
                     "reserve_bytes": supplied[virtual_id].get("reserve_bytes"),
                     "reserve_inodes": supplied[virtual_id].get("reserve_inodes"),
                     "quota_unlimited": False, "quota_free_bytes": free_bytes,
                     "quota_observed_at": observed.isoformat(),
                     "quota_origin": "minimum observed Docker-managed df available"},
        physical_id: {"backing_id": "windows:" + proof["host_drive_root"].lower(),
                      "free_bytes": proof["available_bytes"], "free_inodes": 0,
                      "reserve_bytes": supplied[physical_id].get("reserve_bytes"), "reserve_inodes": 0,
                      "quota_unlimited": False, "quota_free_bytes": proof["available_bytes"],
                      "quota_observed_at": proof["observed_at"],
                      "capacity_origin": proof["capacity_origin"], "desktop_proof_sha256": proof_sha,
                      "docker_context": proof["docker_context"], "docker_endpoint": proof["docker_endpoint"],
                      "path_ancestors_no_reparse": proof["path_ancestors_no_reparse"],
                      "path_validation_origin": proof["path_validation_origin"],
                      "vhdx_path": proof["vhdx_path"], "vhdx_length_bytes": proof["vhdx_length_bytes"]}}
    report = {"report_version": 1, "report_id": str(uuid.uuid4()), "observed_at": observed.isoformat(),
              "identity": identity, "minio_quota": quotas, "spark_runtime": runtime,
              "month": inventory.get("month"),
              "dataset_months": inventory.get("dataset_months"), "mappings": mappings,
              "permissions": permissions, "domains": domains, "stage_demands": inventory.get("stage_demands"),
              "evidence": {"origin": "Docker Desktop managed VHDX plus Windows physical DriveInfo",
                           "desktop_proof": proof, "desktop_proof_sha256": proof_sha,
                           "desktop_proof_file": proof_file,
                           "observations": observations, "inventory_sha256": R.digest(inventory)}}
    R._need(R.observe_identity(cfg, runner) == identity, "Desktop identity changed during collection")
    R._need(isinstance(report["stage_demands"], dict) and bool(report["stage_demands"]),
            "Desktop planned stage peak budgets required")
    for stage in report["stage_demands"]:
        expected = dict(identity)
        if stage in ("spark_silver", "dbt_gold_and_quality"):
            expected["required_dataset_months"] = report["dataset_months"]
        R.validate_report(report, expected, stage, report["month"], observed)
    return report


def collect(inventory, runner=None, now=None, desktop_proof=None):
    R._need(type(inventory.get("inventory_version")) is int
            and inventory["inventory_version"] == 1, "unsupported trusted inventory version")
    R._need(hasattr(os, "statvfs") and hasattr(os, "geteuid"),
            "local physical backing is unobservable on this host; use an explicit host observer")
    settings = inventory.get("config")
    R._need(isinstance(settings, dict), "trusted Docker config is required")
    R._need(isinstance(settings.get("project"), str) and
            re.fullmatch(R.SHARED_PROJECT + r"|[a-z0-9][a-z0-9_-]*-itest", settings["project"]),
            "collector is restricted to the citibike project or an owned -itest project")
    R._need(os.path.isabs(settings.get("repo", "")), "absolute trusted repo is required")
    R._need(isinstance(settings.get("compose_files"), list) and settings["compose_files"],
            "trusted Compose files are required")
    cfg = SimpleNamespace(project=settings["project"], repo=settings["repo"],
                          compose_files=settings["compose_files"],
                          docker_timeout=settings.get("docker_timeout", 60))
    observed = R.utc_now(now)
    identity = R.observe_identity(cfg, runner)
    info, context, config = R.docker_observations(cfg, runner)
    R._need(info["ID"] == identity["daemon_id"] and context == identity["context"],
            "Docker identity changed during collection")
    if identity.get("platform") == "docker-desktop":
        R._need(info.get("DockerRootDir") == "/var/lib/docker",
                "Desktop custom engine data root cannot be bound to the default VHDX")
        return _collect_desktop(inventory, cfg, identity, config, desktop_proof, observed, runner)
    endpoint = R.parse_json(R._run(
        ["docker", "context", "inspect", context, "--format", "{{json .Endpoints.docker.Host}}"],
        cfg.docker_timeout, runner))
    R._need(isinstance(endpoint, str) and endpoint.startswith("unix:///")
            and info.get("Name") in (socket.gethostname(), socket.getfqdn()),
            "Docker physical host is remote/Desktop or unobservable; local path capacity is not proof")
    mappings = inventory.get("mappings")
    bindings = inventory.get("bindings")
    domains = inventory.get("domains")
    R._need(isinstance(mappings, dict) and isinstance(bindings, dict)
            and set(R.REALMS) <= set(mappings) and set(R.REALMS) <= set(bindings),
            "all physical resource bindings are required")
    R._need(isinstance(domains, dict) and set(domains) == set(mappings.values()),
            "domain inventory must cover each actual backing once")
    result_domains = {}
    paths = {}
    permissions = {}
    origins = {}
    for realm in R.REALMS:
        binding = bindings[realm]
        R._need(isinstance(binding, dict), "invalid realm binding")
        R._need((realm == "docker") == (binding.get("kind") == "docker_root"),
                "DockerRootDir must bind only the Docker realm")
        path, service, target = _binding_path(cfg, config, info, binding, runner)
        stat = path.stat()
        backing = "dev:" + str(stat.st_dev)
        domain_id = mappings[realm]
        R._need(isinstance(domain_id, str) and domain_id in domains, "unknown physical domain")
        paths.setdefault(domain_id, []).append(str(path))
        if domain_id in result_domains:
            R._need(result_domains[domain_id]["backing_id"] == backing,
                    "one domain combines distinct physical filesystems")
        else:
            R._need(not any(d["backing_id"] == backing for d in result_domains.values()),
                    "shared filesystem is double-counted as distinct domains")
            supplied = domains[domain_id]
            R._need(isinstance(supplied, dict), "invalid domain inventory")
            proof_path = supplied.get("quota_proof")
            R._need(isinstance(proof_path, str) and os.path.isabs(proof_path),
                    "fresh explicit quota proof path is required")
            proof = R.read_report(proof_path)
            R.fresh(proof.get("observed_at"), observed)
            R._need(proof.get("daemon_id") == identity["daemon_id"]
                    and proof.get("domain_id") == domain_id
                    and proof.get("backing_id") == backing
                    and isinstance(proof.get("origin"), str) and bool(proof["origin"].strip()),
                    "quota evidence does not bind the observed backing")
            fs = os.statvfs(str(path))
            R._need(fs.f_files > 0, "filesystem inode capacity is unobservable")
            result_domains[domain_id] = {
                "backing_id": backing, "free_bytes": fs.f_bavail * fs.f_frsize,
                "free_inodes": fs.f_favail, "reserve_bytes": supplied.get("reserve_bytes"),
                "reserve_inodes": supplied.get("reserve_inodes"),
                "quota_unlimited": proof.get("quota_unlimited"),
                "quota_free_bytes": proof.get("quota_free_bytes"),
                "quota_evidence_sha256": R.digest(proof),
                "quota_observed_at": proof["observed_at"], "quota_origin": proof["origin"]}
        origins[realm] = _permission(cfg, config, identity, realm, service, target, path, runner)
        permissions[realm] = True
    R._need(R.observe_identity(cfg, runner) == identity,
            "Docker/image/config identity changed during collection")
    runtime = collect_spark_runtime(cfg, identity, config, runner)
    quotas = collect_minio_quota(cfg, identity, config, observed, runner)
    report = {"report_version": 1, "report_id": str(uuid.uuid4()),
              "observed_at": observed.isoformat(), "identity": identity,
              "minio_quota": quotas, "spark_runtime": runtime,
              "month": inventory.get("month"), "dataset_months": inventory.get("dataset_months"),
              "mappings": mappings, "permissions": permissions, "domains": result_domains,
              "stage_demands": inventory.get("stage_demands"),
              "evidence": {"origin": "owned host read-only statvfs/Docker inspection",
                           "paths": paths, "permissions": origins,
                           "inventory_sha256": R.digest(inventory)}}
    stages = report["stage_demands"]
    R._need(isinstance(stages, dict) and stages, "explicit stage peak budgets required")
    for stage in stages:
        expected = dict(identity)
        if stage in ("spark_silver", "dbt_gold_and_quality"):
            # Declared budget scope is not proof of the actual Bronze/Silver union.
            # The final launcher callback independently supplies the actual union.
            expected["required_dataset_months"] = report["dataset_months"]
        R.validate_report(report, expected, stage, report["month"], now=observed)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--desktop-proof", help="fresh trusted Windows physical VHDX proof JSON")
    args = parser.parse_args(argv)
    try:
        output = Path(args.output)
        R._need(output.is_absolute() and output.name == "attestation.json"
                and output.parent.is_dir(), "output must be an existing owned directory/attestation.json")
        report = collect(R.read_report(args.inventory), desktop_proof=args.desktop_proof)
        R.write_report(output, report)
        print("READY " + R.canonical({"report_id": report["report_id"],
                                     "report_sha256": R.digest(report),
                                     "observed_at": report["observed_at"]}).decode("utf-8"))
        return 0
    except (R.ResourceError, OSError, TypeError, KeyError) as exc:
        print("NOT_READY: " + str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
