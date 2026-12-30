"""Resource admission tests: no Docker or Airflow required."""
import copy
import importlib.util
import pathlib
import tempfile
import unittest

PATH = pathlib.Path(__file__).parents[2] / "infra/airflow/launcher/air02_resources.py"
spec = importlib.util.spec_from_file_location("air02_resources", PATH)
resources = importlib.util.module_from_spec(spec)
spec.loader.exec_module(resources)


MINIO_COMMAND = ["server", "/bitnami/minio/data", "--address", ":9000", "--console-address", ":9001"]

def runtime_record():
    return {"config_sha256": resources.SPARK_DEFAULTS_SHA256, "spark_env_present": False,
            "environment": {}, "argv_override": False,
            "paths": {p: {"device": 1, "writable": True, "searchable": True, "canonical": p}
                      for p in ("/tmp", "/opt/spark/work")}}

class ResourceAdmissionTests(unittest.TestCase):
    def report(self):
        return {"report_version": 1, "report_id": "12345678-1234-4234-8234-123456789abc",
                "observed_at": "2026-12-20T00:00:00Z", "identity": {"project": "owned-itest"},
                "month": "2026-03", "dataset_months": ["2026-03"],
                "mappings": {k: "shared" for k in resources.REALMS},
                "permissions": {k: True for k in resources.REALMS},
                "domains": {"shared": {"free_bytes": 1000, "free_inodes": 100,
                    "quota_unlimited": True, "quota_free_bytes": None,
                    "reserve_bytes": 100, "reserve_inodes": 10}},
                "stage_demands": {"spark_bronze": {"shared": {"bytes": 500, "inodes": 5}}}}
    def admit(self, report, now="2026-12-20T00:04:59Z"):
        return resources.validate_report(report, {"project": "owned-itest"},
                                         "spark_bronze", "2026-03", now=now)
    def test_valid_shared_capacity_and_admission_proof(self):
        got = self.admit(self.report())
        self.assertEqual(got["verdict"], "PASS")
        self.assertEqual(got["stage"], "spark_bronze")
        self.assertEqual(len(got["report_sha256"]), 64)
    def test_age_future_identity_and_capacity_fail_closed(self):
        for change in [lambda r:r.update(observed_at="2026-12-19T23:59:58Z"),
                       lambda r:r.update(observed_at="2026-12-20T00:05:06Z"),
                       lambda r:r["identity"].update(project="other-itest"),
                       lambda r:r["domains"]["shared"].update(free_bytes=599),
                       lambda r:r["domains"]["shared"].update(free_inodes=14),
                       lambda r:r["domains"]["shared"].update(quota_unlimited=False),
                       lambda r:r["permissions"].update(minio=False),
                       lambda r:r["stage_demands"].update(spark_bronze={})]:
            report=self.report();change(report)
            with self.subTest(report=report), self.assertRaises(resources.ResourceError):
                self.admit(report)
    def test_quota_limit_shared_budget_and_dataset(self):
        for quota in [None, 599, True, -1]:
            report=self.report();report["domains"]["shared"].update(quota_unlimited=False,quota_free_bytes=quota)
            with self.subTest(quota=quota), self.assertRaises(resources.ResourceError):self.admit(report)
        report=self.report();report["dataset_months"]=["2027-01"]
        with self.assertRaises(resources.ResourceError):self.admit(report)
    def test_admits_every_month_the_dag_offers(self):
        contracts_spec = importlib.util.spec_from_file_location("air02_contracts", PATH.with_name("air02_contracts.py"))
        contracts = importlib.util.module_from_spec(contracts_spec)
        contracts_spec.loader.exec_module(contracts)
        self.assertEqual(contracts.MONTHS[-1], "2026-12")
        report = self.report()
        report["dataset_months"] = list(contracts.MONTHS)
        for month in contracts.MONTHS:
            report["month"] = month
            with self.subTest(month=month):
                self.assertEqual(resources.validate_report(
                    report, {"project": "owned-itest"}, "spark_bronze", month,
                    now="2026-12-20T00:04:59Z")["verdict"], "PASS")
    def test_missing_realms_and_nonintegral_demands_rejected(self):
        for mutate in [lambda r:r["mappings"].pop("docker"),
                       lambda r:r["stage_demands"]["spark_bronze"]["shared"].update(bytes=True),
                       lambda r:r.update(report_version=True),
                       lambda r:r.update(observed_at="invalid")]:
            report=self.report();mutate(report)
            with self.assertRaises(resources.ResourceError):self.admit(report)
    def test_read_limit_and_atomic_publication(self):
        with tempfile.TemporaryDirectory() as d:
            path=pathlib.Path(d)/"attestation.json"
            resources.write_report(path,self.report())
            self.assertEqual(resources.read_report(path)["report_version"],1)
            path.write_text("x"*65537)
            with self.assertRaises(resources.ResourceError):resources.read_report(path)



class ResourceFaultTests(unittest.TestCase):
    report = ResourceAdmissionTests.report
    admit = ResourceAdmissionTests.admit
    def test_shared_backing_cannot_be_split_into_two_capacity_pools(self):
        report = self.report()
        report["domains"]["shared"]["backing_id"] = "dev:42"
        report["domains"]["second"] = copy.deepcopy(report["domains"]["shared"])
        report["mappings"]["minio"] = "second"
        report["stage_demands"]["spark_bronze"]["second"] = {"bytes": 500, "inodes": 5}
        with self.assertRaisesRegex(resources.ResourceError, "counted more than once"):
            self.admit(report)

    def test_every_domain_needs_complete_peak_and_inode_budget(self):
        mutations = [
            lambda r: r["domains"]["shared"].pop("free_inodes"),
            lambda r: r["domains"]["shared"].pop("reserve_inodes"),
            lambda r: r["stage_demands"]["spark_bronze"]["shared"].pop("inodes"),
            lambda r: r["domains"]["shared"].update(free_bytes=999.0),
            lambda r: r["stage_demands"]["spark_bronze"]["shared"].update(inodes=-1),
            lambda r: r["domains"]["shared"].update(quota_unlimited=1),
            lambda r: r["domains"]["shared"].update(quota_free_bytes=900),
        ]
        for mutate in mutations:
            report = self.report()
            mutate(report)
            with self.subTest(report=report), self.assertRaises(resources.ResourceError):
                self.admit(report)

    def test_silver_needs_independent_actual_union_not_only_requested_month(self):
        report = self.report()
        report["stage_demands"]["spark_silver"] = report["stage_demands"]["spark_bronze"]
        now = "2026-12-20T00:00:01Z"
        with self.assertRaisesRegex(resources.ResourceError, "union is unknown"):
            resources.validate_report(report, {"project": "owned-itest"},
                                      "spark_silver", "2026-03", now)
        expected = {"project": "owned-itest", "required_dataset_months": ["2026-03", "2026-10"]}
        with self.assertRaisesRegex(resources.ResourceError, "omits existing"):
            resources.validate_report(report, expected, "spark_silver", "2026-03", now)
        report["dataset_months"].append("2026-10")
        result = resources.validate_report(report, expected, "spark_silver", "2026-03", now)
        self.assertEqual(result["verdict"], "PASS")

    def test_gold_requires_full_silver_union_and_separate_peak_budget(self):
        report = self.report()
        report["stage_demands"]["dbt_gold_and_quality"] = report["stage_demands"]["spark_bronze"]
        now = "2026-12-20T00:00:01Z"
        with self.assertRaisesRegex(resources.ResourceError, "union is unknown"):
            resources.validate_report(report, {"project":"owned-itest"}, "dbt_gold_and_quality", "2026-03", now)
        expected = {"project":"owned-itest", "required_dataset_months":["2026-03","2026-10"]}
        with self.assertRaisesRegex(resources.ResourceError, "omits existing"):
            resources.validate_report(report, expected, "dbt_gold_and_quality", "2026-03", now)
        report["dataset_months"].append("2026-10")
        self.assertEqual(resources.validate_report(report, expected, "dbt_gold_and_quality", "2026-03", now)["verdict"],"PASS")
        del report["stage_demands"]["dbt_gold_and_quality"]
        with self.assertRaises(resources.ResourceError):
            resources.validate_report(report, expected, "dbt_gold_and_quality", "2026-03", now)

    def test_report_hash_covers_budgets_and_atomic_write_preserves_old_on_failure(self):
        from unittest import mock
        first = self.report()
        second = copy.deepcopy(first)
        second["stage_demands"]["spark_bronze"]["shared"]["bytes"] += 1
        self.assertNotEqual(self.admit(first)["report_sha256"], self.admit(second)["report_sha256"])
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "attestation.json"
            resources.write_report(path, first)
            before = path.read_bytes()
            with mock.patch.object(resources.os, "replace", side_effect=OSError("disk fault")):
                with self.assertRaises(resources.ResourceError):
                    resources.write_report(path, second)
            self.assertEqual(path.read_bytes(), before)
            self.assertEqual([p.name for p in pathlib.Path(tmp).iterdir()], ["attestation.json"])

    def test_strict_json_rejects_duplicates_nonfinite_and_oversized_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "attestation.json"
            for invalid in ('{"a":1,"a":2}', '{"a":NaN}', '{"a":1e999}', '[]'):
                path.write_text(invalid)
                with self.subTest(invalid=invalid), self.assertRaises(resources.ResourceError):
                    resources.read_report(path)
            report = self.report()
            report["extra"] = "x" * 65536
            with self.assertRaises(resources.ResourceError):
                resources.write_report(path, report)


class DockerIdentityTests(unittest.TestCase):
    def setUp(self):
        import json
        from types import SimpleNamespace
        self.json = json
        self.cfg = SimpleNamespace(project="owned-itest", repo="/owned",
                                   compose_files=("docker-compose.yml",), docker_timeout=7)
        self.calls = []
        self.image = "sha256:" + "a" * 64
        self.config = {"name": self.cfg.project, "services": {
            service: {"image": "owned:" + service, "user": "0:0",
                      "volumes": [], "environment": {"PASSWORD": "private"}}
            for service in resources.SERVICES}}
        self.info = {"ID": "daemon-test", "DockerRootDir": "/docker"}
        self.config["services"]["minio-init"] = {"image": resources.MC_REFERENCE, "environment": {}}
        self.config["services"]["minio"].update(entrypoint=["minio"], command=MINIO_COMMAND)

    def runner(self, argv, **kwargs):
        from types import SimpleNamespace
        self.assertEqual(kwargs["timeout"], 7)
        self.assertNotIn("shell", kwargs)
        self.calls.append(argv)
        if argv[:2] == ["docker", "info"]:
            value = self.json.dumps(self.info)
        elif argv[:3] == ["docker", "context", "show"]:
            value = "owned-context\n"
        elif argv[:2] == ["docker", "compose"] and argv[-3:] == ["config", "--format", "json"]:
            value = self.json.dumps(self.config)
        elif argv[:3] == ["docker", "image", "inspect"]:
            value = self.json.dumps(self.image)
        elif argv[:2] == ["docker", "compose"] and "ps" in argv:
            value = ("a" if argv[-1] == "minio" else "b") * 64
        elif argv[:2] == ["docker", "inspect"]:
            name = "minio" if argv[2] == "a" * 64 else "spark-worker"
            value = self.json.dumps({"Config": {"Labels": {"com.docker.compose.project": self.cfg.project,
                "com.docker.compose.project.working_dir": getattr(self, "working_dir", "/unchecked"),
                "com.docker.compose.service": name}, "Entrypoint": ["minio"], "Cmd": MINIO_COMMAND},
                "State": {"Running": True}, "Image": self.image, "Mounts": []})
        elif argv[:2] == ["docker", "exec"] and argv[3] == "python3":
            value = self.json.dumps(runtime_record())
        else:
            self.fail("unexpected Docker command: " + repr(argv))
        return SimpleNamespace(returncode=0, stdout=value, stderr="")

    def test_identity_is_independently_observed_bounded_and_redacted(self):
        first = resources.observe_identity(self.cfg, self.runner)
        self.assertEqual(set(first), {"project", "daemon_id", "context", "config_sha256",
                                     "images", "mounts_sha256", "resource_contract", "spark_runtime_sha256",
                                     "mc_image_id", "minio_container_id"})
        self.assertEqual(set(first["images"]), set(resources.SERVICES))
        self.assertNotIn("private", repr(first))
        self.assertEqual(first["daemon_id"], "daemon-test")
        for service in self.config["services"].values():
            service["environment"]["PASSWORD"] = "rotated-private"
        self.assertEqual(resources.observe_identity(self.cfg, self.runner), first)
        self.config["services"]["spark-batch"]["mem_limit"] = 12345
        changed = resources.observe_identity(self.cfg, self.runner)
        self.assertNotEqual(first["config_sha256"], changed["config_sha256"])
        self.assertEqual(first["mounts_sha256"], changed["mounts_sha256"])

    def test_daemon_project_missing_service_image_and_timeout_fail_closed(self):
        import subprocess
        from types import SimpleNamespace
        mutations = [
            lambda: self.info.update(ID=""),
            lambda: self.config.update(name="foreign-itest"),
            lambda: self.config["services"].pop("spark-batch"),
            lambda: setattr(self, "image", "not-content-addressed"),
        ]
        for change in mutations:
            self.setUp()
            change()
            with self.assertRaises(resources.ResourceError):
                resources.observe_identity(self.cfg, self.runner)
        def timeout(*args, **kwargs):
            raise subprocess.TimeoutExpired("docker", 7)
        with self.assertRaises(resources.ResourceError):
            resources.observe_identity(self.cfg, timeout)
        with self.assertRaises(resources.ResourceError):
            resources.observe_identity(self.cfg, lambda *a, **k: SimpleNamespace(
                returncode=1, stdout="", stderr="secret diagnostic"))


class SharedProjectOwnershipTests(unittest.TestCase):
    """Every checkout defaults to the project name citibike: the name alone proves nothing."""
    def check(self, project, service, directory, repo="/owned"):
        from types import SimpleNamespace
        labels = {"com.docker.compose.project": project, "com.docker.compose.service": service}
        if directory is not None:
            labels["com.docker.compose.project.working_dir"] = directory
        return resources.owned_labels(SimpleNamespace(project=project, repo=repo), service, labels)

    def test_shared_code_containers_must_come_from_the_attested_checkout(self):
        for service in ("spark-worker", "airflow-scheduler"):
            self.assertTrue(self.check("citibike", service, "/owned"))
            self.assertTrue(self.check("citibike", service, "/owned", repo="/owned/"))
            for directory in ("/other", "/owned/nested", "", None):
                with self.subTest(service=service, directory=directory):
                    self.assertFalse(self.check("citibike", service, directory))

    def test_minio_and_itest_projects_are_not_bound_to_a_checkout(self):
        # Compose keeps a container without repository mounts when the checkout changes.
        self.assertTrue(self.check("citibike", "minio", "/other"))
        self.assertTrue(self.check("owned-itest", "spark-worker", "/other"))

    def test_project_and_service_labels_must_match_exactly(self):
        from types import SimpleNamespace
        cfg = SimpleNamespace(project="citibike", repo="/owned")
        for project, service in (("citibike-itest", "minio"), ("citibike", "trino"), (None, "minio")):
            self.assertFalse(resources.owned_labels(cfg, "minio", {
                "com.docker.compose.project": project, "com.docker.compose.service": service}))

    def test_worker_from_another_checkout_blocks_identity_used_by_admission(self):
        case = DockerIdentityTests("runner")
        case.setUp()
        case.cfg.project = case.config["name"] = "citibike"
        case.working_dir = "/owned"
        self.assertEqual(resources.observe_identity(case.cfg, case.runner)["project"], "citibike")
        case.working_dir = "/other"
        with self.assertRaisesRegex(resources.ResourceError, "ownership"):
            resources.observe_identity(case.cfg, case.runner)


class CollectorOwnershipTests(unittest.TestCase):
    def setUp(self):
        import json
        from types import SimpleNamespace
        target = PATH.parents[1] / "tools" / "air02_resource_check.py"
        spec = importlib.util.spec_from_file_location("collector_test", target)
        self.collector = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.collector)
        self.json = json
        self.cfg = SimpleNamespace(project="owned-itest", repo="/owned", compose_files=(), docker_timeout=7)
        self.data = {"Config": {"Labels": {"com.docker.compose.project": "owned-itest",
                                           "com.docker.compose.service": "minio"}, "User": "1000"},
                     "Image": "sha256:" + "a" * 64, "State": {"Running": True},
                     "HostConfig": {"ReadonlyRootfs": False},
                     "Mounts": [{"Destination": "/data", "Source": "/actual", "RW": True}]}

    def runner(self, argv, **kwargs):
        from types import SimpleNamespace
        if "ps" in argv:
            value = "a" * 64
        elif argv[:2] == ["docker", "inspect"]:
            value = self.json.dumps(self.data)
        else:
            self.fail("unexpected/mutating command " + repr(argv))
        return SimpleNamespace(returncode=0, stdout=value, stderr="")

    def probe(self):
        return self.collector._running_container(
            self.cfg, "minio", self.runner, "sha256:" + "a" * 64,
            "1000", "/data", "/actual")

    def test_permission_witness_requires_owned_running_image_user_and_exact_mount(self):
        self.assertEqual(self.probe(), "a" * 64)
        mutations = [
            lambda: self.data["Config"]["Labels"].update({"com.docker.compose.project": "shared"}),
            lambda: self.data["Config"]["Labels"].update({"com.docker.compose.service": "spark-worker"}),
            lambda: self.data["State"].update(Running=False),
            lambda: self.data.update(Image="sha256:" + "b" * 64),
            lambda: self.data["Config"].update(User="0:0"),
            lambda: self.data["Mounts"][0].update(Source="/foreign"),
            lambda: self.data["Mounts"][0].update(RW=False),
        ]
        for mutate in mutations:
            self.setUp()
            mutate()
            with self.assertRaises(self.collector.R.ResourceError):
                self.probe()

    def test_scheduler_from_another_checkout_is_refused_on_the_shared_project(self):
        self.cfg.project = "citibike"
        labels = self.data["Config"]["Labels"]
        labels.update({"com.docker.compose.project": "citibike",
                       "com.docker.compose.service": "airflow-scheduler",
                       "com.docker.compose.project.working_dir": "/owned"})
        self.assertEqual(self.collector._running_container(
            self.cfg, "airflow-scheduler", self.runner), "a" * 64)
        labels["com.docker.compose.project.working_dir"] = "/other"
        with self.assertRaisesRegex(self.collector.R.ResourceError, "ownership"):
            self.collector._running_container(self.cfg, "airflow-scheduler", self.runner)

    def test_only_the_default_project_and_itest_projects_reach_docker(self):
        class Reached(Exception):
            pass
        def docker(*args, **kwargs):
            raise Reached
        def collect(project):
            self.collector.collect({"inventory_version": 1, "config": {
                "project": project, "repo": "/owned", "compose_files": ["docker-compose.yml"]}}, docker)
        for project in ("citibike", "citibike-air02-itest", "owned-itest"):
            with self.subTest(project=project), self.assertRaises(Reached):
                collect(project)
        for project in ("", None, "citibike-dev", "citibike2", "my-citibike", "Citibike", "citibike\n",
                        " citibike", "citibike -p x", "-itest", "Owned-itest", "itest", "other"):
            with self.subTest(project=project), self.assertRaisesRegex(
                    self.collector.R.ResourceError, "collector is restricted"):
                collect(project)

    def test_unobservable_desktop_root_and_foreign_service_are_not_ready(self):
        info = {"DockerRootDir": "/nonexistent/desktop-vm-root"}
        with self.assertRaises((OSError, self.collector.R.ResourceError)):
            self.collector._binding_path(self.cfg, {}, info, {"kind": "docker_root"})
        with self.assertRaises(self.collector.R.ResourceError):
            self.collector._binding_path(self.cfg, {"services": {}}, info,
                                         {"kind": "container_layer", "service": "foreign", "target": "/tmp"})



    def test_collection_observes_local_capacity_and_requires_fresh_quota_evidence(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            minio = root / "minio"
            logs = root / "logs"
            minio.mkdir()
            logs.mkdir()
            proof_path = root / "quota.json"
            proof = {"observed_at": "2026-12-20T00:00:00Z", "origin": "owned quota admin observation",
                     "daemon_id": "daemon-test", "domain_id": "shared",
                     "backing_id": "dev:" + str(root.stat().st_dev),
                     "quota_unlimited": True, "quota_free_bytes": None}
            resources.write_report(proof_path, proof)
            config = {"name": self.cfg.project, "services": {
                name: {"image": "owned:" + name, "user": "0:0", "volumes": []}
                for name in resources.SERVICES},
                "volumes": {"data": {"name": "owned-itest_data"},
                            "logs": {"name": "owned-itest_logs"}}}
            config["services"]["minio-init"] = {"image": resources.MC_REFERENCE}
            config["services"]["minio"].update(entrypoint=["minio"], command=MINIO_COMMAND)
            config["networks"] = {"citibike": {"name": "owned-itest_citibike"}}
            config["services"]["minio"]["volumes"] = [
                {"type": "volume", "source": "data", "target": "/data"}]
            config["services"]["airflow-scheduler"]["volumes"] = [
                {"type": "volume", "source": "logs", "target": "/logs"}]
            inventory = {"inventory_version": 1,
                         "config": {"project": "owned-itest", "repo": "/owned",
                                    "compose_files": ["compose.yml"], "docker_timeout": 7},
                         "month": "2026-03", "dataset_months": ["2026-03"],
                         "mappings": {realm: "shared" for realm in resources.REALMS},
                         "bindings": {
                             "docker": {"kind": "docker_root"},
                             "minio": {"kind": "volume", "service": "minio", "target": "/data"},
                             "spark_driver": {"kind": "container_layer", "service": "spark-batch", "target": "/tmp"},
                             "spark_worker": {"kind": "container_layer", "service": "spark-worker", "target": "/tmp"},
                             "launcher_log": {"kind": "volume", "service": "airflow-scheduler", "target": "/logs"}},
                         "domains": {"shared": {"reserve_bytes": 0, "reserve_inodes": 0,
                                                "quota_proof": str(proof_path)}},
                         "stage_demands": {"spark_bronze": {"shared": {"bytes": 1, "inodes": 1}}}}
            ids = {"minio": "a" * 64, "spark-worker": "b" * 64, "airflow-scheduler": "c" * 64}
            seen = []
            def runner(argv, **kwargs):
                seen.append(argv)
                if argv[:2] == ["docker", "info"]:
                    value = self.json.dumps({"ID": "daemon-test", "DockerRootDir": str(root),
                                             "Name": __import__("socket").gethostname()})
                elif argv[:3] == ["docker", "context", "show"]:
                    value = "owned-context\n"
                elif argv[:3] == ["docker", "context", "inspect"]:
                    value = self.json.dumps("unix:///var/run/docker.sock")
                elif argv[:2] == ["docker", "compose"] and "config" in argv:
                    value = self.json.dumps(config)
                elif argv[:3] == ["docker", "image", "inspect"]:
                    value = self.json.dumps("sha256:" + "a" * 64)
                elif argv[:3] == ["docker", "volume", "inspect"]:
                    path = minio if argv[3].endswith("_data") else logs
                    value = self.json.dumps({"Name": argv[3], "Driver": "local",
                                             "Options": None, "Mountpoint": str(path)})
                elif argv[:2] == ["docker", "compose"] and "ps" in argv:
                    value = ids[argv[-1]]
                elif argv[:2] == ["docker", "inspect"]:
                    service = next(name for name, cid in ids.items() if cid == argv[2])
                    mounts = []
                    if service != "spark-worker":
                        path, target = (minio, "/data") if service == "minio" else (logs, "/logs")
                        mounts = [{"Source": str(path), "Destination": target, "RW": True}]
                    value = self.json.dumps({"Image": "sha256:" + "a" * 64, "State": {"Running": True},
                        "Config": {"Labels": {"com.docker.compose.project": "owned-itest",
                                               "com.docker.compose.service": service}, "User": "0:0"},
                        "Mounts": mounts, "HostConfig": {"ReadonlyRootfs": False},
                        "NetworkSettings": {"Networks": {"owned-itest_citibike": {}}},
                        **({"Config": {"Labels": {"com.docker.compose.project": "owned-itest",
                            "com.docker.compose.service": service}, "User": "0:0",
                            "Entrypoint": ["minio"], "Cmd": MINIO_COMMAND,
                            "Env": ["MINIO_ROOT_USER=fixture-user", "MINIO_ROOT_PASSWORD=fixture-secret"]}}
                           if service == "minio" else {})})
                elif argv[:2] == ["docker", "exec"] and argv[3] == "python3":
                    value = self.json.dumps(runtime_record())
                elif argv[:3] == ["docker", "network", "inspect"]:
                    value = self.json.dumps({"Name": "owned-itest_citibike", "Labels": {
                        "com.docker.compose.project": "owned-itest"}})
                elif argv[:2] == ["docker", "run"]:
                    self.assertNotIn("fixture-secret", " ".join(argv))
                    value = self.json.dumps({"status": "success", "bucket": argv[-1].split("/")[-1]})
                elif argv[:2] == ["docker", "exec"] and argv[3:5] in (["test", "-w"], ["test", "-x"]):
                    value = ""
                else:
                    self.fail("unexpected/mutating command: " + repr(argv))
                return SimpleNamespace(returncode=0, stdout=value, stderr="")
            report = self.collector.collect(inventory, runner, now="2026-12-20T00:00:01Z")
            self.assertEqual(set(report["domains"]), {"shared"})
            self.assertEqual(report["domains"]["shared"]["backing_id"], proof["backing_id"])
            self.assertGreater(report["domains"]["shared"]["free_bytes"], 0)
            self.assertEqual(report["domains"]["shared"]["quota_evidence_sha256"], resources.digest(proof))
            expected = dict(report["identity"])
            self.assertEqual(resources.validate_report(
                report, expected, "spark_bronze", "2026-03", "2026-12-20T00:00:02Z")["verdict"], "PASS")
            proof["observed_at"] = "2026-12-19T23:00:00Z"
            resources.write_report(proof_path, proof)
            with self.assertRaisesRegex(self.collector.R.ResourceError, "stale"):
                self.collector.collect(inventory, runner, now="2026-12-20T00:00:01Z")
            self.assertTrue(seen)


class DesktopResourceTests(unittest.TestCase):
    def setUp(self):
        self.fixture = ResourceAdmissionTests()
        self.report = self.fixture.report()
        self.report["identity"]["platform"] = "docker-desktop"
        self.expected = dict(self.report["identity"])
        target = PATH.parents[1] / "tools" / "air02_resource_check.py"
        spec = importlib.util.spec_from_file_location("desktop_collector_test", target)
        self.collector = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.collector)

    def admit(self):
        return resources.validate_report(self.report, self.expected, "spark_bronze", "2026-03",
                                         "2026-12-20T00:00:01Z")

    def physical(self):
        self.report["mappings"]["physical_host"] = "windows"
        self.report["permissions"]["physical_host"] = True
        self.report["domains"]["windows"] = {
            "free_bytes": 1000, "free_inodes": 0, "reserve_bytes": 100, "reserve_inodes": 0,
            "quota_unlimited": False, "quota_free_bytes": 1000,
            "quota_observed_at": "2026-12-20T00:00:00Z",
            "capacity_origin": "System.IO.DriveInfo.AvailableFreeSpace",
            "desktop_proof_sha256": "a" * 64,
            "docker_context": "desktop-linux", "docker_endpoint": "npipe:////./pipe/dockerDesktopLinuxEngine",
            "path_ancestors_no_reparse": True,
            "path_validation_origin": "VHDX leaf and every ancestor through drive root"}
        self.report["stage_demands"]["spark_bronze"]["windows"] = {"bytes": 500, "inodes": 0}

    def proof(self):
        return {"proof_version": 1, "platform": "docker-desktop", "daemon_id": "desktop-daemon",
                "docker_context": "desktop-linux",
                "docker_endpoint": "npipe:////./pipe/dockerDesktopLinuxEngine",
                "path_ancestors_no_reparse": True,
                "path_validation_origin": "VHDX leaf and every ancestor through drive root",
                "observed_at": "2026-12-20T00:00:00Z",
                "settings_path": "C:/Users/ADMIN/AppData/Roaming/Docker/settings-store.json",
                "settings_sha256": "a" * 64, "custom_wsl_distro_dir": "D:/DockerData/DockerDesktopWSL",
                "vhdx_path": "D:/DockerData/DockerDesktopWSL/disk/docker_data.vhdx",
                "host_drive_root": "D:/", "vhdx_length_bytes": 118518448128,
                "vhdx_readonly": False, "available_bytes": 100000000,
                "capacity_origin": "System.IO.DriveInfo.AvailableFreeSpace",
                "mapping_origin": "Docker Desktop settings-store.json"}

    def test_desktop_identity_independently_requires_physical_realm(self):
        with self.assertRaises(resources.ResourceError):
            self.admit()
        # Changing the report identity cannot remove the independently observed platform.
        self.report["identity"].pop("platform")
        with self.assertRaises(resources.ResourceError):
            self.admit()
        identity_case = DockerIdentityTests()
        identity_case.setUp()
        identity_case.info["OperatingSystem"] = "Docker Desktop"
        self.assertEqual(resources.observe_identity(identity_case.cfg, identity_case.runner)["platform"],
                         "docker-desktop")

    def test_physical_limit_and_stale_quota_cannot_be_hidden_by_virtual_free_space(self):
        self.physical()
        self.assertEqual(self.admit()["verdict"], "PASS")
        mutations = [
            lambda r: r["domains"]["windows"].update(free_bytes=599, quota_free_bytes=599),
            lambda r: r["domains"]["windows"].update(quota_unlimited=True),
            lambda r: r["domains"]["windows"].update(quota_observed_at="2026-12-19T23:00:00Z"),
            lambda r: r["stage_demands"]["spark_bronze"]["windows"].update(bytes=499),
            lambda r: r["stage_demands"]["spark_bronze"]["windows"].update(inodes=1),
            lambda r: r["domains"]["shared"].update(free_inodes=0),
            lambda r: r["domains"]["windows"].pop("docker_context"),
            lambda r: r["domains"]["windows"].update(docker_endpoint="tcp://remote:2376"),
            lambda r: r["domains"]["windows"].update(path_ancestors_no_reparse=False),
        ]
        original = copy.deepcopy(self.report)
        for change in mutations:
            self.report = copy.deepcopy(original)
            change(self.report)
            with self.assertRaises(resources.ResourceError):
                self.admit()

    def test_proof_rejects_wrong_daemon_staleness_path_drive_and_unknown_origin(self):
        identity = {"daemon_id": "desktop-daemon"}
        self.collector.validate_desktop_proof(self.proof(), identity, "2026-12-20T00:00:01Z")
        changes = [
            {"daemon_id": "foreign"}, {"observed_at": "2026-12-19T23:00:00Z"},
            {"docker_context": "default"}, {"docker_context": "remote-desktop"},
            {"docker_endpoint": "tcp://remote:2376"}, {"docker_endpoint": "npipe:////./pipe/docker_engine"},
            {"docker_endpoint": None}, {"path_ancestors_no_reparse": False},
            {"path_ancestors_no_reparse": 1}, {"path_validation_origin": "leaf only"},
            {"vhdx_path": "D:/unrelated.vhdx"}, {"host_drive_root": "C:/"},
            {"vhdx_readonly": True}, {"capacity_origin": "arbitrary inventory"},
            {"available_bytes": True}, {"vhdx_length_bytes": 0},
            {"settings_path": "C:/other/settings-store.json"},
        ]
        for change in changes:
            proof = self.proof()
            proof.update(change)
            with self.subTest(change=change), self.assertRaises(self.collector.R.ResourceError):
                self.collector.validate_desktop_proof(proof, identity, "2026-12-20T00:00:01Z")

    def desktop_fixture(self):
        from types import SimpleNamespace
        self.cfg = SimpleNamespace(project="owned-itest", repo="/owned", compose_files=(), docker_timeout=7)
        self.image = "sha256:" + "a" * 64
        self.identity = {"project": "owned-itest", "daemon_id": "desktop-daemon",
                         "platform": "docker-desktop",
                         "images": {name: {"id": self.image, "reference": name}
                                    for name in resources.SERVICES}}
        self.config = {"services": {name: {"user": "0:0", "volumes": []}
                                   for name in resources.SERVICES},
                       "volumes": {"data": {"name": "owned-itest_data"},
                                   "logs": {"name": "owned-itest_logs"}}}
        self.config["services"]["minio"]["volumes"] = [
            {"type": "volume", "source": "data", "target": "/data"}]
        self.config["services"]["airflow-scheduler"]["volumes"] = [
            {"type": "volume", "source": "logs", "target": "/logs"}]
        self.config["services"]["minio-init"] = {"image": resources.MC_REFERENCE}
        self.config["services"]["minio"].update(entrypoint=["minio"], command=MINIO_COMMAND)
        self.config["networks"] = {"citibike": {"name": "owned-itest_citibike"}}
        self.identity.update(resource_contract=2, spark_runtime_sha256=resources.digest(runtime_record()),
                             mc_image_id=self.image, minio_container_id="a" * 64)
        self.inventory = {"month": "2026-03", "dataset_months": ["2026-03"],
            "mappings": {realm: "virtual" for realm in resources.REALMS},
            "bindings": {
                "docker": {"kind": "container_layer", "service": "airflow-scheduler", "target": "/tmp"},
                "spark_driver": {"kind": "container_layer", "service": "spark-batch", "target": "/tmp"},
                "spark_worker": {"kind": "container_layer", "service": "spark-worker", "target": "/tmp"},
                "minio": {"kind": "volume", "service": "minio", "target": "/data"},
                "launcher_log": {"kind": "volume", "service": "airflow-scheduler", "target": "/logs"}},
            "domains": {"virtual": {"reserve_bytes": 100, "reserve_inodes": 1},
                        "physical": {"reserve_bytes": 100, "reserve_inodes": 0}},
            "stage_demands": {"spark_bronze": {"virtual": {"bytes": 500, "inodes": 1},
                                             "physical": {"bytes": 500, "inodes": 0}}}}
        self.inventory["mappings"]["physical_host"] = "physical"
        self.ids = {"minio": "a" * 64, "spark-worker": "b" * 64, "airflow-scheduler": "c" * 64}
        self.fault = None
        self.commands = []

    def desktop_runner(self, argv, **kwargs):
        import json
        from types import SimpleNamespace
        self.commands.append(argv)
        if argv[:2] == ["docker", "compose"] and "ps" in argv:
            value = self.ids[argv[-1]]
        elif argv[:2] == ["docker", "inspect"]:
            name = next(name for name, cid in self.ids.items() if cid == argv[2])
            mounts = []
            if name != "spark-worker":
                volume = "owned-itest_data" if name == "minio" else "owned-itest_logs"
                target = "/data" if name == "minio" else "/logs"
                mounts = [{"Type": "volume", "Name": volume, "Destination": target,
                           "Source": "/var/lib/docker/volumes/" + volume + "/_data", "RW": True}]
            data = {"Config": {"User": "0:0", "Labels": {
                "com.docker.compose.project": "owned-itest", "com.docker.compose.service": name}},
                "State": {"Running": True}, "Image": self.image, "Mounts": mounts,
                "HostConfig": {"ReadonlyRootfs": False}, "GraphDriver": {"Name": "overlayfs"}}
            if name == "minio":
                data["Config"].update(Entrypoint=["minio"], Cmd=MINIO_COMMAND,
                    Env=["MINIO_ROOT_USER=fixture-user", "MINIO_ROOT_PASSWORD=fixture-secret"])
                data["NetworkSettings"] = {"Networks": {"owned-itest_citibike": {}}}
            if name == "minio" and "user" not in self.config["services"][name]:
                data["Config"]["User"] = "1001" if self.fault != "image-user-mismatch" else "0:0"
            if self.fault in ("containerd", "unknown-driver", "conflicting-driver"):
                data["Driver"] = "overlayfs" if self.fault != "unknown-driver" else "unknown"
                data["GraphDriver"] = None if self.fault != "conflicting-driver" else {"Name": "unknown"}
            if self.cfg.project == "citibike":
                data["Config"]["Labels"].update({
                    "com.docker.compose.project": "citibike",
                    "com.docker.compose.project.working_dir":
                        "/other" if self.fault == "checkout:" + name else "/owned"})
            if self.fault == "foreign":
                data["Config"]["Labels"]["com.docker.compose.project"] = "foreign"
            if self.fault == "bind" and name == "minio":
                data["Mounts"][0]["Type"] = "bind"
            value = json.dumps(data)
        elif argv[:3] == ["docker", "image", "inspect"]:
            value = json.dumps("1001")
        elif argv[:3] == ["docker", "volume", "inspect"]:
            value = json.dumps({"Name": argv[3], "Driver": "local", "Options": None,
                                "Mountpoint": "/var/lib/docker/volumes/" + argv[3] + "/_data"})
        elif argv[:2] == ["docker", "exec"] and argv[3] == "python3":
            runtime = runtime_record()
            if self.fault == "runtime-config":
                runtime["config_sha256"] = "f" * 64
            if self.fault == "runtime-work":
                runtime["environment"]["SPARK_WORKER_DIR"] = "/other"
            value = json.dumps(runtime)
        elif argv[:3] == ["docker", "network", "inspect"]:
            value = json.dumps({"Name": "owned-itest_citibike", "Labels": {
                "com.docker.compose.project": self.cfg.project}})
        elif argv[:2] == ["docker", "run"]:
            self.assertNotIn("fixture-secret", " ".join(argv))
            quota = {"status": "success", "bucket": argv[-1].split("/")[-1]}
            if self.fault == "limited-quota":
                quota.update(quota=1048576, type="hard")
            value = json.dumps(quota)
        elif argv[:2] == ["docker", "exec"] and argv[3] == "df":
            available = 800 if argv[-1] == "/data" else 1000
            if argv[4] == "-Pi":
                available = 80 if argv[-1] == "/data" else 100
            value = "Filesystem Blocks Used Available Use% Mounted\noverlay 2000 100 " + str(available) + " 5% /\n"
        elif argv[:2] == ["docker", "exec"] and argv[3:5] in (["test", "-w"], ["test", "-x"]):
            value = ""
        else:
            self.fail("unexpected/mutating Docker command " + repr(argv))
        return SimpleNamespace(returncode=0, stdout=value, stderr="")

    def collect_desktop(self):
        from unittest import mock
        with mock.patch.object(self.collector.R, "observe_identity", return_value=self.identity):
            return self.collector._collect_desktop(
                self.inventory, self.cfg, self.identity, self.config, self.proof(),
                resources.utc_now("2026-12-20T00:00:01Z"), self.desktop_runner)

    def test_actual_collection_rejects_quota_limit_and_runtime_drift(self):
        self.desktop_fixture()
        for fault in ("limited-quota", "runtime-config", "runtime-work"):
            self.fault = fault
            with self.subTest(fault=fault), self.assertRaises(self.collector.R.ResourceError):
                self.collect_desktop()
        self.fault = None
        self.config["services"]["spark-worker"]["environment"] = {"SPARK_LOCAL_DIRS": "/other"}
        with self.assertRaises(self.collector.R.ResourceError):
            self.collect_desktop()

    def test_compose_short_work_and_properties_overrides_are_rejected(self):
        self.desktop_fixture()
        for option in ("-d", "-d=/other", "--work-dir", "--work-dir=/other",
                       "--properties-file", "--properties-file=/other.conf"):
            self.config["services"]["spark-worker"]["command"] = [
                "org.apache.spark.deploy.worker.Worker", option, "/other"]
            with self.subTest(option=option), self.assertRaises(self.collector.R.ResourceError):
                self.collect_desktop()

    def test_final_admission_requires_actual_quota_and_runtime_proofs(self):
        self.desktop_fixture()
        report = self.collect_desktop()
        resources.validate_report(report, self.identity, "spark_bronze", "2026-03", "2026-12-20T00:00:02Z")
        self.assertNotIn("fixture-secret", repr(report))
        for change in (lambda v: v.pop("minio_quota"),
                       lambda v: v["minio_quota"]["buckets"]["raw"].update(quota=10, type="hard"),
                       lambda v: v["minio_quota"].update(observed_at="2026-12-19T23:00:00Z"),
                       lambda v: v["spark_runtime"].update(config_sha256="f" * 64)):
            changed = copy.deepcopy(report)
            change(changed)
            with self.assertRaises(resources.ResourceError):
                resources.validate_report(changed, self.identity, "spark_bronze", "2026-03", "2026-12-20T00:00:02Z")

    def test_image_default_user_is_verified_when_compose_does_not_override(self):
        self.desktop_fixture()
        self.config["services"]["minio"].pop("user")
        self.assertTrue(self.collect_desktop()["permissions"]["minio"])
        self.fault = "image-user-mismatch"
        with self.assertRaises(self.collector.R.ResourceError):
            self.collect_desktop()

    def test_containerd_observed_driver_without_legacy_graphdriver(self):
        self.desktop_fixture()
        self.fault = "containerd"
        report = self.collect_desktop()
        self.assertEqual(report["domains"]["virtual"]["free_bytes"], 800 * 1024)
        for fault in ("unknown-driver", "conflicting-driver"):
            self.fault = fault
            with self.assertRaises(self.collector.R.ResourceError):
                self.collect_desktop()

    def test_desktop_virtual_probes_take_minimum_once_plus_physical_growth_budget(self):
        self.desktop_fixture()
        report = self.collect_desktop()
        self.assertEqual(report["domains"]["virtual"]["free_bytes"], 800 * 1024)
        self.assertEqual(report["domains"]["virtual"]["free_inodes"], 80)
        self.assertEqual(report["domains"]["physical"]["free_bytes"], self.proof()["available_bytes"])
        self.assertFalse(report["domains"]["physical"]["quota_unlimited"])
        self.assertEqual(set(report["domains"]), {"virtual", "physical"})
        self.assertEqual(len(report["evidence"]["observations"]), 6)
        self.assertTrue(self.commands)

    def test_desktop_shared_project_needs_code_containers_from_the_attested_checkout(self):
        self.desktop_fixture()
        self.cfg.project = self.identity["project"] = "citibike"
        report = self.collect_desktop()
        self.assertEqual(report["identity"]["project"], "citibike")
        self.fault = "checkout:minio"
        self.assertEqual(self.collect_desktop()["minio_quota"]["project"], "citibike")
        for service in ("spark-worker", "airflow-scheduler"):
            self.fault = "checkout:" + service
            with self.subTest(service=service), self.assertRaisesRegex(
                    self.collector.R.ResourceError, "ownership"):
                self.collect_desktop()

    def test_desktop_foreign_container_external_mount_and_driver_bind_fail_closed(self):
        self.desktop_fixture()
        for fault in ("foreign", "bind"):
            self.fault = fault
            with self.assertRaises(self.collector.R.ResourceError):
                self.collect_desktop()
        self.fault = None
        self.inventory["bindings"]["docker"]["target"] = "/"
        with self.assertRaises(self.collector.R.ResourceError):
            self.collect_desktop()
        self.inventory["bindings"]["docker"]["target"] = "/tmp"
        self.inventory["bindings"]["docker"]["service"] = "spark-worker"
        with self.assertRaises(self.collector.R.ResourceError):
            self.collect_desktop()
        self.inventory["bindings"]["docker"]["service"] = "airflow-scheduler"
        self.config["services"]["spark-batch"]["volumes"] = [
            {"type": "bind", "source": "/unrelated", "target": "/tmp"}]
        with self.assertRaises(self.collector.R.ResourceError):
            self.collect_desktop()




class WorkerJvmSelectionTests(unittest.TestCase):
    def run_probe(self, processes):
        import contextlib
        import io
        from unittest import mock
        real_path = type(pathlib.Path("/tmp"))
        class Field:
            def __init__(self, process, field):
                self.process, self.field = process, field
            def read_bytes(self):
                return self.process[self.field].encode("utf-8")
            def resolve(self, strict=False):
                return real_path(self.process[self.field])
        class Process:
            def __init__(self, number, values):
                self.name, self.values = str(number), values
            def __truediv__(self, field):
                return Field(self.values, field)
        class Proc:
            def iterdir(self):
                return iter(Process(number, values) for number, values in enumerate(processes, 1))
        with tempfile.TemporaryDirectory() as directory:
            config = real_path(directory) / "conf"
            work = real_path(directory) / "work"
            config.mkdir()
            work.mkdir()
            accepted = real_path(__file__).parents[2] / "infra/spark/spark-defaults.conf"
            (config / "spark-defaults.conf").write_bytes(accepted.read_bytes())
            def paths(value):
                if value == "/proc":
                    return Proc()
                if value == "/opt/spark/conf":
                    return config
                if value == "/opt/spark/work":
                    return work
                return real_path(value)
            output = io.StringIO()
            with mock.patch.object(pathlib, "Path", side_effect=paths):
                with contextlib.redirect_stdout(output):
                    exec(compile(resources.SPARK_RUNTIME_SCRIPT, "<actual-worker-observer>", "exec"), {})
            return resources.parse_json(output.getvalue())

    def process(self, executable, environment="SPARK_HOME=/opt/spark"):
        return {"exe": executable,
                "cmdline": "\0".join([executable, "org.apache.spark.deploy.worker.Worker", "--cores", "1", ""]),
                "environ": environment + "\0"}

    def test_tini_and_shell_wrappers_are_excluded_from_actual_worker_script(self):
        proof = self.run_probe([
            self.process("/usr/bin/tini", "SPARK_WORKER_DIR=/wrapper-only"),
            self.process("/bin/bash", "SPARK_WORKER_DIR=/wrapper-only"),
            self.process("/usr/lib/jvm/default/bin/java")])
        self.assertEqual(proof["environment"], {"SPARK_HOME": "/opt/spark"})

    def test_actual_worker_short_work_and_properties_overrides_are_flagged(self):
        for option in ("-d", "-d=/other", "--work-dir", "--work-dir=/other",
                       "--properties-file", "--properties-file=/other.conf"):
            process = self.process("/usr/lib/jvm/default/bin/java")
            process["cmdline"] += option + "\0/other\0"
            with self.subTest(option=option):
                self.assertTrue(self.run_probe([process])["argv_override"])

    def test_wrapper_without_actual_java_worker_is_unknown(self):
        with self.assertRaisesRegex(ValueError, "effective worker process unknown"):
            self.run_probe([self.process("/usr/bin/tini")])

    def test_multiple_actual_worker_jvms_remain_ambiguous(self):
        with self.assertRaisesRegex(ValueError, "effective worker process unknown"):
            self.run_probe([self.process("/usr/lib/jvm/default/bin/java"),
                            self.process("/usr/lib/jvm/other/bin/java")])


class DefaultResourceGuards(unittest.TestCase):
    def test_quota_requires_exact_disabled_success_for_all_fixed_buckets(self):
        values = {bucket: {"status": "success", "bucket": bucket}
                  for bucket in ("raw", "warehouse", "quarantine", "checkpoints")}
        resources.require_disabled_quotas(values)
        for replacement in ({"status": "success", "bucket": "raw", "quota": 1048576, "type": "hard"},
                            {"status": "error", "bucket": "raw"}, {},
                            {"status": "success", "bucket": "foreign"}):
            changed = copy.deepcopy(values)
            changed["raw"] = replacement
            with self.assertRaises(resources.ResourceError):
                resources.require_disabled_quotas(changed)
        values.pop("checkpoints")
        with self.assertRaises(resources.ResourceError):
            resources.require_disabled_quotas(values)

    def test_runtime_config_and_path_overrides_fail_closed(self):
        good = {"config_sha256": resources.SPARK_DEFAULTS_SHA256,
                "spark_env_present": False, "environment": {},
                "paths": {"/tmp": {"writable": True, "searchable": True, "device": 1},
                          "/opt/spark/work": {"writable": True, "searchable": True, "device": 1}}}
        resources.validate_spark_runtime(good)
        for change in (lambda v: v.update(config_sha256="f" * 64),
                       lambda v: v.update(spark_env_present=True),
                       lambda v: v["environment"].update(SPARK_LOCAL_DIRS="/other"),
                       lambda v: v["environment"].update(SPARK_WORKER_DIR="/other"),
                       lambda v: v["paths"]["/opt/spark/work"].update(device=2),
                       lambda v: v["paths"]["/opt/spark/work"].update(writable=False)):
            value = copy.deepcopy(good)
            change(value)
            with self.assertRaises(resources.ResourceError):
                resources.validate_spark_runtime(value)


class GoldCollectorWorkflowTests(unittest.TestCase):
    """Public collect() plus real dispatch validation, with isolated host observations.

    Missing Gold scope propagation in either collector branch must fail the valid
    inventory test. The collector's declared scope must never replace the live
    Silver union independently read by the final launcher callback.
    """
    NOW = "2026-12-20T00:00:01Z"

    def setUp(self):
        fixture = CollectorOwnershipTests()
        fixture.setUp()
        self.collector = fixture.collector
        self.resource_error = self.collector.R.ResourceError

    def _native(self, change):
        import json
        import socket
        from types import SimpleNamespace
        from unittest.mock import patch
        R = self.collector.R
        runtime = runtime_record()
        image = "sha256:" + "a" * 64
        identity = {
            "project": "owned-itest", "daemon_id": "native-daemon", "context": "default",
            "resource_contract": 2, "images": {"minio": {"id": image}},
            "spark_runtime_sha256": R.digest(runtime), "minio_container_id": "a" * 64,
            "mc_image_id": image,
        }
        quotas = dict(
            daemon_id="native-daemon", project="owned-itest", container_id="a" * 64,
            mc_image_id=image, server_image_id=image, observed_at=self.NOW,
            tenant_applicability="fixed-standalone-no-external-manager",
            buckets={bucket: {"status": "success", "bucket": bucket} for bucket in R.BUCKETS})
        with tempfile.TemporaryDirectory() as directory:
            backing = pathlib.Path(directory)
            quota_path = backing / "quota.json"
            R.write_report(quota_path, {
                "observed_at": self.NOW, "origin": "isolated test quota observation",
                "daemon_id": "native-daemon", "domain_id": "shared",
                "backing_id": "dev:" + str(backing.stat().st_dev),
                "quota_unlimited": True, "quota_free_bytes": None,
            })
            inventory = {
                "inventory_version": 1,
                "config": {"project": "owned-itest", "repo": "/owned",
                           "compose_files": ["compose.yml"]},
                "month": "2026-03", "dataset_months": ["2026-03", "2026-10"],
                "mappings": {realm: "shared" for realm in R.REALMS},
                "bindings": {realm: {"kind": "docker_root" if realm == "docker" else "container_layer"}
                             for realm in R.REALMS},
                "domains": {"shared": {"quota_proof": str(quota_path),
                                       "reserve_bytes": 100, "reserve_inodes": 10}},
                "stage_demands": {
                    "spark_silver": {"shared": {"bytes": 500, "inodes": 1}},
                    "dbt_gold_and_quality": {"shared": {"bytes": 500, "inodes": 1}},
                },
            }
            change(inventory)
            capacity = SimpleNamespace(f_bavail=1_000_000, f_frsize=1, f_files=1000, f_favail=1000)
            # Only hardware/Docker observations are mocked. Report assembly,
            # proof freshness, per-stage validation and publication remain real.
            with patch.object(R, "observe_identity", return_value=identity), \
                 patch.object(R, "docker_observations", return_value=(
                     {"ID": "native-daemon", "Name": socket.gethostname()}, "default", {})), \
                 patch.object(R, "_run", return_value=json.dumps("unix:///var/run/docker.sock")), \
                 patch.object(self.collector, "_binding_path", return_value=(backing, None, None)), \
                 patch.object(self.collector, "_permission", return_value={"origin": "isolated observation"}), \
                 patch.object(self.collector.os, "statvfs", return_value=capacity), \
                 patch.object(self.collector, "collect_spark_runtime", return_value=runtime), \
                 patch.object(self.collector, "collect_minio_quota", return_value=quotas):
                return self.collector.collect(inventory, now=self.NOW)

    def _desktop(self, change):
        from unittest.mock import patch
        fixture = DesktopResourceTests()
        fixture.setUp()
        fixture.collector = self.collector
        fixture.desktop_fixture()
        fixture.identity["context"] = "desktop-linux"
        inventory = fixture.inventory
        inventory.update(inventory_version=1, config={
            "project": "owned-itest", "repo": "/owned", "compose_files": ["compose.yml"],
            "docker_timeout": 7})
        inventory["dataset_months"] = ["2026-03", "2026-10"]
        inventory["stage_demands"] = {
            stage: {"virtual": {"bytes": 500, "inodes": 1}, "physical": {"bytes": 500, "inodes": 0}}
            for stage in ("spark_silver", "dbt_gold_and_quality")}
        change(inventory)
        R = self.collector.R
        with patch.object(R, "observe_identity", return_value=fixture.identity), \
             patch.object(R, "docker_observations", return_value=(
                 {"ID": "desktop-daemon", "DockerRootDir": "/var/lib/docker"},
                 "desktop-linux", fixture.config)):
            # Real Desktop proof, runtime/quota and ownership validation execute
            # against the existing structured Docker observation fixture.
            return self.collector.collect(inventory, fixture.desktop_runner,
                                          now=self.NOW, desktop_proof=fixture.proof())

    def _collect(self, platform, change=lambda inventory: None):
        return {"linux": self._native, "desktop": self._desktop}[platform](change)

    def _admit_gold(self, report):
        import importlib.util
        from types import SimpleNamespace
        from unittest.mock import patch
        spec = importlib.util.spec_from_file_location("gold_collect_launch", PATH.parent / "air02_launch.py")
        launch = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(launch)
        spec = importlib.util.spec_from_file_location("gold_collect_contracts", PATH.parent / "air02_contracts.py")
        contracts = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(contracts)
        R = self.collector.R
        def query(sql, deadline):
            self.assertEqual(sql, "SELECT DISTINCT source_month FROM iceberg.silver.trips")
            return [["2026-03"], ["2026-10"]], []
        trino = SimpleNamespace(TrinoClient=lambda *args: SimpleNamespace(query=query))
        support = {"air02_contracts": contracts, "air02_resources": R, "air02_trino": trino}
        cfg = SimpleNamespace(log_dir="/owned/logs", lock_path="/owned/logs/launch.lock", docker_timeout=7)
        ctx = SimpleNamespace(dag_id="citibike_batch_pipeline", run_id="manual__gold_collector",
                              task_id="dbt_gold_and_quality")
        env = {"AIR02_RESOURCE_REQUIRED": "1", "AIR02_MONTH": "2026-03",
               "AIR02_EXECUTION_ID": "12345678-1234-4234-8234-123456789abc",
               "AIR02_RESOURCE_REPORT": "/owned/attestation.json"}
        observed = R.utc_now(self.NOW)
        with patch.object(R, "observe_identity", side_effect=lambda cfg: copy.deepcopy(report["identity"])), \
             patch.object(R, "read_report", return_value=report), \
             patch.object(R, "utc_now", return_value=observed):
            callback, transport = launch.resource_admission(cfg, ctx, env, None, support.__getitem__)
            callback()
            callback.dispatch_guard()
        return transport["proof"]

    def test_silver_and_gold_inventory_publishes_and_dispatches_on_both_platforms(self):
        for platform in ("linux", "desktop"):
            with self.subTest(platform=platform):
                try:
                    report = self._collect(platform)
                except self.resource_error as exc:
                    self.fail("valid Silver+Gold inventory refused on " + platform + ": " + str(exc))
                self.assertEqual(report["dataset_months"], ["2026-03", "2026-10"])
                self.assertEqual(set(report["stage_demands"]), {"spark_silver", "dbt_gold_and_quality"})
                with tempfile.TemporaryDirectory() as directory:
                    target = pathlib.Path(directory) / "attestation.json"
                    self.collector.R.write_report(target, report)
                    self.assertEqual(self.collector.R.read_report(target), report)
                proof = self._admit_gold(report)
                self.assertEqual(proof["verdict"], "PASS")
                self.assertEqual(proof["stage"], "dbt_gold_and_quality")

    def test_missing_gold_stage_remains_refused_at_dispatch(self):
        for platform in ("linux", "desktop"):
            with self.subTest(platform=platform):
                report = self._collect(platform, lambda v: v["stage_demands"].pop("dbt_gold_and_quality"))
                with self.assertRaisesRegex(self.resource_error, "missing planned stage peak budget"):
                    self._admit_gold(report)

    def test_incomplete_gold_backing_budget_remains_refused(self):
        for platform in ("linux", "desktop"):
            with self.subTest(platform=platform), self.assertRaisesRegex(
                    self.resource_error, "stage peak must cover each backing domain"):
                self._collect(platform, lambda v: v["stage_demands"]["dbt_gold_and_quality"].pop(v["mappings"]["docker"]))

    def test_insufficient_gold_capacity_remains_refused(self):
        for platform in ("linux", "desktop"):
            def excessive(v):
                for demand in v["stage_demands"]["dbt_gold_and_quality"].values():
                    demand["bytes"] = 2 ** 60
            with self.subTest(platform=platform), self.assertRaisesRegex(self.resource_error, "capacity"):
                self._collect(platform, excessive)

    def test_out_of_scope_dataset_remains_refused(self):
        for platform in ("linux", "desktop"):
            with self.subTest(platform=platform), self.assertRaisesRegex(self.resource_error, "month domain"):
                self._collect(platform, lambda v: v["dataset_months"].append("2027-01"))

    def test_live_silver_union_cannot_be_replaced_by_declared_scope(self):
        for platform in ("linux", "desktop"):
            with self.subTest(platform=platform):
                report = self._collect(platform, lambda v: v.update(dataset_months=["2026-03"]))
                with self.assertRaisesRegex(self.resource_error, "omits existing input months"):
                    self._admit_gold(report)

    def test_desktop_physical_capacity_cannot_be_hidden_by_virtual_budget(self):
        def excessive(v):
            v["stage_demands"]["dbt_gold_and_quality"]["physical"]["bytes"] = 2 ** 60
        with self.assertRaisesRegex(self.resource_error, "capacity"):
            self._collect("desktop", excessive)


if __name__ == "__main__": unittest.main()


class ReportPublicationPermissions(unittest.TestCase):
    def test_metadata_report_readable_by_scheduler_uid_without_write_access(self):
        import stat
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            target = pathlib.Path(directory) / 'attestation.json'
            resources.write_report(target, {'report_version': 1})
            self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o644)
