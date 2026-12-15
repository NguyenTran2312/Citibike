"""AIR-01: unit tests for the Airflow job launcher (infra/airflow/launcher/citibike_job.py).

No Docker: argument validation, Compose argv, job identity, output contracts, the Silver
publication gate and the single-writer preflight decisions. The Docker behavior itself
(exit codes, timeout, cancellation, orphans) is tested by tests/integration/air01_launcher_e2e.sh.
"""
import importlib.util
import json
import os
import re
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_spec = importlib.util.spec_from_file_location(
    "citibike_job", os.path.join(ROOT, "infra", "airflow", "launcher", "citibike_job.py"))
job = importlib.util.module_from_spec(_spec)
sys.modules["citibike_job"] = job  # dataclasses look the module up while the class is built
_spec.loader.exec_module(job)

RUN_A = "0123456789abcdef0123456789abcdef"
RUN_B = "fedcba9876543210fedcba9876543210"
ENV = {
    "CITIBIKE_HOST_REPO": "/home/u/Citibike",
    "CITIBIKE_COMPOSE_PROJECT": "citibike-air01-itest",
    "AIRFLOW_CTX_DAG_ID": "air01_launcher_poc",
    "AIRFLOW_CTX_DAG_RUN_ID": "manual__2026-12-15T10:00:00+00:00",
    "AIRFLOW_CTX_TASK_ID": "spark_silver",
    "AIRFLOW_CTX_TRY_NUMBER": "2",
}


def cfg(**overrides):
    return job.load_config({**ENV, **overrides}, check_paths=False)


def ctx(**overrides):
    return job.load_context({**ENV, **overrides})


def container(service, running, labels=None, name="c", exit_code=0):
    all_labels = {job.COMPOSE_SERVICE_LABEL: service, job.COMPOSE_ONEOFF_LABEL: "True",
                  job.COMPOSE_PROJECT_LABEL: "citibike-air01-itest", **(labels or {})}
    return {"Name": "/" + name, "Config": {"Labels": all_labels},
            "State": {"Running": running, "Status": "running" if running else "exited", "ExitCode": exit_code}}


def airflow_labels(task="spark_silver", run=ENV["AIRFLOW_CTX_DAG_RUN_ID"], attempt="1", dag=ENV["AIRFLOW_CTX_DAG_ID"]):
    return {f"{job.LABEL}.airflow.dag_id": dag, f"{job.LABEL}.airflow.run_id": run,
            f"{job.LABEL}.airflow.task_id": task, f"{job.LABEL}.airflow.try_number": attempt}


class MonthValidation(unittest.TestCase):
    def test_accepts_yyyy_mm(self):
        for value in ("2026-10", "2026-01", "1999-12"):
            self.assertEqual(job.validate_month(value), value)

    def test_rejects_everything_else(self):
        # 2026-1 is accepted by the downloader's strptime: the DAG must refuse it first.
        for value in ("2026-1", "2026-13", "2026-00", "26-10", "2026-10 ", " 2026-10", "2026-10\n",
                      "2026/10", "2026-10; rm -rf /", "$(id)", "", None, "٢٠٢٦-10", "2026-1٠"):
            with self.assertRaises(job.UsageError, msg=repr(value)):
                job.validate_month(value)


class Configuration(unittest.TestCase):
    def test_defaults(self):
        c = cfg()
        self.assertEqual(c.project, "citibike-air01-itest")
        self.assertEqual(c.compose_files, ("docker-compose.yml", "infra/airflow/compose.launcher.yml"))
        self.assertEqual(c.stop_grace, 30)
        self.assertFalse(c.enable_test_jobs)

    def test_repo_must_be_absolute(self):
        for repo in ("", "Citibike", "./Citibike"):
            with self.assertRaises(job.UsageError):
                cfg(CITIBIKE_HOST_REPO=repo)

    def test_project_allowlist(self):
        self.assertEqual(cfg(CITIBIKE_COMPOSE_PROJECT="citibike").project, "citibike")
        for project in ("", "citibike-dev", "other", "citibike;rm", "Citibike-itest", "-itest", "x-itest -p y"):
            with self.assertRaises(job.UsageError, msg=project):
                cfg(CITIBIKE_COMPOSE_PROJECT=project)

    def test_compose_files_stay_inside_the_repo(self):
        for files in ("/etc/compose.yml", "docker-compose.yml,../x.yml", "docker-compose.yml,a b.yml",
                      "other.yml,docker-compose.yml", "docker-compose.yml,x.txt"):
            with self.assertRaises(job.UsageError, msg=files):
                cfg(CITIBIKE_COMPOSE_FILES=files)
        c = cfg(CITIBIKE_COMPOSE_FILES="docker-compose.yml,tests/integration/air01.compose.yml")
        self.assertEqual(c.compose_files[1], "tests/integration/air01.compose.yml")

    def test_missing_repository_mount_is_refused(self):
        with self.assertRaises(job.UsageError):
            job.load_config({**ENV, "CITIBIKE_HOST_REPO": "/nonexistent/air01"})

    def test_numbers(self):
        for key, value in (("CITIBIKE_STOP_GRACE_SECONDS", "0"), ("CITIBIKE_STOP_GRACE_SECONDS", "x"),
                           ("CITIBIKE_SPARK_CONFIRM_SECONDS", "601"), ("CITIBIKE_SPARK_MASTER_URL", "file:///x")):
            with self.assertRaises(job.UsageError, msg=key):
                cfg(**{key: value})


class Identity(unittest.TestCase):
    def test_context_required(self):
        for key in ("AIRFLOW_CTX_DAG_ID", "AIRFLOW_CTX_DAG_RUN_ID", "AIRFLOW_CTX_TASK_ID", "AIRFLOW_CTX_TRY_NUMBER"):
            with self.assertRaises(job.UsageError, msg=key):
                ctx(**{key: ""})
        for attempt in ("0", "-1", "x", "٣"):
            with self.assertRaises(job.UsageError):
                ctx(AIRFLOW_CTX_TRY_NUMBER=attempt)

    def test_container_name_is_unique_per_run_task_attempt_and_valid(self):
        base = job.container_name(ctx())
        self.assertRegex(base, r"\A[a-zA-Z0-9][a-zA-Z0-9_.-]+\Z")
        self.assertEqual(base, job.container_name(ctx()))
        self.assertTrue(base.endswith("-t2"))
        others = {job.container_name(ctx(AIRFLOW_CTX_TRY_NUMBER="3")),
                  job.container_name(ctx(AIRFLOW_CTX_DAG_RUN_ID="manual__other")),
                  job.container_name(ctx(AIRFLOW_CTX_TASK_ID="spark_bronze")),
                  job.container_name(ctx(AIRFLOW_CTX_DAG_ID="other_dag"))}
        self.assertEqual(len(others), 4)
        self.assertNotIn(base, others)


class ComposeArgv(unittest.TestCase):
    def argv(self, name, month=None, scenario=None, **env):
        c = cfg(**env)
        j = job.resolve_job(c, name, month, scenario)
        return job.build_run_argv(c, j, ctx(), job.container_name(ctx()), month, scenario)

    def test_download_passes_the_month_explicitly(self):
        argv = self.argv("download", "2026-10")
        self.assertEqual(argv[:7], ["docker", "compose", "-p", "citibike-air01-itest",
                                    "--project-directory", "/home/u/Citibike", "-f"])
        self.assertIn("/home/u/Citibike/docker-compose.yml", argv)
        self.assertIn("/home/u/Citibike/infra/airflow/compose.launcher.yml", argv)
        run = argv.index("run")
        self.assertEqual(argv[run:run + 4], ["run", "--no-deps", "-T", "--name"])
        self.assertIn("TRIP_START_MONTH=2026-10", argv)
        self.assertIn("TRIP_END_MONTH=2026-10", argv)
        self.assertEqual(argv[-1], "trip-downloader")
        self.assertIn(f"{job.LABEL}.airflow.run_id=manual__2026-12-15T10:00:00+00:00", argv)
        self.assertIn(f"{job.LABEL}.role=writer", argv)

    def test_bronze_and_silver(self):
        self.assertEqual(self.argv("bronze", "2026-03")[-1], "spark-batch")
        silver = self.argv("silver")
        self.assertEqual(silver[-1], "spark-batch-silver")
        self.assertFalse(any(a.startswith("TRIP_") for a in silver))
        status = self.argv("silver-status")
        self.assertIn("SILVER_STATUS_ONLY=1", status)
        self.assertIn(f"{job.LABEL}.role=reader", status)

    def test_no_argument_is_split_or_interpreted(self):
        # Every value is its own argv element; nothing is ever passed through a shell.
        argv = self.argv("download", "2026-10")
        self.assertTrue(all(isinstance(a, str) and "\n" not in a for a in argv))
        self.assertNotIn("sh", argv)
        self.assertNotIn("-c", argv)

    def test_job_allowlist(self):
        c = cfg()
        for name, month, scenario in (("rm", None, None), ("download", None, None), ("download", "2026-1", None),
                                      ("silver", "2026-10", None), ("probe", None, "exit0"),
                                      ("silver-crash", None, None), ("bronze", "2026-10", "exit0")):
            with self.assertRaises(job.UsageError, msg=name):
                job.resolve_job(c, name, month, scenario)

    def test_test_jobs_need_the_flag(self):
        c = cfg(CITIBIKE_ENABLE_TEST_JOBS="1")
        self.assertEqual(job.resolve_job(c, "probe", None, "sleep").service, "air01-probe")
        with self.assertRaises(job.UsageError):
            job.resolve_job(c, "probe", None, "sleep; id")
        crash = self.argv("silver-crash", CITIBIKE_ENABLE_TEST_JOBS="1")
        self.assertEqual(crash[-2:], ["/opt/project/tests/integration/silver_crash.py", "air01-crash-run"])


class SilverOutput(unittest.TestCase):
    def ok_line(self, **stats):
        return "OK: " + json.dumps({"silver_rows": 8, "run_id": RUN_A, "bronze_snapshot_id": 123, **stats})

    def test_ok_line_among_spark_logs(self):
        lines = ["26/12/15 10:00:00 INFO SparkContext: Running Spark", self.ok_line(), "INFO stopped"]
        self.assertEqual(job.parse_silver_ok(lines), {"run_id": RUN_A, "bronze_snapshot_id": "123"})

    def test_invalid_ok_lines(self):
        for lines in ([], ["FAILED before publishing"], ["OK: {not json"], ["OK: []"],
                      [self.ok_line(run_id="crash-run")], [self.ok_line(run_id=None)],
                      [self.ok_line(bronze_snapshot_id=True)], [self.ok_line(bronze_snapshot_id="123")]):
            self.assertIsNone(job.parse_silver_ok(lines), lines)

    def test_status_line(self):
        state = {"state": "COMPLETE", "audit": {"snapshot_id": 1, "run_id": RUN_A, "bronze_snapshot_id": "5"},
                 "silver": {"snapshot_id": 2, "run_id": RUN_A, "bronze_snapshot_id": "5"}}
        self.assertEqual(job.parse_status(["log", json.dumps(state), "INFO stop"]), state)
        unknown = {"state": "UNKNOWN", "error": "ConnectException: refused"}
        self.assertEqual(job.parse_status([json.dumps(unknown)]), unknown)
        self.assertIsNone(job.parse_status(["publication state: {\"state\": \"PARTIAL\"}", "{\"x\": 1}"]))


class PublicationGate(unittest.TestCase):
    def silver_result(self, **overrides):
        result = {"job": "silver", "classification": "SUCCEEDED", "launcher_exit": 0,
                  "silver": {"run_id": RUN_A, "bronze_snapshot_id": "5"}}
        result.update(overrides)
        return job.RESULT_PREFIX + json.dumps(result)

    def status(self, state="COMPLETE", audit_run=RUN_A, silver_run=RUN_A, audit_bronze="5", silver_bronze="5"):
        return {"state": state,
                "audit": {"snapshot_id": 11, "run_id": audit_run, "bronze_snapshot_id": audit_bronze},
                "silver": {"snapshot_id": 12, "run_id": silver_run, "bronze_snapshot_id": silver_bronze}}

    def expected(self):
        return job.expected_publication(job.parse_result_line(self.silver_result()))

    def test_expected_comes_only_from_a_successful_silver_run(self):
        self.assertEqual(self.expected(), {"run_id": RUN_A, "bronze_snapshot_id": "5"})
        for bad in (self.silver_result(classification="FAILED"), self.silver_result(launcher_exit=1),
                    self.silver_result(job="bronze"), self.silver_result(silver=None),
                    self.silver_result(silver={"run_id": "crash-run", "bronze_snapshot_id": "5"}), "", "None"):
            with self.assertRaises(job.UsageError, msg=bad):
                job.expected_publication(job.parse_result_line(bad))

    def test_complete_publication_of_this_run_passes(self):
        ok, reason = job.verify_publication(self.expected(), 0, self.status())
        self.assertTrue(ok, reason)

    def test_every_other_state_blocks(self):
        for state in ("PARTIAL", "UNKNOWN", "UNMARKED", "EMPTY"):
            ok, reason = job.verify_publication(self.expected(), 1, self.status(state=state))
            self.assertFalse(ok)
            self.assertIn(state, reason)
        self.assertFalse(job.verify_publication(self.expected(), 1, {"state": "UNKNOWN", "error": "x"})[0])
        self.assertFalse(job.verify_publication(self.expected(), None, None)[0])

    def test_stale_complete_publication_is_rejected(self):
        ok, reason = job.verify_publication(self.expected(), 0, self.status(audit_run=RUN_B, silver_run=RUN_B))
        self.assertFalse(ok)
        self.assertIn("stale or foreign", reason)

    def test_other_bronze_snapshot_is_rejected(self):
        self.assertFalse(job.verify_publication(self.expected(), 0, self.status(audit_bronze="6", silver_bronze="6"))[0])
        self.assertFalse(job.verify_publication(self.expected(), 0, self.status(silver_bronze="6"))[0])

    def test_complete_with_failing_exit_code_is_rejected(self):
        self.assertFalse(job.verify_publication(self.expected(), 1, self.status())[0])

    def test_missing_snapshot_ids(self):
        status = self.status()
        status["silver"]["snapshot_id"] = None
        self.assertFalse(job.verify_publication(self.expected(), 0, status)[0])


class PreflightPlan(unittest.TestCase):
    def test_manual_batch_run_blocks(self):
        plan = job.plan_preflight([container("spark-batch-silver", True)], ctx())
        self.assertEqual(len(plan.block), 1)
        self.assertEqual(plan.reap, [])

    def test_earlier_attempt_of_the_same_task_is_reaped(self):
        plan = job.plan_preflight([container("spark-batch-silver", True, airflow_labels(attempt="1"))], ctx())
        self.assertEqual((len(plan.reap), len(plan.block)), (1, 0))

    def test_other_tasks_runs_or_dags_block(self):
        for labels in (airflow_labels(task="spark_bronze"), airflow_labels(run="manual__other"),
                       airflow_labels(dag="other"), airflow_labels(attempt="2"), airflow_labels(attempt="9")):
            plan = job.plan_preflight([container("spark-batch", True, labels)], ctx())
            self.assertEqual((len(plan.reap), len(plan.block)), (0, 1), labels)

    def test_exited_containers(self):
        plan = job.plan_preflight([
            container("spark-batch-silver", False, airflow_labels(attempt="1"), name="own"),
            container("spark-batch", False, airflow_labels(task="spark_bronze"), name="foreign"),
            container("spark-batch", False, name="manual"),
        ], ctx())
        self.assertEqual([c["Name"] for c in plan.leftovers], ["/own"])
        self.assertEqual([c["Name"] for c in plan.foreign_exited], ["/foreign"])
        self.assertEqual(plan.block, [])

    def test_other_services_are_ignored(self):
        plan = job.plan_preflight([container("trino", True), container("latest-state-reconciliation", True)], ctx())
        self.assertEqual(plan.block, [])

    def test_every_guarded_service_blocks(self):
        for service in job.GUARDED_SERVICES:
            self.assertEqual(len(job.plan_preflight([container(service, True)], ctx()).block), 1, service)


class FakeDocker(job.Docker):
    def __init__(self, containers):
        super().__init__(runner=self._unexpected)
        self.containers = {c["Name"].lstrip("/"): c for c in containers}
        self.calls = []

    def _unexpected(self, argv, timeout):
        raise AssertionError(f"unexpected docker call {argv}")

    def oneoff_containers(self, project):
        self.calls.append(("ps", project))
        return list(self.containers.values())

    def container(self, name):
        return self.containers.get(name)

    def stop(self, name, grace):
        self.calls.append(("stop", name))
        c = self.containers[name]
        c["State"].update(Running=False, Status="exited", ExitCode=143)
        return subprocess.CompletedProcess([], 0, "", "")

    def remove(self, name):
        self.calls.append(("rm", name))
        self.containers.pop(name, None)
        return True

    def logs_tail(self, name, lines=40):
        return "log tail\n"


class Preflight(unittest.TestCase):
    idle = staticmethod(lambda url: {"activeapps": [{"name": "citibike-gbfs-history"}]})
    busy = staticmethod(lambda url: {"activeapps": [{"name": "citibike-trips-silver"}]})

    def test_blocked_by_a_manual_run_touches_nothing(self):
        docker = FakeDocker([container("spark-batch", True, name="manual")])
        ok, notes = job.preflight(cfg(), ctx(), docker, self.idle)
        self.assertFalse(ok)
        self.assertIn("not started by Airflow", notes[0])
        self.assertEqual(docker.calls, [("ps", "citibike-air01-itest")])

    def test_reaps_only_the_earlier_attempt(self):
        docker = FakeDocker([container("spark-batch-silver", True, airflow_labels(attempt="1"), name="old")])
        ok, notes = job.preflight(cfg(CITIBIKE_SPARK_CONFIRM_SECONDS="1"), ctx(), docker, self.idle)
        self.assertTrue(ok, notes)
        self.assertEqual(docker.calls, [("ps", "citibike-air01-itest"), ("stop", "old"), ("rm", "old")])

    def test_spark_application_still_active_blocks(self):
        ok, notes = job.preflight(cfg(), ctx(), FakeDocker([]), self.busy)
        self.assertFalse(ok)
        self.assertIn("citibike-trips-silver", notes[-1])

    def test_unreachable_spark_master_blocks(self):
        def down(url):
            raise OSError("connection refused")
        ok, notes = job.preflight(cfg(), ctx(), FakeDocker([]), down)
        self.assertFalse(ok)
        self.assertIn("unreachable", notes[-1])


class InfraChecks(unittest.TestCase):
    def test_compose_ps_both_formats(self):
        rows = [{"Service": "minio", "State": "running", "Health": "healthy"}]
        self.assertEqual(job.parse_ps(json.dumps(rows)), rows)
        self.assertEqual(job.parse_ps("\n".join(json.dumps(r) for r in rows)), rows)
        self.assertEqual(job.parse_ps(""), [])

    def test_services(self):
        healthy = [{"Service": s, "State": "running", "Health": "healthy"}
                   for s in ("minio", "iceberg-rest", "spark-master")]
        worker = {"Service": "spark-worker", "State": "running", "Health": ""}
        self.assertEqual(job.check_services(healthy + [worker]), [])
        self.assertEqual(len(job.check_services(healthy)), 1)
        self.assertEqual(len(job.check_services([worker])), 3)

    def test_spark_capacity(self):
        self.assertEqual(job.check_spark_capacity({"status": "ALIVE", "aliveworkers": 1, "cores": 2, "coresused": 1}), [])
        self.assertEqual(len(job.check_spark_capacity({"status": "ALIVE", "aliveworkers": 1, "cores": 2, "coresused": 2})), 1)
        self.assertEqual(len(job.check_spark_capacity({"status": "STANDBY", "aliveworkers": 0, "cores": 0})), 3)

    def test_batch_apps(self):
        master = {"activeapps": [{"name": "citibike-trips-bronze"}, {"name": "citibike-gbfs-history"}, {"name": "dq-silver"}]}
        self.assertEqual(job.batch_apps(master), ["citibike-trips-bronze"])


class CommandLine(unittest.TestCase):
    def run_main(self, argv, env):
        from contextlib import redirect_stdout
        from io import StringIO
        out = StringIO()
        with redirect_stdout(out):
            code = job.main(argv, env, FakeDocker([]))
        return code, out.getvalue().strip().splitlines()

    def test_invalid_month_launches_nothing(self):
        code, lines = self.run_main(["run", "download", "--month", "2026-1", "--deadline-seconds", "60"], ENV)
        self.assertEqual(code, job.EXIT_USAGE)
        result = job.parse_result_line(lines[-1])
        self.assertEqual(result["classification"], "INVALID_ARGUMENTS")

    def test_usage_errors_are_64_not_2(self):
        code, _ = self.run_main(["run", "download"], ENV)
        self.assertEqual(code, job.EXIT_USAGE)

    def test_exit_codes_are_distinct_and_nonzero(self):
        codes = [job.EXIT_USAGE, job.EXIT_BLOCKED, job.EXIT_LAUNCH_FAILED, job.EXIT_STOPPED,
                 job.EXIT_STOP_UNCONFIRMED, job.EXIT_INFRA, job.EXIT_CONTRACT, job.EXIT_GATE_REJECTED]
        self.assertEqual(len(set(codes)), len(codes))
        self.assertNotIn(99, codes)  # BashOperator's default skip code
        self.assertTrue(all(c > 0 for c in codes))


class SourceHygiene(unittest.TestCase):
    def test_no_shell_execution(self):
        with open(os.path.join(ROOT, "infra", "airflow", "launcher", "citibike_job.py"), encoding="utf-8") as f:
            source = f.read()
        self.assertNotRegex(source, r"shell\s*=\s*True")
        self.assertNotRegex(source, r"os\.system|os\.popen|subprocess\.getoutput")
        month_pattern = source.split("MONTH_RE = ")[1].split("\n")[0].split("#")[0]
        self.assertNotIn("\\d", month_pattern)


class OutputAfterAirflowKill(unittest.TestCase):
    """on_kill closes the task's pipe while the launcher is still stopping the container."""

    def test_writes_survive_a_closed_stdout_and_reach_the_file(self):
        import tempfile

        class Closed:
            def write(self, text):
                raise BrokenPipeError(32, "Broken pipe")

            def flush(self):
                raise BrokenPipeError(32, "Broken pipe")

        out = job._Output()
        with tempfile.TemporaryDirectory() as tmp:
            out.open_file(tmp, "citibike-air-x-t1")
            saved, sys.stdout = sys.stdout, Closed()
            try:
                out.write("stopping\n")
                out.write("stopped\n")
            finally:
                sys.stdout = saved
            out.file.close()
            with open(os.path.join(tmp, "citibike-air-x-t1.log"), encoding="utf-8") as f:
                self.assertEqual(f.read(), "stopping\nstopped\n")
        self.assertFalse(out.stdout_ok)

    def test_log_dir_must_be_absolute(self):
        with self.assertRaises(job.UsageError):
            cfg(CITIBIKE_LAUNCHER_LOG_DIR="logs")


if __name__ == "__main__":
    unittest.main()
