"""AIR02-only observation budgets and conservative one-off admission."""
import importlib.util
import json
import pathlib
import subprocess
import unittest
from unittest import mock
from tests.unit import test_air01_launcher as fixture

j = fixture.job

class ObservationDockerTests(unittest.TestCase):
    def setUp(self):
        path = pathlib.Path(__file__).parents[2] / "infra/airflow/launcher/air02_docker.py"
        spec = importlib.util.spec_from_file_location("air02_docker_test", path)
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)
        self.calls, self.responses = [], []
        def runner(argv, timeout):
            self.calls.append((argv, timeout))
            result = self.responses.pop(0) if self.responses else (0, "", "")
            if isinstance(result, Exception):
                raise result
            return subprocess.CompletedProcess(argv, *result)
        self.original = j.Docker(runner=runner, timeout=60)
        self.docker = self.module.wrap(j, self.original)

    def record(self, identifier="a" * 64):
        return {"Id": identifier, "Name": "/owned", "Config": {"Labels": {}},
                "State": {"Running": False, "Status": "exited"}}

    def test_observations_and_shorter_explicit_budget(self):
        for command in (["docker", "ps", "-a"], ["docker", "info"],
                        ["docker", "image", "inspect", "image"],
                        ["docker", "compose", "-p", "owned-itest", "-f", "/compose.yml",
                         "--profile", "tools", "config", "--format", "json"],
                        ["docker", "compose", "--project-directory", "/repo", "ps", "--quiet"]):
            self.docker.call(command)
        self.docker.call(["docker", "info"], timeout=3)
        self.docker.call(["docker", "info"], timeout=30)
        self.assertEqual([limit for _, limit in self.calls], [10] * 5 + [3, 10])

    def test_lifecycle_limits_and_original_instance_unchanged(self):
        self.assertEqual(self.docker.timeout, 60)
        self.docker.stop("owned", 30)
        self.assertTrue(self.docker.remove("owned"))
        self.docker.call(["docker", "compose", "run", "tools", "config"], timeout=80)
        self.docker.call(["docker", "start", "owned"])
        self.original.call(["docker", "info"])
        self.assertEqual([limit for _, limit in self.calls], [90, 60, 80, 60, 60])

    def test_container_inspect_and_logs_use_adapter(self):
        self.responses = [(0, json.dumps([self.record()]), ""),
                          (0, json.dumps([self.record()]), ""), (0, "log", "tail")]
        self.assertEqual(self.docker.container("owned")["Name"], "/owned")
        self.assertEqual(len(self.docker.inspect(["a" * 64])), 1)
        self.assertEqual(self.docker.logs_tail("owned"), "logtail")
        self.assertEqual([limit for _, limit in self.calls], [10, 10, 10])

    def test_three_oneoffs_block_before_inspect_or_mutation(self):
        self.responses = [(0, " ".join(letter * 64 for letter in "abc"), "")]
        with self.assertRaisesRegex(j.DockerError, "one-off"):
            self.docker.oneoff_containers("owned-itest")
        self.assertEqual(self.calls, [([
            "docker", "ps", "-a", "-q", "--no-trunc",
            "--filter", "label=com.docker.compose.project=owned-itest",
            "--filter", "label=com.docker.compose.oneoff=True"], 10)])

    def test_cap_blocks_existing_preflight_without_inspect_reap_or_spark_probe(self):
        self.responses = [(0, " ".join(letter * 64 for letter in "abc"), "")]
        fetch = mock.Mock()
        with mock.patch.object(j, "pending_start_issue", return_value=None):
            ok, notes = j.preflight(fixture.cfg(), fixture.ctx(), self.docker, fetch)
        self.assertFalse(ok)
        self.assertIn("one-off", notes[0])
        fetch.assert_not_called()
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.calls[0][0][:2], ["docker", "ps"])

    def test_two_oneoffs_use_strict_inspect_and_exact_project_filter(self):
        self.responses = [(0, "a" * 64 + "\n" + "b" * 64, ""),
                          (0, json.dumps([self.record(), self.record("b" * 64)]), "")]
        self.assertEqual(len(self.docker.oneoff_containers("other-itest")), 2)
        self.assertIn("label=com.docker.compose.project=other-itest", self.calls[0][0])
        self.assertEqual(self.calls[1], (["docker", "inspect", "--type", "container",
                                       "a" * 64, "b" * 64], 10))

    def test_unknown_state_and_invalid_ids_fail_closed(self):
        for responses in ([(1, "", "daemon down")], [(0, "short-id", "")],
                          [(0, "a" * 64, ""), (1, "[]", "daemon down")],
                          [(0, "a" * 64, ""), (0, "[{}]", "")],
                          [subprocess.TimeoutExpired("docker", 10)]):
            with self.subTest(responses=responses):
                self.responses = list(responses)
                with self.assertRaises(j.DockerError):
                    self.docker.oneoff_containers("owned-itest")

    def test_empty_skips_inspect_and_invalid_limits_reject(self):
        self.responses = [(0, "", "")]
        self.assertEqual(self.docker.oneoff_containers("owned-itest"), [])
        self.assertEqual(len(self.calls), 1)
        for options in ({"observation_timeout": 0}, {"observation_timeout": True},
                        {"max_oneoffs": 0}, {"max_oneoffs": True}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.module.wrap(j, self.original, **options)

if __name__ == "__main__":
    unittest.main()
