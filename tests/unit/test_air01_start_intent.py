"""AIR-01 R1: unconfirmed start exclusion, using real flock and fake Docker/Compose."""
import io
import json
import os
import tempfile
import unittest
from unittest.mock import patch

from tests.unit import test_air01_launcher as fixture

job = fixture.job


class Client:
    def __init__(self):
        self.stdout = io.StringIO("")

    def poll(self):
        return None


class StartIntentTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = fixture.cfg(CITIBIKE_LAUNCH_LOCK=os.path.join(self.tmp.name, "launch.lock"))
        self.ctx = fixture.ctx()
        self.other = fixture.ctx(AIRFLOW_CTX_DAG_ID="other_dag")
        self.name = job.container_name(self.ctx)

    def tearDown(self):
        self.tmp.cleanup()

    def docker(self, container=None, error=None):
        class Docker:
            def container(self, name):
                if error:
                    raise error
                return container

            def oneoff_containers(self, project):
                return []
        return Docker()

    def started(self, running=True):
        c = fixture.container("spark-batch", running, fixture.airflow_labels(
            task=self.ctx.task_id, run=self.ctx.run_id, attempt=str(self.ctx.try_number), dag=self.ctx.dag_id), self.name)
        c["State"]["StartedAt"] = "2026-12-19T00:00:00Z"
        return c

    def intent(self):
        intent = job.StartIntent(self.cfg)
        intent.create(self.ctx, job.JOBS["bronze"])
        return intent

    def test_unconfirmed_start_keeps_lock_through_cleanup(self):
        lock = job.LaunchLock(self.cfg.lock_path)
        self.assertTrue(lock.acquire(0, job.StopFlag()))
        other = job.LaunchLock(self.cfg.lock_path)
        observed = []

        def cleanup(*args, **kwargs):
            got = other.acquire(0, job.StopFlag())
            observed.append(got)
            other.release()
            return job.Outcome(68, "STOP_UNCONFIRMED")

        try:
            with patch.object(job.subprocess, "Popen", return_value=Client()), patch.object(
                    job, "START_CONFIRM_SECONDS", 0), patch.object(job, "_stop_outcome", side_effect=cleanup):
                job._launch(self.cfg, self.ctx, job.JOBS["bronze"], self.name, "2026-10", None,
                            60, self.docker(), job.StopFlag(), lambda u: {"activeapps": []}, [], lock)
        finally:
            lock.release()
        self.assertEqual(observed, [False], "R1: competing lock acquired before uncertain-start cleanup")

    def test_marker_survives_uncertain_cleanup_and_blocks_next_dag(self):
        lock = job.LaunchLock(self.cfg.lock_path)
        lock.acquire(0, job.StopFlag())
        try:
            with patch.object(job.subprocess, "Popen", return_value=Client()), patch.object(
                    job, "START_CONFIRM_SECONDS", 0), patch.object(
                    job, "_stop_outcome", return_value=job.Outcome(68, "STOP_UNCONFIRMED")):
                job._launch(self.cfg, self.ctx, job.JOBS["bronze"], self.name, "2026-10", None,
                            60, self.docker(), job.StopFlag(), lambda u: {"activeapps": []}, [], lock)
        finally:
            lock.release()
        ok, notes = job.preflight(self.cfg, self.other, self.docker(), lambda u: {"activeapps": []})
        self.assertFalse(ok, "R1: absent container must not erase a pending start request")
        self.assertIn("unconfirmed start", " ".join(notes))

    def test_intent_is_written_before_compose_can_dispatch(self):
        lock = job.LaunchLock(self.cfg.lock_path)
        lock.acquire(0, job.StopFlag())
        seen = []

        def no_client(*args, **kwargs):
            seen.append(job.StartIntent(self.cfg).pending())
            raise OSError("client could not start")

        try:
            with patch.object(job.subprocess, "Popen", side_effect=no_client):
                result = job._launch(self.cfg, self.ctx, job.JOBS["bronze"], self.name, "2026-10", None,
                                     60, self.docker(), job.StopFlag(), lambda u: {}, [], lock)
        finally:
            lock.release()
        self.assertEqual(seen, [True])
        self.assertEqual(result.launcher_exit, 66)
        self.assertFalse(job.StartIntent(self.cfg).pending())

    def test_absence_does_not_resolve_intent(self):
        intent = self.intent()
        self.assertFalse(intent.resolve(self.docker()))
        self.assertTrue(intent.pending())

    def test_created_only_does_not_resolve_intent(self):
        intent = self.intent()
        c = self.started(False)
        c["State"].update(Status="created", StartedAt="0001-01-01T00:00:00Z")
        self.assertFalse(intent.resolve(self.docker(c)))
        self.assertTrue(intent.pending())

    def test_unknown_does_not_resolve_intent(self):
        intent = self.intent()
        with self.assertRaises(job.DockerError):
            intent.resolve(self.docker(error=job.DockerError("offline")))
        self.assertTrue(intent.pending())

    def test_started_container_resolves_intent_but_normal_preflight_still_runs(self):
        intent = self.intent()
        self.assertTrue(intent.resolve(self.docker(self.started())))
        self.assertFalse(intent.pending())

    def test_terminal_container_with_start_witness_resolves_intent(self):
        intent = self.intent()
        self.assertTrue(intent.resolve(self.docker(self.started(False))))

    def test_wrong_owner_never_resolves_intent(self):
        intent = self.intent()
        c = self.started()
        c["Config"]["Labels"][job.LABEL + ".airflow.run_id"] = "wrong-run"
        self.assertFalse(intent.resolve(self.docker(c)))
        self.assertTrue(intent.pending())

    def test_corrupt_marker_blocks_without_dispatch(self):
        with open(self.cfg.lock_path + ".pending", "w") as stream:
            stream.write("{broken")
        with patch.object(job.subprocess, "Popen") as popen:
            result = job.run_job(self.cfg, self.ctx, job.JOBS["bronze"], "2026-10", None,
                                 60, self.docker(), job.StopFlag(), lambda u: {})
        self.assertEqual(result.launcher_exit, 65)
        popen.assert_not_called()

    def test_existing_marker_is_not_overwritten(self):
        intent = self.intent()
        with open(intent.path, "rb") as stream:
            before = stream.read()
        with self.assertRaises(FileExistsError):
            intent.create(self.other, job.JOBS["bronze"])
        with open(intent.path, "rb") as stream:
            self.assertEqual(before, stream.read())

    def test_pending_marker_blocks_run_even_after_original_process_is_gone(self):
        self.intent()
        with patch.object(job.subprocess, "Popen") as popen:
            result = job.run_job(self.cfg, self.other, job.JOBS["bronze"], "2026-10", None,
                                 60, self.docker(), job.StopFlag(), lambda u: {})
        self.assertEqual(result.launcher_exit, 65)
        popen.assert_not_called()

    def test_cancel_before_visibility_preserves_intent(self):
        intent = self.intent()
        flag = job.StopFlag()
        flag.set("cancelled")
        why = job._await_start(self.docker(), self.name, Client(), flag, 0, intent)
        self.assertTrue(why)
        self.assertTrue(intent.pending())

    def test_client_exit_without_start_witness_preserves_intent(self):
        intent = self.intent()
        client = Client()
        client.poll = lambda: 0
        why = job._await_start(self.docker(), self.name, client, job.StopFlag(), 0, intent)
        self.assertTrue(why)
        self.assertTrue(intent.pending())

    def test_confirmed_start_clears_intent(self):
        intent = self.intent()
        why = job._await_start(self.docker(self.started()), self.name, Client(), job.StopFlag(), 0, intent)
        self.assertIsNone(why)
        self.assertFalse(intent.pending())

    def test_stop_confirmed_absence_still_returns_unconfirmed_if_start_is_pending(self):
        intent = self.intent()
        with patch.object(job, "stop_job", return_value=(True, [])):
            from unittest.mock import Mock
            result = job._stop_outcome(self.cfg, self.docker(), self.name, Client(), Mock(),
                                       lambda u: {}, "start-unconfirmed", [], [], intent)
        self.assertEqual(result.launcher_exit, 68)
        self.assertTrue(intent.pending())

    def test_default_lock_uses_persistent_launcher_logs_when_configured(self):
        cfg = fixture.cfg(CITIBIKE_LAUNCHER_LOG_DIR="/opt/airflow/logs/citibike-launcher")
        self.assertEqual(cfg.lock_path, "/opt/airflow/logs/citibike-launcher/citibike-job-launch.lock")

    def test_invalid_marker_schema_never_counts_as_absent(self):
        for value in [[], {}, {"version": 1, "job_id": "../../other"}]:
            with open(self.cfg.lock_path + ".pending", "w") as stream:
                json.dump(value, stream)
            ok, _ = job.preflight(self.cfg, self.other, self.docker(), lambda u: {})
            self.assertFalse(ok)
