"""Unit tests for tests/integration/crash_helper.py and the crash test that uses it.

No Docker: `docker inspect` / `docker exec` are replaced by a scripted fake, so
every outcome of the intentional crash is exercised deterministically, including
the race in which the killer itself is SIGKILLed with the container (exit 137).
"""
import io
import subprocess
import unittest
from unittest import mock

from tests.integration import crash_helper
from tests.integration import test_latest_state_recovery as recovery
from tests.integration.crash_helper import CrashNotVerified, crash_process

MARKER = "serving.latest_state_consumer"
RUNNING = "running|0|0|2026-12-01T09:00:00Z|0001-01-01T00:00:00Z"
RESTARTED = "running|0|1|2026-12-01T09:01:00Z|2026-12-01T09:00:59Z"
IN_BACKOFF = "restarting|137|0|2026-12-01T09:00:00Z|2026-12-01T09:00:59Z"
EXITED_OTHER = "restarting|1|0|2026-12-01T09:00:00Z|2026-12-01T09:00:59Z"


class FakeDocker:
    """Scripted `subprocess.run` for `docker inspect` and the two `docker exec` calls."""

    def __init__(self, states, found="1\n7\n", find_rc=0, kill_rc=0):
        self.states = list(states)
        self.found, self.find_rc, self.kill_rc = found, find_rc, kill_rc
        self.calls = []

    def __call__(self, args, check=False, capture_output=False, text=False):
        self.calls.append(args)
        if args[:2] == ["docker", "inspect"]:
            rc, out = 0, self.states.pop(0) if len(self.states) > 1 else self.states[0]
        elif crash_helper.FIND in args:
            rc, out = self.find_rc, self.found
        elif crash_helper.KILL in args:
            rc, out = self.kill_rc, ""
        else:
            raise AssertionError(f"unexpected command {args}")
        if check and rc:
            raise subprocess.CalledProcessError(rc, args, out, "")
        return subprocess.CompletedProcess(args, rc, out, "")

    def kill_args(self):
        [args] = [a for a in self.calls if crash_helper.KILL in a]
        return args[args.index(crash_helper.KILL) + 1:]


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def crash(docker):
    clock = Clock()
    return crash_process("c0ffee", MARKER, run=docker, sleep=clock.sleep, clock=clock,
                         log=io.StringIO())


class CrashProcessTest(unittest.TestCase):
    def test_normal_crash_kills_the_target_not_pid_1(self):
        docker = FakeDocker([RUNNING, RESTARTED])
        result = crash(docker)
        self.assertEqual(result.kill_returncode, 0)
        self.assertEqual(result.targets, (7,))
        self.assertEqual(docker.kill_args(), ["7"])

    def test_killer_dies_with_container_137_and_crash_is_shown(self):
        # The race seen on hosted runners: the crash happened, the killer got 137.
        result = crash(FakeDocker([RUNNING, IN_BACKOFF], kill_rc=137))
        self.assertEqual(result.kill_returncode, 137)
        self.assertEqual(result.after.exit_code, 137)

    def test_137_once_the_container_has_already_restarted(self):
        result = crash(FakeDocker([RUNNING, RESTARTED], kill_rc=137))
        self.assertEqual(result.after.restart_count, 1)

    def test_137_without_evidence_of_the_crash_fails(self):
        with self.assertRaises(CrashNotVerified):
            crash(FakeDocker([RUNNING], kill_rc=137))

    def test_exit_0_without_evidence_of_the_crash_fails(self):
        # e.g. the target was PID 1 (no init) and ignored SIGKILL.
        with self.assertRaises(CrashNotVerified):
            crash(FakeDocker([RUNNING], kill_rc=0))

    def test_container_exit_with_another_code_is_not_this_crash(self):
        with self.assertRaises(CrashNotVerified):
            crash(FakeDocker([RUNNING, EXITED_OTHER], kill_rc=137))

    def test_unexpected_kill_failure_is_raised(self):
        for rc in (1, 125, 126, 143):
            with self.subTest(rc=rc), self.assertRaises(subprocess.CalledProcessError):
                crash(FakeDocker([RUNNING, RESTARTED], kill_rc=rc))

    def test_137_is_not_accepted_from_the_discovery_step(self):
        with self.assertRaises(subprocess.CalledProcessError):
            crash(FakeDocker([RUNNING, RESTARTED], find_rc=137))

    def test_no_matching_process_fails_before_any_kill(self):
        docker = FakeDocker([RUNNING, RESTARTED], found="1\n")
        with self.assertRaises(CrashNotVerified):
            crash(docker)
        self.assertFalse([a for a in docker.calls if crash_helper.KILL in a])

    def test_container_not_running_before_the_crash_fails(self):
        with self.assertRaises(CrashNotVerified):
            crash(FakeDocker([IN_BACKOFF]))


class OldHelperTest(unittest.TestCase):
    """The pre-fix helper ran the killer with check=True: the same race is an error."""

    def test_old_helper_turns_a_successful_crash_into_an_error(self):
        def old_kill(run):
            run(["docker", "compose", "exec", "-T", "latest-state-consumer", "python", "-c", "..."],
                check=True, capture_output=True, text=True)

        def exec_137(args, check=False, **_):
            raise subprocess.CalledProcessError(137, args)

        with self.assertRaises(subprocess.CalledProcessError):
            old_kill(exec_137)


class CrashRecoveryTestStillFails(unittest.TestCase):
    """test_4 must still fail when recovery does not happen, whatever the helper does."""

    PARTITION, OFFSET = 1, 41

    def run_test_4(self, committed_after_kill=OFFSET + 1, restarts=(3, 4),
                   owners=({"member-old"}, {"member-new"}), poll_id=None):
        case = recovery.LatestStateRecoveryTest(
            "test_4_crashed_consumer_resumes_from_the_committed_offset")
        case.prefix, case.base_time = "itest-unit-", recovery.datetime(2026, 12, 1,
                                                                     tzinfo=recovery.timezone.utc)
        expected = case.status("crash", "poll-1", 1)["poll_id"]
        restart_values, owner_values = iter(restarts), iter(owners)
        patches = [
            mock.patch.object(recovery, "kill_consumer_process"),
            mock.patch.object(recovery, "restart_count", side_effect=lambda: next(restart_values)),
            mock.patch.object(recovery, "partition_owners",
                              side_effect=lambda partition=None: next(owner_values)),
            mock.patch.object(recovery, "RECOVERY_TIMEOUT", 3),
            mock.patch.object(recovery.time, "sleep"),
            mock.patch.object(case, "assert_consumer_ready"),
            mock.patch.object(case, "produce_status", return_value=(self.PARTITION, self.OFFSET)),
            mock.patch.object(case, "committed", return_value=committed_after_kill),
            mock.patch.object(case, "row", return_value=(poll_id or expected, "1")),
        ]
        clock = iter(range(0, 10_000))
        patches.append(mock.patch.object(recovery.time, "monotonic", side_effect=lambda: next(clock)))
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        result = unittest.TestResult()
        case.run(result)
        return result

    def assertTestFails(self, result):
        self.assertEqual(len(result.failures) + len(result.errors), 1, result.errors)

    def test_control_recovery_passes(self):
        result = self.run_test_4()
        self.assertTrue(result.wasSuccessful(), result.failures + result.errors)

    def test_offset_never_committed_fails(self):
        self.assertTestFails(self.run_test_4(committed_after_kill=self.OFFSET))

    def test_no_restart_fails(self):
        self.assertTestFails(self.run_test_4(restarts=(3, 3)))

    def test_old_member_still_owning_the_partition_fails(self):
        self.assertTestFails(self.run_test_4(owners=({"member-old"}, {"member-old"})))

    def test_nobody_owning_the_partition_fails(self):
        self.assertTestFails(self.run_test_4(owners=({"member-old"}, set())))

    def test_wrong_row_after_replay_fails(self):
        self.assertTestFails(self.run_test_4(poll_id="itest-unit-stale"))

    def test_crash_that_cannot_be_verified_fails(self):
        result = unittest.TestResult()
        with mock.patch.object(recovery, "kill_consumer_process",
                               side_effect=CrashNotVerified("no exit")):
            case = recovery.LatestStateRecoveryTest(
                "test_4_crashed_consumer_resumes_from_the_committed_offset")
            with mock.patch.object(case, "assert_consumer_ready"), \
                 mock.patch.object(recovery, "restart_count", return_value=3), \
                 mock.patch.object(recovery, "partition_owners", return_value={"member-old"}):
                case.run(result)
        self.assertTestFails(result)


if __name__ == "__main__":
    unittest.main()
