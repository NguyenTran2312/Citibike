"""Intentional crash of a process inside a running container, for recovery tests.

`crash_process(container, marker)` SIGKILLs the processes whose command line
contains `marker` and returns only when Docker shows that the container's main
process exited because of it. Otherwise it raises.

Why exit 137 from the kill command is accepted here, and only here: the services
run with `init: true`, so tini is PID 1. Once the target is killed, tini exits,
the container stops, and the kernel SIGKILLs every process left in the container,
including the `docker exec` killer if it has not exited yet. `docker exec` then
returns 137 (128 + SIGKILL) although the requested crash happened. Whether the
killer wins that race depends on timing (host, kernel, size of the target), so
137 from the kill step is accepted, but only together with independent evidence
from `docker inspect` that the container's main process exited. Every other
non-zero exit, and 137 anywhere else, still fails.
"""
import subprocess
import sys
import time
from dataclasses import dataclass

KILLED_WITH_CONTAINER = 137  # 128 + SIGKILL
EVIDENCE_TIMEOUT = 10        # Docker records the exit within milliseconds

# Lists the PIDs (other than its own) whose /proc/<pid>/cmdline contains argv[1].
FIND = """\
import os, sys
marker = sys.argv[1].encode()
me = os.getpid()
for pid in sorted(int(p) for p in os.listdir('/proc') if p.isdigit()):
    if pid == me:
        continue
    try:
        cmd = open(f'/proc/{pid}/cmdline', 'rb').read()
    except OSError:
        continue
    if marker in cmd:
        print(pid)
"""

KILL = """\
import os, signal, sys
for pid in sys.argv[1:]:
    os.kill(int(pid), signal.SIGKILL)
"""


class CrashNotVerified(AssertionError):
    """The intended crash cannot be shown to have happened."""


@dataclass(frozen=True)
class ContainerState:
    status: str
    exit_code: int
    restart_count: int
    started_at: str
    finished_at: str


@dataclass(frozen=True)
class CrashResult:
    container: str
    targets: tuple
    kill_returncode: int
    before: ContainerState
    after: ContainerState


def inspect(container, run=subprocess.run):
    out = run(
        ["docker", "inspect", "-f",
         "{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}"
         "|{{.State.StartedAt}}|{{.State.FinishedAt}}", container],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    status, exit_code, restarts, started_at, finished_at = out.split("|")
    return ContainerState(status, int(exit_code), int(restarts), started_at, finished_at)


def crashed(before, after):
    """True when the container's main process exited after `before` was taken.

    A restart (new StartedAt or a higher RestartCount) counts. If Docker has not
    restarted the container yet (restart backoff), it must have exited with 137.
    """
    if after.finished_at == before.finished_at:
        return False
    if after.status == "running":
        return (after.restart_count > before.restart_count
                or after.started_at != before.started_at)
    return after.exit_code == KILLED_WITH_CONTAINER


def crash_process(container, marker, run=subprocess.run, sleep=time.sleep,
                  clock=time.monotonic, log=sys.stderr):
    before = inspect(container, run)
    if before.status != "running":
        raise CrashNotVerified(f"{container} is {before.status} before the crash")

    found = run(["docker", "exec", container, "python3", "-c", FIND, marker],
                check=True, capture_output=True, text=True).stdout.split()
    # PID 1 is tini, whose command line contains the target's; it cannot be
    # killed from inside the container and does not need to be.
    targets = tuple(int(pid) for pid in found if int(pid) != 1)
    if not targets:
        raise CrashNotVerified(f"no process matching {marker!r} in {container}")

    kill = run(["docker", "exec", container, "python3", "-c", KILL, *map(str, targets)],
               capture_output=True, text=True)
    if kill.returncode not in (0, KILLED_WITH_CONTAINER):
        raise subprocess.CalledProcessError(kill.returncode, kill.args, kill.stdout, kill.stderr)

    deadline = clock() + EVIDENCE_TIMEOUT
    after = inspect(container, run)
    while not crashed(before, after):
        if clock() > deadline:
            raise CrashNotVerified(
                f"kill exited {kill.returncode} but {container} shows no exit: "
                f"before={before} after={after}"
            )
        sleep(0.2)
        after = inspect(container, run)

    print(f"\n[crash] container={container[:12]} targets={list(targets)} "
          f"kill_exit={kill.returncode} before={before} after={after}", file=log, flush=True)
    return CrashResult(container, targets, kill.returncode, before, after)
