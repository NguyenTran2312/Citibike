"""Opt-in AIR02 Docker observation budgets; lifecycle calls retain their owner.

Only wrap the real launcher Docker at the AIR02 entry point. Inherited parsing
uses this adapter's call method; stop/remove use the original instance exactly.
"""


def _observation(argv):
    if len(argv) < 2 or argv[0] != "docker":
        return False
    if argv[1] in ("ps", "inspect", "info", "logs"):
        return True
    if argv[1:3] == ["image", "inspect"]:
        return True
    if argv[1] != "compose":
        return False
    # Parse only the fixed global Compose options used by the launcher. Looking
    # for "config"/"ps" anywhere would misclassify service/command arguments.
    valued = {"-p", "--project-name", "--project-directory", "-f", "--file",
              "--profile", "--env-file"}
    index = 2
    while index < len(argv) and argv[index] in valued:
        if index + 1 >= len(argv):
            return False
        index += 2
    return index < len(argv) and argv[index] in ("config", "ps")


def wrap(launcher, docker, observation_timeout=10, max_oneoffs=2):
    """Build an AIR02-only adapter using the launcher's strict Docker parsers."""
    if type(observation_timeout) not in (int, float) or not 0 < observation_timeout <= 10:
        raise ValueError("observation_timeout must be positive and at most 10 seconds")
    if type(max_oneoffs) is not int or not 1 <= max_oneoffs <= 2:
        raise ValueError("max_oneoffs must be 1 or 2")

    class ObservationDocker(launcher.Docker):
        def __init__(self):
            super().__init__(runner=docker.run, timeout=docker.timeout)

        def call(self, argv, timeout=None):
            argv = list(argv)
            if _observation(argv):
                timeout = min(observation_timeout, timeout or self.timeout)
            return docker.call(argv, timeout=timeout)

        def stop(self, name, grace):
            return docker.stop(name, grace)

        def remove(self, name):
            return docker.remove(name)

        def oneoff_containers(self, project):
            proc = self.call([
                "docker", "ps", "-a", "-q", "--no-trunc",
                "--filter", "label=" + launcher.COMPOSE_PROJECT_LABEL + "=" + project,
                "--filter", "label=" + launcher.COMPOSE_ONEOFF_LABEL + "=True"])
            if proc.returncode != 0:
                raise launcher.DockerError(
                    f"docker ps exited {proc.returncode}: {proc.stderr.strip()[:300]}")
            ids = proc.stdout.split()
            if not all(launcher.CONTAINER_ID_RE.match(value) for value in ids):
                raise launcher.DockerError(
                    f"docker ps returned unexpected output: {proc.stdout.strip()[:300]!r}")
            # Count all project one-offs, before bulk inspect or any reap. No
            # eligibility assumption or automatic removal can reduce this count.
            if len(ids) > max_oneoffs:
                raise launcher.DockerError(
                    f"AIR02 project one-off count {len(ids)} exceeds observation bound {max_oneoffs}")
            return self.inspect(ids)

    return ObservationDocker()
