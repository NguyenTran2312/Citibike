"""AIR-01 probe job: a deterministic one-off container for the launcher experiments.

Runs as service air01-probe (tests/integration/air01.compose.yml) under tini (init: true), like
the real jobs. AIR01_SCENARIO: exit0 | exit1 | exit99 | exit137 | sleep | ignore-term.
"""
import os
import signal
import sys
import time

scenario = os.environ.get("AIR01_SCENARIO", "")
job_id = os.environ.get("CITIBIKE_JOB_ID", "?")
print(f"AIR01_PROBE start scenario={scenario} job_id={job_id} pid={os.getpid()}", flush=True)
print(f"AIR01_PROBE stderr line scenario={scenario}", file=sys.stderr, flush=True)

if scenario.startswith("exit"):
    code = int(scenario[4:])
    print(f"AIR01_PROBE exiting {code}", flush=True)
    sys.exit(code)

if scenario == "ignore-term":
    signal.signal(signal.SIGTERM, lambda signum, frame: print("AIR01_PROBE SIGTERM ignored", flush=True))
elif scenario == "sleep":
    def on_term(signum, frame):
        print("AIR01_PROBE SIGTERM received, exiting 143", flush=True)
        sys.exit(143)
    signal.signal(signal.SIGTERM, on_term)
else:
    print(f"AIR01_PROBE unknown scenario {scenario!r}", flush=True)
    sys.exit(3)

for i in range(600):
    print(f"AIR01_PROBE heartbeat {i}", flush=True)
    time.sleep(1)
print("AIR01_PROBE finished without being stopped", flush=True)
