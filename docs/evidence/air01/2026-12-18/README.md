# AIR-01 — final targeted remediation (2026-12-18)

Local implementation and Gates A/B/C completed. Recommended next step: focused independent
acceptance review. D11/D12 remain **pending Project Owner confirmation**; this is not PR or merge authorization.
All results below are fresh for the final code candidate, not carried forward from the failed prior review.

Branch `infra/air-01-poc`, HEAD `7a5e65f666f8462b73a461ed1c99a2ad0d156ef3` plus uncommitted remediation.
[Source identity](source-identity.json); exact before/final all-file manifests are in the external package.

| Finding | Correction | Evidence | Status |
|---|---|---|---|
| N1 | Failed/uncertain prior-attempt removal blocks replacement; lock/stop mechanisms retained | [Controlled real-container race](retry-race.json); launcher regression tests | RESOLVED |
| N2 | Unique Docker cidfile proves ownership; cleanup uses exact ID, including partial setup; refusal does not mutate | Four executable-fake ownership regressions in `tests/unit/test_air01_daemon_ownership.py` | RESOLVED |
| N3 | Measure actual SIGTERM→SIGKILL grace, retain lifetime cap and verify timeout, exit and stop | [E8 launcher](E8-launcher.txt); [timing](independent-checks.json) | RESOLVED |
| N4 | Project test-image tags; pre-provision inventory retained; job baseline after setup; shared ID checks | [Image isolation](image-isolation.json); [full-run checks](independent-checks.json) | RESOLVED |
| N5 | Historical/interim indexes, inventory, current results and eligible-file manifests repaired | [Checksums](manifest.json); historical indexes below | RESOLVED |

Gate A: retry red→green, four ownership tests, E8 signal tests/real probe,
Compose image propagation, launcher units, syntax, Ruff, whitespace and evidence consistency passed.
Gate B: **135 PASS / 0 FAIL**, exit 0,
1902.063 seconds. All E1–E19 / G1–G7 passed.
Independent event recomputation: 58 started guarded containers,
zero overlaps/unfinished intervals; 55 launcher submissions all used `--no-deps`.
E19 final classifications and container identities are in [independent-checks.json](independent-checks.json).
E8 SIGTERM→SIGKILL: 20.011981 s; lifetime 34.779633 s.

| Regression | Collected | Passed | Failed / errors / skipped / deselected | Seconds |
|---|---|---|---|---|
| launcher-host | 79 | 79 | 0 / 0 / 0 / 0 | 10.793 |
| launcher-airflow | 79 | 79 | 0 / 0 / 0 / 0 | 11.366 |
| unit-full | 292 | 292 | 0 / 0 / 0 / 0 | 19.111 |
| spark-batch | 93 | 93 | 0 / 0 / 0 / 0 | 120.218 |
| spark-streaming | 58 | 58 | 0 / 0 / 0 / 0 | 76.401 |

[Complete integration console](integration-run.txt), [script summary](integration-summary.json),
[regression counts](regression-results.json), [curation provenance](curation.json).
The full unit suite includes launcher, ownership and timing tests; do not sum duplicate launcher runs as unique tests.

## Reproduction and raw evidence

External package: `D:/Citibike/air01-final-targeted-remediation-20261218/`.
It retains exact commands (`commands.jsonl`, `run_full_suite.py`, `post_regressions.py`), runtime/dependency
records, full raw Docker events, per-step logs, archived Airflow logs, source manifests and checksums.
The failed 127/2 review run remains intact at `D:/Citibike/air01-post-remediation-verification-20261218/`.
No raw historical log was removed or rewritten. This package selects only concise evidence for Git eligibility.

Use the exact candidate, prepared local images, a fresh project ending in `-itest`, free test ports,
no other active harness and fresh output directories. Safely copy reusable JAR caches into the new
project volume with the source mounted read-only. Test images use `<project>/python:air01`,
`<project>/spark:air01`, `<project>/airflow:air01`; shared development image IDs must remain unchanged.

```bash
python3 -B -m unittest tests.unit.test_air01_launcher tests.unit.test_air01_daemon_ownership tests.unit.test_air01_events -v
python3 -B tests/integration/air01_retry_race.py --out /tmp/air01-retry-fresh --project citibike-air01-retry-fresh-itest
COMPOSE_PROJECT_NAME=citibike-air01-fresh-itest AIR01_LOG_DIR=/tmp/air01-full-fresh bash tests/integration/air01_launcher_e2e.sh
```

For Gate C, use the repository unittest discovery commands in the recorded container environments:
`tests/unit`, `tests/batch`, `tests/streaming`. Batch/streaming use real local Spark; the Batch catalog is temporary,
and its Iceberg JAR is mounted read-only from the copied cache. DAG import, both Compose configurations,
Ruff `E9,F63,F7,F82`, shell/Python syntax and `git diff --check` are also recorded.

## Supported boundary and owner decisions

Local Compose and a single Airflow scheduler; the Docker socket remains trusted/root-equivalent access.
Manual submissions racing the launcher, multi-host/scheduler locking and production performance are outside
the documented protection boundary. No AIR-02 implementation, architecture change or new acceptance criterion.
The retry race uses real Docker containers and a controlled start transition with an idle Spark stub.
Ownership negative tests use a fake CLI and never touch another user's actual resource.

Exact ADR wording, still pending:

| Decision | Exact wording |
|---|---|
| D11 | *(remediation F3)* Khóa `flock` trong container scheduler, giữ từ preflight tới khi container mới đã chạy: các launcher của mọi DAG không thể cùng qua preflight. Không thêm hạ tầng |
| D12 | *(remediation F1/F2)* Fail closed: trạng thái Docker không xác định không bao giờ được coi là "không có container". Nó chặn launch và không bao giờ xác nhận đã dừng; không lỗi nào thoát ra thành traceback |

[Original historical PoC](../2026-12-15/README.md) · [First remediation history](../2026-12-16/README.md).
