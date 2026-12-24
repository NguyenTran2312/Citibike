# AIR-02 Airflow validation

This directory contains tests that import the actual Airflow **2.10.5** runtime
on Python **3.11**, including DAG/operator behavior and temporary SQLite metadata.
They run as a separate mandatory CI job in
[`.github/workflows/air02.yml`](../../.github/workflows/air02.yml).
An empty suite, any skipped test, import failure, or failing assertion fails the job.
These tests must not substitute fake Airflow modules or skip when Airflow is absent.

Pure Python contracts, launcher, resource, and HTTP tests remain in `tests/unit`
and retain the existing bare Python CI discovery command. Spark tests remain in
`tests/batch` and `tests/streaming`, using the existing pinned Spark image and
Iceberg dependencies.

Run the Airflow validation from the repository root on a Docker development host:

```bash
docker build -f infra/airflow/Dockerfile -t citibike/airflow:air02-ci .

docker run --rm -i \
  --network none --read-only --tmpfs /tmp:rw,nosuid,nodev,mode=1777 \
  --memory 2g --cpus 2 \
  --mount "type=bind,source=$PWD,target=/candidate,readonly" \
  --workdir /candidate \
  --env PYTHONDONTWRITEBYTECODE=1 \
  --env PYTHONPATH=/candidate/infra/airflow/launcher:/candidate \
  --env AIRFLOW_HOME=/tmp/airflow \
  --env AIRFLOW__CORE__EXECUTOR=SequentialExecutor \
  --env AIRFLOW__CORE__UNIT_TEST_MODE=True \
  --env AIRFLOW__CORE__LOAD_EXAMPLES=False \
  --env AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow.db \
  --entrypoint python3 citibike/airflow:air02-ci -B - <<'PY'
import ast
import pathlib
import sys
import unittest

for root in ("infra/airflow", "tests/airflow"):
    for path in sorted(pathlib.Path(root).rglob("*.py")):
        ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
result = unittest.TextTestRunner(verbosity=2).run(
    unittest.defaultTestLoader.discover("tests/airflow"))
print("run:", result.testsRun, "skipped:", len(result.skipped))
sys.exit(0 if result.wasSuccessful() and result.testsRun > 0 and not result.skipped else 1)
PY
```

The build uses the existing `infra/airflow/Dockerfile`, with Airflow 2.10.5 and
its pinned Docker CLI stage. The test container has no Docker socket, no external
network, a read-only root filesystem and repository, and writable temporary
storage under `/tmp`. Metadata tests initialize their own SQLite database there;
the database disappears with the container. No shared Airflow metadata, services,
or data are used.

For the existing pure Python suite, with its normal development dependencies:

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. python3 -B - <<'PY'
import sys
import unittest

result = unittest.TextTestRunner(verbosity=2).run(
    unittest.defaultTestLoader.discover("tests/unit"))
print("run:", result.testsRun, "skipped:", len(result.skipped))
sys.exit(0 if result.wasSuccessful() and result.testsRun > 0 and not result.skipped else 1)
PY

# Same pinned Ruff version and rules as the existing ci.yml lint job:
ruff check --select E9,F63,F7,F82 .
```

These commands validate source and tests during development. Passing them does
not establish Spark/Iceberg/Trino capability, final resource admission, scheduler
recovery, or real-data acceptance, and does not activate a DAG or launch a stack.
