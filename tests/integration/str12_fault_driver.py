"""Test-only genuine SIGKILL after a synchronous Iceberg commit, before callback return.

No production hooks. Run with spark-submit, an isolated --checkpoint-dir and
STR12_CRASH_TABLE. Failure is injected only into the selected table's write.
"""
import os
import runpy
import signal
import sys

from pyspark.sql import SparkSession
from pyspark.sql.readwriter import DataFrameWriterV2


def crash(table):
    print("STR12_AFTER_COMMIT " + table, flush=True)
    os.kill(os.getpid(), signal.SIGKILL)


def main():
    target = os.environ["STR12_CRASH_TABLE"]
    if "str12test_" not in target or "--checkpoint-dir" not in sys.argv:
        raise SystemExit("fault driver requires an isolated STR-12 table and checkpoint")
    module = sys.argv.pop(1)
    if module not in ("streaming.jobs.gbfs_history", "streaming.jobs.silver_status",
                      "streaming.jobs.silver_information"):
        raise SystemExit("unsupported fault target")
    if module == "streaming.jobs.gbfs_history":
        if "--available-now" not in sys.argv or "--feed" not in sys.argv:
            raise SystemExit("Bronze fault requires one available-now feed")
        feed = sys.argv[sys.argv.index("--feed") + 1]
        variable = {"status": "BRONZE_STATUS_TABLE", "information": "BRONZE_INFORMATION_TABLE"}.get(feed)
        if variable is None or os.environ.get(variable) != target:
            raise SystemExit("Bronze fault table does not match its single feed")
    append = DataFrameWriterV2.append
    sql = SparkSession.sql

    def append_then_crash(writer):
        result = append(writer)
        # This driver starts exactly one Bronze feed/table, selected by the harness.
        if module == "streaming.jobs.gbfs_history":
            crash(target)
        return result

    def sql_then_crash(session, query, *args, **kwargs):
        result = sql(session, query, *args, **kwargs)
        if query.lstrip().upper().startswith("MERGE INTO " + target.upper() + " "):
            result.collect()  # force command completion before the SIGKILL
            crash(target)
        return result

    DataFrameWriterV2.append = append_then_crash
    SparkSession.sql = sql_then_crash
    runpy.run_module(module, run_name="__main__")


if __name__ == "__main__":
    main()
