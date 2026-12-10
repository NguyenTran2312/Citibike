"""K1 integration: run the Silver job and SIGKILL the driver between its two commits.

Submitted like batch/jobs/trips_silver.py (tests/integration/bat_silver_e2e.sh). The
audit commit (1/2) has returned when the process dies; silver.trips (2/2) is never
written and no Python cleanup runs. Usage: silver_crash.py <run_id>
"""
import os
import signal
import sys

from batch.jobs import trips_silver as job


def main():
    spark = job.create_spark_session("citibike-trips-silver-crash")
    job.configure(spark)

    def die():
        print("audit committed; killing the driver before the silver.trips commit", flush=True)
        os.kill(os.getpid(), signal.SIGKILL)

    job.run_silver(spark, job.parse_args([]).raw_root.rstrip("/"), run_id=sys.argv[1], after_audit_commit=die)
    print("NOT REACHED", flush=True)
    return 2


if __name__ == "__main__":
    sys.exit(main())
