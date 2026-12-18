#!/usr/bin/env python3
"""BAT-12: invariant and fingerprint checks on lakehouse.silver.* through Trino.

Read-only. Works on the dev stack or an isolated project:
  python3 tests/integration/bat12_silver_invariants.py
  python3 tests/integration/bat12_silver_invariants.py --project citibike-silver-itest
  python3 tests/integration/bat12_silver_invariants.py --fingerprint
"""
import argparse
import csv
import io
import subprocess
import sys

BUCKETS = 32  # exact uniqueness check in hash buckets, within Trino's 512 MB per node
VALID = "('OK','ENDED_BEFORE_STARTED','UNCERTAIN','UNPARSABLE')"


def trino(sql, project=None):
    cmd = ["docker", "compose"]
    if project:
        cmd += ["-p", project]
    cmd += ["exec", "-T", "trino", "trino", "--output-format", "CSV_UNQUOTED", "--execute", sql]
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode != 0:
        raise SystemExit(f"query failed: {sql}\n{out.stdout}{out.stderr}")
    return list(csv.reader(io.StringIO(out.stdout)))


def scalar(sql, project):
    return int(trino(sql, project)[0][0])


def fingerprint(project):
    row = trino("SELECT count(*), checksum(ride_id), checksum(record_hash) "
                "FROM iceberg.silver.trips", project)[0]
    print(f"silver rows={row[0]} checksum(ride_id)={row[1]} checksum(record_hash)={row[2]}")


def invariants(project):
    results = []

    def check(name, ok, detail=""):
        results.append(ok)
        print("PASS" if ok else "FAIL", name, detail)

    silver = scalar("SELECT count(*) FROM iceberg.silver.trips", project)
    audit_rows = scalar("SELECT count(*) FROM iceberg.silver.trips_conflict_audit", project)
    audit_ids = scalar("SELECT count(DISTINCT ride_id) FROM iceberg.silver.trips_conflict_audit", project)

    check("silver is not empty", silver > 0, f"({silver} rows)")
    check("each conflicting ride_id has >= 2 audit rows", audit_rows >= 2 * audit_ids,
          f"({audit_rows} rows / {audit_ids} ids)")
    check("no audit row without row_number",
          scalar("SELECT count(*) FROM iceberg.silver.trips_conflict_audit "
                 "WHERE row_number IS NULL", project) == 0)
    check("every audit row is EXCLUDED_FROM_SILVER",
          scalar("SELECT count(*) FROM iceberg.silver.trips_conflict_audit "
                 "WHERE resolution_status <> 'EXCLUDED_FROM_SILVER'", project) == 0)
    check("every silver row has a known trip_validity",
          scalar(f"SELECT count(*) FROM iceberg.silver.trips "
                 f"WHERE trip_validity IS NULL OR trip_validity NOT IN {VALID}", project) == 0)
    check("no conflicting ride_id is kept in silver",
          scalar("SELECT count(*) FROM iceberg.silver.trips s "
                 "WHERE EXISTS (SELECT 1 FROM iceberg.silver.trips_conflict_audit a "
                 "WHERE a.ride_id = s.ride_id)", project) == 0)

    total = dupes = 0
    for k in range(BUCKETS):
        pred = f"bitwise_and(from_big_endian_64(xxhash64(to_utf8(ride_id))), {BUCKETS - 1}) = {k}"
        c, d = (int(x) for x in trino(
            f"SELECT count(*), count(DISTINCT ride_id) FROM iceberg.silver.trips WHERE {pred}",
            project)[0])
        total += c
        dupes += c - d
    check("silver ride_id is unique (exact, by hash bucket)",
          dupes == 0 and total == silver, f"(duplicates={dupes}, rows checked={total})")

    print("ALL PASS" if all(results) else "SOME CHECKS FAILED")
    return 0 if all(results) else 1


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--project", help="compose project name; default is the dev stack")
    p.add_argument("--fingerprint", action="store_true")
    args = p.parse_args()
    if args.fingerprint:
        fingerprint(args.project)
    else:
        sys.exit(invariants(args.project))
