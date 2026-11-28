"""MinIO checks for tests/integration/bat_bronze_e2e.sh; runs inside trip-downloader (boto3).

  python -m tests.integration.bat_e2e_check staging <YYYY-MM>   print manifest summary; staging == manifest
  python -m tests.integration.bat_e2e_check corrupt <YYYY-MM>   overwrite the first staged CSV
"""
import json
import sys

from ingestion.trip_history import downloader as d
from ingestion.trip_history.manifest import TripManifest

BUCKET = "raw"


def manifest(s3, ym):
    y, m = ym.split("-")
    body = s3.get_object(Bucket=BUCKET, Key=f"trip_history/nyc/year={y}/month={m}/manifest.json")["Body"].read()
    return TripManifest.from_json(body.decode())


def staging(ym):
    s3 = d.get_s3_client()
    man = manifest(s3, ym)
    keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=f"trip_history/staging/{ym}/").get("Contents", []))
    listed = sorted(c.staged_key for c in man.csv_members)
    problems = d.verify_stored_month(s3, BUCKET, man, content=True)
    print(json.dumps({"month": ym, "status": man.status, "generation": man.generation,
                      "total_records": man.total_records, "files": sorted(c.source_file for c in man.csv_members),
                      "staging_keys": keys, "problems": problems}))
    ok = man.status == "ready" and keys == listed and not problems
    return 0 if ok else 1


def corrupt(ym):
    s3 = d.get_s3_client()
    key = manifest(s3, ym).csv_members[0].staged_key
    s3.put_object(Bucket=BUCKET, Key=key, Body=b"ride_id\nCORRUPT\n")
    print(f"overwrote s3://{BUCKET}/{key}")
    return 0


if __name__ == "__main__":
    sys.exit({"staging": staging, "corrupt": corrupt}[sys.argv[1]](sys.argv[2]))
