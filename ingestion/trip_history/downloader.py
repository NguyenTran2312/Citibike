from __future__ import annotations

import http.client
import os
import re
import shutil
import socket
import string
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, Optional

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from ingestion.trip_history.manifest import (
    TripManifest,
    compute_sha256,
    inspect_and_extract_zip,
)

def get_candidate_temp_roots() -> list[Path]:
    candidates: list[Path] = []

    # Explicit override always wins if it exists.
    custom_tmp = os.getenv("TMP_DIR")
    if custom_tmp:
        candidates.append(Path(custom_tmp))

    # Windows drives: C:\, D:\, E:\, ...
    if os.name == "nt":
        for letter in string.ascii_uppercase:
            drive = Path(f"{letter}:/")
            if drive.exists():
                candidates.append(drive)

    # Linux/macOS common locations.
    for path in (Path("/tmp"), Path("/var/tmp"), Path.home()):
        candidates.append(path)

    # Remove duplicates while preserving order.
    return list(dict.fromkeys(candidates))


def choose_temp_root(min_free_bytes: int = 10 * 1024**3) -> Path:
    """Choose the writable candidate directory with the most free space."""
    candidates = get_candidate_temp_roots()
    usable: list[tuple[int, Path]] = []

    for candidate in candidates:
        try:
            candidate.mkdir(parents=True, exist_ok=True)

            # Verify the process can actually create files there.
            probe = candidate / ".citibike_downloader_write_test"
            probe.touch()
            probe.unlink()

            free_bytes = shutil.disk_usage(candidate).free
            usable.append((free_bytes, candidate))
        except (OSError, PermissionError):
            continue

    if not usable:
        raise RuntimeError("No writable temporary directory found.")

    # Prefer TMP_DIR if it is usable and has enough space.
    custom_tmp = os.getenv("TMP_DIR")
    if custom_tmp:
        custom_path = Path(custom_tmp)
        for free_bytes, candidate in usable:
            if candidate == custom_path and free_bytes >= min_free_bytes:
                return candidate

    free_bytes, best = max(usable, key=lambda item: item[0])

    if free_bytes < min_free_bytes:
        raise RuntimeError(
            f"Insufficient temporary disk space: best candidate {best} has "
            f"{free_bytes / 1024**3:.2f} GiB free; need at least "
            f"{min_free_bytes / 1024**3:.2f} GiB."
        )

    return best


BUCKET_LIST_URL = os.getenv("TRIP_LIST_URL", "https://s3.amazonaws.com/tripdata/")
DEFAULT_BASE_URL = os.getenv("TRIP_BASE_URL", "https://s3.amazonaws.com/tripdata").rstrip("/")
USER_AGENT = "citibike-downloader/1.0"

# Bounded retries for transient network/service failures (BAT-05).
HTTP_ATTEMPTS = int(os.getenv("TRIP_HTTP_ATTEMPTS", "4"))
HTTP_BACKOFF_SECONDS = float(os.getenv("TRIP_HTTP_BACKOFF_SECONDS", "5"))
HTTP_MAX_BACKOFF_SECONDS = 60.0
HTTP_TIMEOUT_SECONDS = float(os.getenv("TRIP_HTTP_TIMEOUT_SECONDS", "300"))
TRANSIENT_HTTP_CODES = frozenset({408, 425, 429, 500, 502, 503, 504})


class TransientDownloadError(Exception):
    """A transfer that may succeed if repeated (for example a short body)."""


class MonthUnavailableError(Exception):
    """The source has no NYC archive for a requested month."""


def is_transient(exc: BaseException) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in TRANSIENT_HTTP_CODES
    return isinstance(
        exc,
        (
            TransientDownloadError,
            urllib.error.URLError,  # connection refused/reset, DNS, wrapped timeouts
            socket.timeout,
            TimeoutError,
            ConnectionError,
            http.client.IncompleteRead,
            http.client.RemoteDisconnected,
        ),
    )


def with_retries(
    fn: Callable[[], object],
    what: str,
    attempts: int = HTTP_ATTEMPTS,
    backoff_seconds: float = HTTP_BACKOFF_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
):
    """Call fn, retrying transient failures with exponential backoff.

    Deterministic failures (HTTP 404, invalid ZIP, schema errors) are raised on
    the first attempt; the last transient failure is raised after `attempts`.
    """
    attempts = max(1, attempts)
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if not is_transient(exc) or attempt == attempts:
                raise
            delay = min(HTTP_MAX_BACKOFF_SECONDS, backoff_seconds * 2 ** (attempt - 1))
            print(f"{what}: attempt {attempt}/{attempts} failed ({exc!r}); retrying in {delay:.1f}s")
            sleep(delay)
    raise AssertionError("unreachable")


def get_s3_client():
    endpoint = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
    access_key = os.getenv("AWS_ACCESS_KEY_ID", "citibike")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "citibike-local-secret")
    region = os.getenv("AWS_REGION", "us-east-1")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
        ),
    )


def iter_months(start_ym: str, end_ym: str) -> list[str]:
    start_dt = datetime.strptime(start_ym, "%Y-%m")
    end_dt = datetime.strptime(end_ym, "%Y-%m")
    if start_dt > end_dt:
        raise ValueError(f"TRIP_START_MONTH ({start_ym}) > TRIP_END_MONTH ({end_ym})")

    months: list[str] = []
    year, month = start_dt.year, start_dt.month
    while (year, month) <= (end_dt.year, end_dt.month):
        months.append(f"{year:04d}-{month:02d}")
        if month == 12:
            year += 1
            month = 1
        else:
            month += 1
    return months


@dataclass(frozen=True)
class RemoteObject:
    """One key of the public tripdata bucket listing."""

    key: str
    size: Optional[int] = None
    etag: str = ""
    last_modified: str = ""


def _xml_text(elem, name: str, ns: dict) -> str:
    child = elem.find(f"s3:{name}", ns)
    if child is None:
        child = elem.find(name)
    return (child.text or "").strip() if child is not None else ""


def _fetch_bytes(url: str, timeout: float) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def list_remote_tripdata(
    list_url: str = BUCKET_LIST_URL, max_pages: int = 100, **retry_kwargs
) -> Dict[str, RemoteObject]:
    """All keys of the public bucket (follows IsTruncated/NextMarker pages)."""
    ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
    objects: Dict[str, RemoteObject] = {}
    marker = ""
    for _ in range(max_pages):
        url = list_url
        if marker:
            url += ("&" if "?" in url else "?") + "marker=" + urllib.parse.quote(marker, safe="")
        xml_bytes = with_retries(lambda: _fetch_bytes(url, 60), f"list {url}", **retry_kwargs)
        root = ET.fromstring(xml_bytes)
        contents = root.findall(".//s3:Contents", ns) or root.findall(".//Contents")
        last_key = ""
        for elem in contents:
            key = _xml_text(elem, "Key", ns)
            if not key:
                continue
            size_text = _xml_text(elem, "Size", ns)
            objects[key] = RemoteObject(
                key=key,
                size=int(size_text) if size_text.isdigit() else None,
                etag=_xml_text(elem, "ETag", ns).strip('"'),
                last_modified=_xml_text(elem, "LastModified", ns),
            )
            last_key = key
        if _xml_text(root, "IsTruncated", ns).lower() != "true":
            return objects
        marker = _xml_text(root, "NextMarker", ns) or last_key
        if not marker:
            raise RuntimeError(f"{list_url}: truncated listing without a marker")
    raise RuntimeError(f"{list_url}: listing exceeded {max_pages} pages")


def list_remote_tripdata_keys(list_url: str = BUCKET_LIST_URL) -> list[str]:
    return sorted(list_remote_tripdata(list_url))


def resolve_archive_for_month(ym: str, available: Dict[str, RemoteObject]) -> tuple[str, RemoteObject]:
    """The NYC archive for one month. Jersey City (JC-*) archives are never used."""
    compact = ym.replace("-", "")
    # Exact NYC names only, in order of preference; never a JC- archive.
    for cand in (f"{compact}-citibike-tripdata.zip", f"{compact}-citibike-tripdata.csv.zip"):
        if cand in available:
            encoded = urllib.parse.quote(cand, safe="")
            return f"{DEFAULT_BASE_URL}/{encoded}", available[cand]
    raise MonthUnavailableError(f"No NYC archive {compact}-citibike-tripdata.zip in the tripdata bucket for {ym}")


def resolve_archive_url_for_month(ym: str, available_keys) -> tuple[str, str]:
    available = available_keys if isinstance(available_keys, dict) else {
        k: RemoteObject(key=k) for k in available_keys
    }
    url, obj = resolve_archive_for_month(ym, available)
    return url, obj.key


def download_to_file(url: str, dest_path: Path, timeout: float = HTTP_TIMEOUT_SECONDS) -> int:
    """One HTTP GET into dest_path via a .part file. Returns the byte count.

    A body shorter or longer than a supplied Content-Length is a transient
    failure; dest_path is only replaced by a complete transfer.
    """
    part_path = dest_path.with_suffix(dest_path.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp, part_path.open("wb") as out:
            expected = resp.headers.get("Content-Length")
            received = 0
            while True:
                chunk = resp.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
                received += len(chunk)
        if expected is not None and expected.strip().isdigit() and received != int(expected):
            raise TransientDownloadError(
                f"{url}: received {received} bytes, Content-Length was {expected}"
            )
        part_path.replace(dest_path)
        return received
    except BaseException:
        if part_path.exists():
            part_path.unlink()
        raise


def fetch_archive(url: str, dest_path: Path, **retry_kwargs) -> int:
    """download_to_file with bounded retries for transient failures."""
    return with_retries(lambda: download_to_file(url, dest_path), f"download {url}", **retry_kwargs)


def s3_object_exists(s3, bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def load_existing_manifest(s3, bucket: str, key: str) -> TripManifest | None:
    if not s3_object_exists(s3, bucket, key):
        return None
    obj = s3.get_object(Bucket=bucket, Key=key)
    raw_text = obj["Body"].read().decode("utf-8")
    return TripManifest.from_json(raw_text)


def staged_csvs_exist(s3, bucket: str, staging_prefix: str, csv_names: list[str]) -> bool:
    if not csv_names:
        return False
    return all(
        s3_object_exists(s3, bucket, f"{staging_prefix}/{name}")
        for name in csv_names
    )


def process_month(
    s3,
    bucket: str,
    ym: str,
    available_keys,
    work_root: Path,
    fetch: Callable[[str, Path], int] = fetch_archive,
) -> None:
    year, month = ym.split("-")
    raw_prefix = f"trip_history/nyc/year={year}/month={month}"
    manifest_key = f"{raw_prefix}/manifest.json"

    source_url, archive_name = resolve_archive_url_for_month(ym, available_keys)
    zip_key = f"{raw_prefix}/{archive_name}"
    staging_prefix = f"trip_history/staging/{ym}"

    month_tmp = work_root / ym
    if month_tmp.exists():
        shutil.rmtree(month_tmp)
    month_tmp.mkdir(parents=True, exist_ok=True)
    local_zip = month_tmp / archive_name

    try:
        existing_manifest = load_existing_manifest(s3, bucket, manifest_key)
        zip_in_s3 = s3_object_exists(s3, bucket, zip_key)
        expected_csvs = (
            [m.member_name for m in existing_manifest.csv_members]
            if existing_manifest
            else []
        )

        if (
            existing_manifest
            and existing_manifest.status == "staged"
            and zip_in_s3
            and staged_csvs_exist(s3, bucket, staging_prefix, expected_csvs)
        ):
            print(f"[{ym}] Already staged (sha256={existing_manifest.sha256[:12]}...), skipping download.")
            return

        print(f"[{ym}] Downloading {source_url} ...")
        fetch(source_url, local_zip)
        local_sha = compute_sha256(local_zip)

        if existing_manifest and existing_manifest.sha256 == local_sha and zip_in_s3:
            print(f"[{ym}] SHA-256 matches existing manifest; ensuring staging CSVs are present.")
        else:
            s3.upload_file(str(local_zip), bucket, zip_key)
            print(f"[{ym}] Uploaded raw archive -> s3://{bucket}/{zip_key}")

        manifest, extracted_csvs = inspect_and_extract_zip(
            zip_path=local_zip,
            extract_dir=month_tmp / "extracted",
            source_url=source_url,
            month=ym,
        )

        for csv_path in extracted_csvs:
            staging_key = f"{staging_prefix}/{csv_path.name}"
            s3.upload_file(str(csv_path), bucket, staging_key)
            print(f"[{ym}] Uploaded staging CSV -> s3://{bucket}/{staging_key}")

        s3.put_object(
            Bucket=bucket,
            Key=manifest_key,
            Body=manifest.to_json().encode("utf-8"),
            ContentType="application/json",
        )
        print(f"[{ym}] Wrote manifest -> s3://{bucket}/{manifest_key}")
    finally:
        shutil.rmtree(month_tmp, ignore_errors=True)


def main() -> int:
    """Stage every requested month; exit status 1 if any month failed."""
    start_month = os.getenv("TRIP_START_MONTH", "2026-01")
    end_month = os.getenv("TRIP_END_MONTH", "2026-10")
    raw_bucket = os.getenv("RAW_BUCKET", "raw")

    months = iter_months(start_month, end_month)
    s3 = get_s3_client()
    try:
        available = list_remote_tripdata()
    except Exception as exc:
        print(f"FAILED: cannot list the tripdata bucket: {exc!r}")
        return 1

    base_dir = choose_temp_root(min_free_bytes=10 * 1024**3)

    print(f"Using temporary directory: {base_dir}")
    tmp_base = Path(tempfile.mkdtemp(prefix="citibike_trips_", dir=base_dir))

    failures: Dict[str, str] = {}
    try:
        for ym in months:
            try:
                process_month(s3, raw_bucket, ym, available, tmp_base)
            except Exception as exc:
                failures[ym] = f"{type(exc).__name__}: {exc}"
                print(f"[{ym}] FAILED: {failures[ym]}")
    finally:
        shutil.rmtree(tmp_base, ignore_errors=True)

    if failures:
        print(f"FAILED {len(failures)}/{len(months)} months: {', '.join(sorted(failures))}")
        return 1
    print(f"OK: {len(months)} months staged or verified ({months[0]} .. {months[-1]})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
