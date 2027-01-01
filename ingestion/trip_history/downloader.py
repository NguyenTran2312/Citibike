from __future__ import annotations

import argparse
import hashlib
import http.client
import os
import re
import shutil
import socket
import ssl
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
from typing import Callable, Dict, List, Optional

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from ingestion.trip_history import legacy
from ingestion.trip_history.manifest import (
    MANIFEST_VERSION,
    STATUS_READY,
    STATUS_STAGING,
    TripManifest,
    extract_month_archive,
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

# Years up to 2023 are published as one ZIP per year. From 2020 it holds one ZIP
# per month with the 13 contract fields; 2013 to 2019 hold CSVs with other columns and
# no ride_id, which legacy.py converts.
FIRST_YEAR_WITH_CONTRACT_COLUMNS = 2020

# Bounded retries for transient network/service failures (BAT-05).
HTTP_ATTEMPTS = int(os.getenv("TRIP_HTTP_ATTEMPTS", "4"))
HTTP_BACKOFF_SECONDS = float(os.getenv("TRIP_HTTP_BACKOFF_SECONDS", "5"))
HTTP_MAX_BACKOFF_SECONDS = 60.0
HTTP_TIMEOUT_SECONDS = float(os.getenv("TRIP_HTTP_TIMEOUT_SECONDS", "300"))
DOWNLOAD_CHUNK_BYTES = 256 * 1024
RESUME_PROGRESS_BYTES = 1024 * 1024  # new data that makes a broken-off attempt free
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
            ssl.SSLError,  # connection corrupted during the body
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


def is_legacy_month(ym: str) -> bool:
    return int(ym[:4]) < FIRST_YEAR_WITH_CONTRACT_COLUMNS


def yearly_archive_name(ym: str) -> str:
    return f"{ym[:4]}-citibike-tripdata.zip"


def resolve_archive_for_month(ym: str, available: Dict[str, RemoteObject]) -> tuple[str, RemoteObject]:
    """The NYC archive for one month: its own ZIP, or else the year's ZIP that contains it.

    Jersey City (JC-*) archives are never used.
    """
    compact = ym.replace("-", "")
    # Exact NYC names only, in order of preference; never a JC- archive.
    for cand in (f"{compact}-citibike-tripdata.zip", f"{compact}-citibike-tripdata.csv.zip"):
        if cand in available:
            encoded = urllib.parse.quote(cand, safe="")
            return f"{DEFAULT_BASE_URL}/{encoded}", available[cand]
    yearly = yearly_archive_name(ym)
    if yearly in available:
        return f"{DEFAULT_BASE_URL}/{yearly}", available[yearly]
    raise MonthUnavailableError(f"No NYC archive {compact}-citibike-tripdata.zip in the tripdata bucket for {ym}")


def resolve_archive_url_for_month(ym: str, available_keys) -> tuple[str, str]:
    available = available_keys if isinstance(available_keys, dict) else {
        k: RemoteObject(key=k) for k in available_keys
    }
    url, obj = resolve_archive_for_month(ym, available)
    return url, obj.key


def part_file(dest_path: Path) -> Path:
    return dest_path.with_suffix(dest_path.suffix + ".part")


def download_to_file(
    url: str,
    dest_path: Path,
    timeout: float = HTTP_TIMEOUT_SECONDS,
    expected_size: Optional[int] = None,
    resume: Optional[Dict[str, str]] = None,
) -> int:
    """One HTTP GET into dest_path via a .part file. Returns the file's size.

    A body whose length differs from a supplied Content-Length, or from
    expected_size (the size in the bucket listing), is a transient failure;
    dest_path is only replaced by a complete transfer.

    resume is state shared by the attempts of one download. With it, a body that breaks
    off keeps its .part file, and the next attempt asks only for the rest, on condition
    that the ETag is unchanged (If-Range). The caller removes a .part file left behind.
    """
    part_path = part_file(dest_path)
    headers = {"User-Agent": USER_AGENT}
    offset = 0
    if resume and resume.get("etag") and part_path.exists():
        offset = part_path.stat().st_size
    if offset:
        headers.update({"Range": f"bytes={offset}-", "If-Range": resume["etag"]})
    keep_part = bool(offset)  # a request that fails before its body leaves the earlier part
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as resp:
            if offset and resp.status != 206:
                offset = 0  # the file changed, or the server ignores ranges: this is the whole body
            elif offset and not (resp.headers.get("Content-Range") or "").startswith(f"bytes {offset}-"):
                keep_part = False
                raise TransientDownloadError(
                    f"{url}: asked for bytes from {offset}, got {resp.headers.get('Content-Range')!r}"
                )
            if resume is not None:
                etag = resp.headers.get("ETag") or ""
                resume["etag"] = etag if etag.startswith('"') else ""  # If-Range needs a strong ETag
            expected = resp.headers.get("Content-Length")
            received = 0
            with part_path.open("ab" if offset else "wb") as out:
                keep_part = bool(resume and resume["etag"])
                while True:
                    chunk = resp.read(DOWNLOAD_CHUNK_BYTES)
                    if not chunk:
                        break
                    out.write(chunk)
                    received += len(chunk)
        if expected is not None and expected.strip().isdigit() and received != int(expected):
            keep_part = keep_part and received < int(expected)
            raise TransientDownloadError(
                f"{url}: received {received} bytes, Content-Length was {expected}"
            )
        total = offset + received
        if expected_size is not None and total != expected_size:
            keep_part = False  # complete, but not the listed file
            raise TransientDownloadError(
                f"{url}: received {total} bytes, the bucket listing says {expected_size}"
            )
        part_path.replace(dest_path)
        return total
    except BaseException as exc:
        beyond_end = isinstance(exc, urllib.error.HTTPError) and exc.code == 416 and offset
        if beyond_end or not (keep_part and is_transient(exc)):
            part_path.unlink(missing_ok=True)
        if beyond_end:  # nothing left to ask for, but the transfer never completed: start over
            raise TransientDownloadError(f"{url}: no bytes from {offset}") from exc
        raise


def fetch_archive(url: str, dest_path: Path, expected_size: Optional[int] = None, **retry_kwargs) -> int:
    """download_to_file with bounded retries for transient failures.

    An attempt that breaks off continues where it stopped. It counts against the
    attempts only if it brought less than RESUME_PROGRESS_BYTES of new data, so a
    large archive can finish over a poor connection and the number of requests
    stays bounded by its size.
    """
    part_path = part_file(dest_path)
    resume: Dict[str, str] = {}
    furthest = 0

    def attempt() -> int:
        nonlocal furthest
        while True:
            try:
                return download_to_file(url, dest_path, expected_size=expected_size, resume=resume)
            except Exception as exc:
                size = part_path.stat().st_size if part_path.exists() else 0
                if not is_transient(exc) or size < furthest + RESUME_PROGRESS_BYTES:
                    raise
                furthest = size
                print(f"download {url}: broke off at {size} bytes ({exc!r}); continuing from there")

    part_path.unlink(missing_ok=True)
    try:
        return with_retries(attempt, f"download {url}", **retry_kwargs)
    finally:
        part_path.unlink(missing_ok=True)


def fetch_month_from_year(
    ym: str, url: str, remote: RemoteObject, local_zip: Path, cache_dir: Path, fetch: Callable[..., int]
) -> None:
    """Write the month's ZIP to local_zip, downloading its yearly archive once per run.

    cache_dir keeps only the latest yearly archive, to bound the disk space used.
    Before 2020 the year holds CSVs, not monthly ZIPs: the month's ZIP is built from them.
    """
    cached = cache_dir / remote.key
    if not cached.exists():
        shutil.rmtree(cache_dir, ignore_errors=True)
        cache_dir.mkdir(parents=True)
        fetch(url, cached, remote.size)
    if is_legacy_month(ym):
        legacy.build_month_archive(cached, ym, local_zip)
    else:
        extract_month_archive(cached, local_zip.name, local_zip)


def head_object(s3, bucket: str, key: str) -> Optional[dict]:
    try:
        return s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def s3_object_exists(s3, bucket: str, key: str) -> bool:
    return head_object(s3, bucket, key) is not None


def _etag(head: dict) -> str:
    return str(head.get("ETag", "")).strip('"')


def load_existing_manifest(s3, bucket: str, key: str) -> Optional[TripManifest]:
    """The stored manifest, or None if it is missing or unreadable (then the month is rebuilt)."""
    if not s3_object_exists(s3, bucket, key):
        return None
    obj = s3.get_object(Bucket=bucket, Key=key)
    raw_text = obj["Body"].read().decode("utf-8")
    try:
        return TripManifest.from_json(raw_text)
    except (ValueError, TypeError, KeyError) as exc:
        print(f"WARNING: unreadable manifest s3://{bucket}/{key} ({exc!r}); rebuilding the month")
        return None


def is_ready(manifest: Optional[TripManifest]) -> bool:
    return (
        manifest is not None
        and manifest.manifest_version == MANIFEST_VERSION
        and manifest.status == STATUS_READY
        and bool(manifest.csv_members)
    )


def source_change(manifest: TripManifest, source_url: str, remote: RemoteObject) -> Optional[str]:
    """Why the upstream archive differs from the one in the manifest, or None."""
    if manifest.source_url != source_url:
        return f"source URL changed ({manifest.source_url} -> {source_url})"
    if remote.etag and manifest.source_etag and remote.etag != manifest.source_etag:
        return f"upstream ETag changed ({manifest.source_etag} -> {remote.etag})"
    if remote.size is not None and manifest.source_size is not None and remote.size != manifest.source_size:
        return f"upstream size changed ({manifest.source_size} -> {remote.size})"
    return None


def verify_stored_month(s3, bucket: str, manifest: TripManifest, content: bool = False) -> List[str]:
    """Problems with the raw archive and staged CSVs that the manifest lists.

    Always checks presence, size and the ETag recorded at upload (an object
    replaced through the S3 API gets a new ETag). With content=True each
    object is also read back and its SHA-256 compared with the manifest.
    """
    problems: List[str] = []
    for key, size, sha256, etag in manifest.stored_objects():
        if not key:
            problems.append("manifest lists an object without a key")
            continue
        head = head_object(s3, bucket, key)
        if head is None:
            problems.append(f"{key}: missing")
            continue
        if int(head.get("ContentLength", -1)) != size:
            problems.append(f"{key}: size {head.get('ContentLength')} != manifest {size}")
            continue
        if etag and _etag(head) != etag:
            problems.append(f"{key}: ETag {_etag(head)} != manifest {etag} (object replaced)")
            continue
        if content:
            h = hashlib.sha256()
            body = s3.get_object(Bucket=bucket, Key=key)["Body"]
            for chunk in iter(lambda: body.read(1024 * 1024), b""):
                h.update(chunk)
            if h.hexdigest() != sha256:
                problems.append(f"{key}: SHA-256 {h.hexdigest()[:12]}... != manifest {sha256[:12]}...")
    return problems


def upload_verified(s3, bucket: str, path: Path, key: str) -> str:
    """Upload one file; returns the stored object's ETag after checking its size."""
    s3.upload_file(str(path), bucket, key)
    head = head_object(s3, bucket, key)
    size = path.stat().st_size
    if head is None or int(head.get("ContentLength", -1)) != size:
        raise RuntimeError(f"s3://{bucket}/{key}: stored object does not match the {size}-byte upload")
    return _etag(head)


def put_manifest(s3, bucket: str, key: str, manifest: TripManifest) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=manifest.to_json().encode("utf-8"),
        ContentType="application/json",
    )


def remove_unlisted_staging(s3, bucket: str, month_prefix: str, keep: set) -> int:
    """Delete staged objects of the month that the ready manifest does not list."""
    stale: List[str] = []
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": month_prefix + "/"}
        if token:
            kwargs["ContinuationToken"] = token
        page = s3.list_objects_v2(**kwargs)
        stale.extend(o["Key"] for o in page.get("Contents", []) if o["Key"] not in keep)
        if not page.get("IsTruncated"):
            break
        token = page.get("NextContinuationToken")
    for i in range(0, len(stale), 1000):
        s3.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": k} for k in stale[i:i + 1000]], "Quiet": True},
        )
    return len(stale)


def process_month(
    s3,
    bucket: str,
    ym: str,
    available: Dict[str, RemoteObject],
    work_root: Callable[[], Path],
    fetch: Callable[[str, Path, Optional[int]], int] = fetch_archive,
    refresh: bool = False,
    verify_content: bool = False,
) -> str:
    """Stage one month. Returns 'reused', 'verified' or 'staged'; raises on failure.

    work_root returns the temporary directory; it is called only if the month
    has to be downloaded, so a reused month needs no temporary space.

    Publication protocol (single writer per month):
      1. A ready manifest whose upstream identity is unchanged and whose stored
         objects verify is reused without downloading ('reused').
      2. Otherwise the archive is downloaded and fully verified locally (length,
         ZIP structure and CRCs, CSV header/records) before anything is uploaded.
      3. Identical bytes to the ready month: stored objects are re-verified; if
         they are intact only the source metadata is refreshed ('verified').
      4. CSVs are uploaded under staging/<YYYY-MM>/<generation>/, where the
         generation is derived from the archive SHA-256; the current ready
         manifest stays ready while this happens (its CSVs are in another
         generation). Then the raw ZIP is uploaded to its fixed key and the
         ready manifest is written last. Before any object a ready manifest
         lists is overwritten (the raw ZIP of a changed archive, or the CSVs and
         raw ZIP of a same-generation repair), that manifest is rewritten with
         status 'staging'; if that write fails, nothing is overwritten.
      5. Staged objects not listed by the new manifest are deleted.
    Any failure before step 4 leaves the previous ready month as it was. A
    failure after readiness was withdrawn leaves the month not ready (Bronze
    refuses it) until a rerun publishes a verified manifest. No previous raw
    ZIP version is kept once it has been replaced.
    """
    year, month = ym.split("-")
    raw_prefix = f"trip_history/nyc/year={year}/month={month}"
    manifest_key = f"{raw_prefix}/manifest.json"
    month_staging = f"trip_history/staging/{ym}"

    source_url, remote = resolve_archive_for_month(ym, available)
    from_year = remote.key == yearly_archive_name(ym)
    archive_name = f"{year}{month}-citibike-tripdata.zip" if from_year else remote.key
    zip_key = f"{raw_prefix}/{archive_name}"

    existing = load_existing_manifest(s3, bucket, manifest_key)
    ready = is_ready(existing)
    if ready and not refresh:
        reason = source_change(existing, source_url, remote)
        if reason is None:
            problems = verify_stored_month(s3, bucket, existing, content=verify_content)
            if not problems:
                print(f"[{ym}] Ready and verified (sha256={existing.sha256[:12]}..., "
                      f"{existing.total_records} records); not downloading.")
                return "reused"
            print(f"[{ym}] Stored objects do not verify, rebuilding: {'; '.join(problems)}")
        else:
            print(f"[{ym}] {reason}; downloading again.")
    elif existing is not None and not ready:
        print(f"[{ym}] Existing manifest is not a ready v{MANIFEST_VERSION} manifest "
              f"(version={existing.manifest_version}, status={existing.status}); rebuilding.")

    work = work_root()
    month_tmp = work / ym
    if month_tmp.exists():
        shutil.rmtree(month_tmp)
    month_tmp.mkdir(parents=True, exist_ok=True)
    local_zip = month_tmp / archive_name

    try:
        print(f"[{ym}] Downloading {source_url} ...")
        if from_year:
            fetch_month_from_year(ym, source_url, remote, local_zip, work / "yearly", fetch)
            print(f"[{ym}] Took {archive_name} out of {remote.key}.")
        else:
            fetch(source_url, local_zip, remote.size)
        manifest, extracted = inspect_and_extract_zip(
            zip_path=local_zip,
            extract_dir=month_tmp / "extracted",
            source_url=source_url,
            month=ym,
            raw_key=zip_key,
            staging_prefix=month_staging,
            convert=legacy.convert_csv if from_year and is_legacy_month(ym) else None,
        )
        manifest.source_etag = remote.etag
        manifest.source_size = remote.size
        manifest.source_last_modified = remote.last_modified
        print(f"[{ym}] Verified archive sha256={manifest.sha256[:12]}...: "
              f"{len(manifest.csv_members)} CSVs, {manifest.total_records} records.")

        if ready and existing.sha256 == manifest.sha256 and existing.generation == manifest.generation:
            problems = verify_stored_month(s3, bucket, existing, content=verify_content)
            if not problems:
                existing.source_url = source_url
                existing.source_etag = remote.etag
                existing.source_size = remote.size
                existing.source_last_modified = remote.last_modified
                put_manifest(s3, bucket, manifest_key, existing)
                print(f"[{ym}] Upstream archive is byte-identical to the ready month; kept.")
                return "verified"
            # Objects the ready manifest points to are rewritten: withdraw readiness first.
            existing = existing.withdrawn("rebuilding: " + "; ".join(problems))
            put_manifest(s3, bucket, manifest_key, existing)
            print(f"[{ym}] Manifest set to '{STATUS_STAGING}' while repairing: {'; '.join(problems)}")

        for member, csv_path in zip(manifest.csv_members, extracted):
            member.object_etag = upload_verified(s3, bucket, csv_path, member.staged_key)
            print(f"[{ym}] Staged {member.member_name} -> s3://{bucket}/{member.staged_key} "
                  f"({member.row_count} records)")
        if ready and existing.status == STATUS_READY and existing.raw_key == zip_key:
            # The raw key is fixed: a ready manifest must never list it while it holds other bytes.
            put_manifest(s3, bucket, manifest_key, existing.withdrawn(
                f"replacing raw archive sha256={existing.sha256[:12]}... with {manifest.sha256[:12]}..."))
            print(f"[{ym}] Manifest set to '{STATUS_STAGING}' before replacing {zip_key}")
        manifest.raw_object_etag = upload_verified(s3, bucket, local_zip, zip_key)
        print(f"[{ym}] Uploaded raw archive -> s3://{bucket}/{zip_key}")

        manifest.status = STATUS_READY
        put_manifest(s3, bucket, manifest_key, manifest)
        print(f"[{ym}] Published ready manifest -> s3://{bucket}/{manifest_key}")
    finally:
        shutil.rmtree(month_tmp, ignore_errors=True)

    try:
        keep = {m.staged_key for m in manifest.csv_members}
        removed = remove_unlisted_staging(s3, bucket, month_staging, keep)
        if removed:
            print(f"[{ym}] Removed {removed} staged objects not in the manifest.")
    except Exception as exc:  # Bronze reads only listed objects; leftovers are harmless
        print(f"[{ym}] WARNING: could not remove old staged objects: {exc!r}")
    return "staged"


def env_flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in ("1", "true", "yes")


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download, verify and stage NYC Citi Bike trip archives.")
    parser.add_argument("--refresh", action="store_true", default=env_flag("TRIP_REFRESH"),
                        help="download every month again and compare it with the ready manifest "
                             "(env TRIP_REFRESH=1)")
    parser.add_argument("--verify-content", action="store_true", default=env_flag("TRIP_VERIFY_CONTENT"),
                        help="read stored objects back and compare SHA-256 instead of size+ETag "
                             "(env TRIP_VERIFY_CONTENT=1)")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    """Stage every requested month; exit status 1 if any month failed."""
    args = parse_args(argv)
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

    tmp_base: Optional[Path] = None

    def work_root() -> Path:
        """The run's temporary directory, chosen when the first month needs a download."""
        nonlocal tmp_base
        if tmp_base is None:
            base_dir = choose_temp_root(min_free_bytes=10 * 1024**3)
            print(f"Using temporary directory: {base_dir}")
            tmp_base = Path(tempfile.mkdtemp(prefix="citibike_trips_", dir=base_dir))
        return tmp_base

    failures: Dict[str, str] = {}
    try:
        for ym in months:
            try:
                outcome = process_month(s3, raw_bucket, ym, available, work_root,
                                        refresh=args.refresh, verify_content=args.verify_content)
                print(f"[{ym}] {outcome}")
            except Exception as exc:
                failures[ym] = f"{type(exc).__name__}: {exc}"
                print(f"[{ym}] FAILED: {failures[ym]}")
    finally:
        if tmp_base is not None:
            shutil.rmtree(tmp_base, ignore_errors=True)

    if failures:
        print(f"FAILED {len(failures)}/{len(months)} months: {', '.join(sorted(failures))}")
        return 1
    print(f"OK: {len(months)} months staged or verified ({months[0]} .. {months[-1]})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
