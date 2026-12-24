"""AIR-02 fixed-table readiness checks using the bounded Trino HTTP protocol.

Deadlines are absolute time.monotonic() values. Only trusted deployment code may
construct clients or call query(); DagRun input never supplies SQL or endpoints.
"""
import json
import math
import os
import re
import signal
import threading
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

try:
    from .air02_contracts import snapshot_id
except ImportError:
    from air02_contracts import snapshot_id


TABLES = {"bronze": "iceberg.bronze.citibike_trips",
          "silver": "iceberg.silver.trips",
          "audit": "iceberg.silver.trips_conflict_audit"}
SILVER_TIMESTAMPS = {
    "started_at_local": "timestamp(6)", "ended_at_local": "timestamp(6)",
    "started_at_utc": "timestamp(6) with time zone",
    "ended_at_utc": "timestamp(6) with time zone",
    "silver_processed_at": "timestamp(6) with time zone"}
PREFIX = "AIR02_TRINO_RESULT "


class TrinoError(RuntimeError):
    def __init__(self, message, error_name=None):
        super().__init__(message)
        self.error_name = error_name


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class TrinoClient:
    """Trusted origin, fixed resource ceilings, one owned query at a time."""
    def __init__(self, endpoint="http://trino:8080", user="citibike-air02",
                 max_pages=128, max_bytes=1024 * 1024, request_timeout=10.0):
        parsed = urlsplit(endpoint)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname
                or parsed.username or parsed.password or parsed.query
                or parsed.fragment or parsed.path not in ("", "/")):
            raise TrinoError("invalid trusted Trino endpoint")
        if (not isinstance(user, str) or not user or not user.isascii()
                or any(ord(c) < 33 or ord(c) > 126 for c in user)):
            raise TrinoError("invalid Trino user")
        if (type(max_pages) is not int or not 1 <= max_pages <= 1024
                or type(max_bytes) is not int or not 1 <= max_bytes <= 4 * 1024 * 1024
                or not isinstance(request_timeout, (int, float))
                or isinstance(request_timeout, bool)
                or not math.isfinite(request_timeout) or not 0 < request_timeout <= 30):
            raise TrinoError("invalid resource limits")
        self.endpoint = endpoint.rstrip("/")
        self.origin = self._origin(parsed)
        self.user = user
        self.max_pages, self.max_bytes = max_pages, max_bytes
        self.request_timeout = request_timeout
        self.query_ids = []
        self.opener = build_opener(_NoRedirect())

    @staticmethod
    def _origin(parsed):
        return parsed.scheme, parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80)

    def _next(self, uri):
        if not isinstance(uri, str) or not uri.isascii() or any(ord(c) < 33 for c in uri):
            raise TrinoError("invalid nextUri")
        parsed = urlsplit(uri)
        if (self._origin(parsed) != self.origin or parsed.username or parsed.password
                or parsed.fragment or not parsed.path.startswith("/v1/statement/")
                or "/../" in parsed.path or "%" in parsed.path):
            raise TrinoError("nextUri outside trusted statement origin")
        return uri

    def _cancel(self, uri):
        if uri:
            try:
                request = Request(uri, method="DELETE", headers={"X-Trino-User": self.user})
                with self.opener.open(request, timeout=min(1.0, self.request_timeout)):
                    pass
            except Exception:
                pass

    def query(self, sql, deadline):
        if (not isinstance(deadline, (int, float)) or isinstance(deadline, bool)
                or not math.isfinite(deadline)):
            raise TrinoError("invalid deadline")
        owned = None
        old_handler = None
        install_handler = threading.current_thread() is threading.main_thread()

        def terminated(signum, frame):
            raise TrinoError("Trino query interrupted by SIGTERM")

        if install_handler:
            old_handler = signal.signal(signal.SIGTERM, terminated)
        try:
            rows, columns, total, query_id = [], None, 0, None
            uri = self.endpoint + "/v1/statement"
            for number in range(self.max_pages):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TrinoError("Trino query deadline exceeded")
                request = Request(uri, data=sql.encode("utf-8") if number == 0 else None,
                                  method="POST" if number == 0 else "GET",
                                  headers={"X-Trino-User": self.user,
                                           "X-Trino-Time-Zone": "UTC",
                                           "Content-Type": "text/plain; charset=utf-8"})
                with self.opener.open(request, timeout=min(remaining, self.request_timeout)) as response:
                    if response.status != 200:
                        raise TrinoError("unexpected Trino HTTP status")
                    chunks = []
                    received = 0
                    while not response.isclosed():
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TrinoError("Trino response deadline exceeded")
                        # urllib's socket timeout is per read. Refresh it so a
                        # trickling server cannot extend the absolute deadline.
                        response.fp.raw._sock.settimeout(min(remaining, self.request_timeout))
                        chunk = response.read1(min(65536, self.max_bytes - total - received + 1))
                        if not chunk:
                            break
                        received += len(chunk)
                        if total + received > self.max_bytes:
                            raise TrinoError("Trino response byte limit exceeded")
                        chunks.append(chunk)
                    if response.length not in (None, 0):
                        raise TrinoError("truncated Trino response")
                    body = b"".join(chunks)
                total += len(body)
                if total > self.max_bytes:
                    raise TrinoError("Trino response byte limit exceeded")
                payload = json.loads(body)
                if not isinstance(payload, dict):
                    raise TrinoError("malformed Trino response")
                ident = payload.get("id")
                if not isinstance(ident, str) or not ident or (query_id and ident != query_id):
                    raise TrinoError("missing or changed query id")
                if query_id is None:
                    query_id = ident
                    self.query_ids.append(ident)
                next_uri = payload.get("nextUri")
                if next_uri is not None:
                    owned = self._next(next_uri)
                if "error" in payload:
                    error = payload["error"]
                    name = error.get("errorName") if isinstance(error, dict) else None
                    raise TrinoError("Trino query failed: " + str(name), name)
                if "columns" in payload:
                    incoming = payload["columns"]
                    if (not isinstance(incoming, list)
                            or any(not isinstance(c, dict) or not isinstance(c.get("name"), str)
                                   for c in incoming)
                            or (columns is not None and incoming != columns)):
                        raise TrinoError("invalid or changing columns")
                    columns = incoming
                data = payload.get("data", [])
                if (not isinstance(data, list) or any(not isinstance(row, list) for row in data)
                        or (data and (columns is None or any(len(row) != len(columns) for row in data)))):
                    raise TrinoError("invalid result rows")
                rows.extend(data)
                if time.monotonic() >= deadline:
                    raise TrinoError("Trino query deadline exceeded")
                if next_uri is None:
                    stats = payload.get("stats")
                    if not isinstance(stats, dict) or stats.get("state") != "FINISHED":
                        raise TrinoError("incomplete Trino query")
                    owned = None
                    return rows, {"query_id": query_id, "columns": columns or [],
                                  "pages": number + 1, "bytes": total}
                uri = owned
            raise TrinoError("Trino page limit exceeded")
        except TrinoError:
            self._cancel(owned)
            raise
        except HTTPError as exc:
            self._cancel(owned)
            exc.close()
            raise TrinoError("Trino HTTP failure: " + str(exc.code)) from exc
        except (ValueError, TypeError, OSError, URLError) as exc:
            self._cancel(owned)
            raise TrinoError("Trino protocol failure: " + type(exc).__name__) from exc
        finally:
            if install_handler:
                signal.signal(signal.SIGTERM, old_handler)


def query(sql, deadline):
    """Execute trusted SQL; return (rows, protocol metadata)."""
    return TrinoClient().query(sql, deadline)


def _metadata_table(key, suffix):
    schema, name = TABLES[key].rsplit(".", 1)
    return schema + '."' + name + "$" + suffix + '"'


def _id(value):
    try:
        return snapshot_id(value)
    except (ValueError, TypeError) as exc:
        raise TrinoError("invalid snapshot id") from exc


def _one(rows, width):
    if len(rows) != 1 or len(rows[0]) != width:
        raise TrinoError("missing or duplicate metadata row")
    return rows[0]


def _checked_at():
    return datetime.now(timezone.utc).isoformat()


def check_infrastructure(deadline, *, client=None):
    client = client or TrinoClient()
    if client.query("SELECT 1", deadline)[0] != [[1]]:
        raise TrinoError("basic Trino probe failed")
    catalogs = client.query("SHOW CATALOGS", deadline)[0]
    if ["iceberg"] not in catalogs:
        raise TrinoError("required Iceberg catalog missing")
    try:
        rows, _ = client.query('SELECT partition.source_month FROM ' +
                               _metadata_table("bronze", "partitions"), deadline)
    except TrinoError as exc:
        if exc.error_name != "TABLE_NOT_FOUND":
            raise
        domain = {"verdict": "ABSENT_ALLOWED"}
    else:
        allowed = {"2026-%02d" % month for month in range(1, 11)}
        if any(len(row) != 1 or not isinstance(row[0], str) or row[0] not in allowed for row in rows):
            raise TrinoError("Bronze source_month outside AIR-02 domain")
        domain = {"verdict": "IN_SCOPE", "partition_count": len(rows)}
    return {"verdict": "PASS", "bronze_domain": domain, "query_ids": list(client.query_ids),
            "checked_at": _checked_at()}


def check_readiness(publication, bronze, *, client=None, deadline=None):
    """Accept inner successful gate result and inner Bronze receipt v2."""
    if not isinstance(publication, dict) or not isinstance(bronze, dict):
        raise TrinoError("gate and receipt objects required")
    if (publication.get("job") != "gate" or publication.get("classification") != "GATE_PASSED"
            or type(publication.get("launcher_exit")) is not int or publication["launcher_exit"] != 0
            or publication.get("verdict") != "PASS" or type(bronze.get("receipt_version")) is not int
            or bronze.get("receipt_version") != 2
            or bronze.get("table") != "lakehouse.bronze.citibike_trips" or bronze.get("ref") != "main"):
        raise TrinoError("successful gate and Bronze receipt v2 required")
    try:
        expected, status = publication["expected"], publication["status"]
        run_id = expected["run_id"]
        bronze_id = _id(bronze["snapshot_id"])
        if not isinstance(run_id, str) or re.fullmatch(r"[0-9a-f]{32}", run_id) is None:
            raise TrinoError("invalid expected run id")
        if status["state"] != "COMPLETE" or _id(expected["bronze_snapshot_id"]) != bronze_id:
            raise TrinoError("gate is not COMPLETE for receipt")
        snapshots = {"bronze": bronze_id}
        for key in ("silver", "audit"):
            mark = status[key]
            snapshots[key] = _id(mark["snapshot_id"])
            if mark["run_id"] != run_id or _id(mark["bronze_snapshot_id"]) != bronze_id:
                raise TrinoError("gate mark does not match receipt/run")
    except (KeyError, TypeError) as exc:
        raise TrinoError("missing gate metadata") from exc
    client = client or TrinoClient()
    deadline = time.monotonic() + 60 if deadline is None else deadline

    def refs():
        for key in TABLES:
            rows, _ = client.query("SELECT snapshot_id FROM " + _metadata_table(key, "refs") +
                                   " WHERE name = 'main'", deadline)
            if _id(_one(rows, 1)[0]) != snapshots[key]:
                raise TrinoError("current " + key + " main ref is stale")
    refs()
    for key in ("silver", "audit"):
        rows, _ = client.query(
            "SELECT snapshot_id, element_at(summary, 'citibike.silver-run-id') AS run_id, "
            "element_at(summary, 'citibike.bronze-snapshot-id') AS bronze_snapshot_id FROM " +
            _metadata_table(key, "snapshots") + " WHERE snapshot_id = " + snapshots[key], deadline)
        sid, actual_run, bid = _one(rows, 3)
        if _id(sid) != snapshots[key] or actual_run != run_id or _id(bid) != bronze_id:
            raise TrinoError("snapshot summary marks differ")
    for key, table in TABLES.items():
        client.query("SELECT * FROM " + table + " FOR VERSION AS OF " + snapshots[key] + " LIMIT 1",
                     deadline)
        rows, _ = client.query("DESCRIBE " + table, deadline)
        if any(len(row) < 2 or not isinstance(row[0], str) or not isinstance(row[1], str) for row in rows):
            raise TrinoError("invalid DESCRIBE response")
        types = {row[0]: row[1] for row in rows}
        if len(types) != len(rows):
            raise TrinoError("duplicate DESCRIBE columns")
        required = (SILVER_TIMESTAMPS if key == "silver" else
                    {"detected_at": "timestamp(6) with time zone"} if key == "audit" else
                    {"ingested_at": "varchar"})
        if any(types.get(name) != value for name, value in required.items()):
            raise TrinoError("unexpected " + key + " timestamp/schema types")
    refs()
    return {"contract_version": 1, "verdict": "PASS", "expected_run_id": run_id,
            "bronze_snapshot_id": bronze_id, "silver_snapshot_id": snapshots["silver"],
            "audit_snapshot_id": snapshots["audit"], "checked_at": _checked_at(),
            "query_ids": list(client.query_ids)}


def main(argv=None):
    import sys
    args = sys.argv[1:] if argv is None else argv
    try:
        if args:
            raise TrinoError("no command line arguments supported")
        values = []
        for name in ("AIR02_PUBLICATION_RESULT", "AIR02_BRONZE_RECEIPT"):
            raw = os.environ.get(name, "")
            if len(raw.encode("utf-8")) > 16384:
                raise TrinoError("input exceeds metadata limit")
            values.append(json.loads(raw))
        client = TrinoClient(os.environ.get("AIR02_TRINO_ENDPOINT", "http://trino:8080"),
                             os.environ.get("AIR02_TRINO_USER", "citibike-air02"))
        result = check_readiness(*values, client=client)
        code = 0
    except Exception as exc:
        result = {"contract_version": 1, "verdict": "FAIL", "error": str(exc)[:512]}
        code = 1
    print(PREFIX + json.dumps(result, separators=(",", ":"), allow_nan=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
