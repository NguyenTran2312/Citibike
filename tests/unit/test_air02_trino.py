"""Bounded Trino direct-protocol fixtures; no engine capability claims."""
import json
import io
from contextlib import redirect_stdout
from unittest.mock import patch
import signal
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from infra.airflow.launcher import air02_trino as trino


def inputs():
    receipt = {"receipt_version": 2, "snapshot_id": "101",
               "table": "lakehouse.bronze.citibike_trips", "ref": "main"}
    status = {"state": "COMPLETE"}
    for key, sid in (("silver", "102"), ("audit", "103")):
        status[key] = {"snapshot_id": sid, "run_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                       "bronze_snapshot_id": "101"}
    gate = {"job": "gate", "classification": "GATE_PASSED", "launcher_exit": 0,
            "verdict": "PASS", "expected": {"run_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "bronze_snapshot_id": "101"},
            "status": status}
    return gate, receipt


class Server:
    def __init__(self, responder):
        self.calls = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def dispatch(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0))).decode()
                owner.calls.append((self.command, self.path, body))
                status, result = responder(self.command, self.path, body, owner)
                encoded = json.dumps(result).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                try:
                    chunk_size = getattr(owner, "chunk_size", len(encoded))
                    for offset in range(0, len(encoded), chunk_size):
                        self.wfile.write(encoded[offset:offset + chunk_size])
                        self.wfile.flush()
                        time.sleep(getattr(owner, "chunk_delay", 0))
                except (BrokenPipeError, ConnectionResetError):
                    pass

            do_POST = do_GET = do_DELETE = dispatch

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http.daemon_threads = True
        self.url = "http://127.0.0.1:%s" % self.http.server_port
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()


def page(rows=None, columns=None, **extra):
    result = {"id": "own-query", "stats": {"state": "FINISHED"}}
    if rows is not None:
        result["data"] = rows
    if columns is not None:
        result["columns"] = [{"name": name, "type": "varchar"} for name in columns]
    result.update(extra)
    return result


def readiness_response(sql):
    if "$refs" in sql:
        sid = "101" if "bronze." in sql else ("103" if "audit" in sql else "102")
        return page([[sid]], ["snapshot_id"])
    if "$snapshots" in sql:
        sid = "103" if "audit" in sql else "102"
        return page([[sid, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "101"]], ["snapshot_id", "run_id", "bronze_snapshot_id"])
    if sql.startswith("DESCRIBE"):
        if "bronze." in sql:
            types = {"ingested_at": "varchar"}
        elif "audit" in sql:
            types = {"detected_at": "timestamp(6) with time zone"}
        else:
            types = dict(trino.SILVER_TIMESTAMPS)
        return page([[key, value, "", ""] for key, value in types.items()],
                    ["Column", "Type", "Extra", "Comment"])
    return page([], ["sample"])


class ProtocolTests(unittest.TestCase):
    def test_paginated_success(self):
        def respond(method, path, body, server):
            if method == "POST":
                return 200, page([[1]], ["x"], nextUri=server.url + "/v1/statement/own/1")
            return 200, page([[2]])
        with Server(respond) as server:
            rows, metadata = trino.TrinoClient(server.url).query("SELECT 1", time.monotonic() + 2)
            self.assertEqual(rows, [[1], [2]])
            self.assertEqual(metadata["query_id"], "own-query")

    def test_trickling_response_obeys_absolute_deadline(self):
        def respond(method, path, body, server):
            server.chunk_size = 8
            server.chunk_delay = .01
            return 200, page([["x" * 400]], ["x"])
        with Server(respond) as server:
            started = time.monotonic()
            with self.assertRaises(trino.TrinoError):
                trino.TrinoClient(server.url).query("SELECT 1", started + .08)
            self.assertLess(time.monotonic() - started, .5)

    def test_byte_limit_and_http_failure(self):
        for status, result, limit in ((503, {}, 4096), (200, page([["x" * 300]], ["x"]), 128)):
            with self.subTest(status=status), Server(lambda *args: (status, result)) as server:
                with self.assertRaises(trino.TrinoError):
                    trino.TrinoClient(server.url, max_bytes=limit).query("SELECT 1", time.monotonic() + 2)

    def test_http_200_later_error(self):
        def respond(method, path, body, server):
            if method == "POST":
                return 200, page(nextUri=server.url + "/v1/statement/own/1")
            return 200, {"id": "own-query", "error": {"errorName": "BROKEN", "message": "bad"}}
        with Server(respond) as server:
            with self.assertRaises(trino.TrinoError):
                trino.TrinoClient(server.url).query("SELECT 1", time.monotonic() + 2)

    def test_wrong_origin_next_uri_never_followed(self):
        with Server(lambda *args: (200, page(nextUri="http://evil.invalid/v1/statement/other"))) as server:
            with self.assertRaises(trino.TrinoError):
                trino.TrinoClient(server.url).query("SELECT 1", time.monotonic() + 2)
            self.assertEqual(len(server.calls), 1)

    def test_incomplete_terminal_response(self):
        with Server(lambda *args: (200, {"id": "own-query", "stats": {"state": "RUNNING"}})) as server:
            with self.assertRaises(trino.TrinoError):
                trino.TrinoClient(server.url).query("SELECT 1", time.monotonic() + 2)

    def test_limits_cancel_own_query(self):
        def respond(method, path, body, server):
            if method == "DELETE":
                return 204, {}
            return 200, page(nextUri=server.url + "/v1/statement/own/1")
        with Server(respond) as server:
            with self.assertRaises(trino.TrinoError):
                trino.TrinoClient(server.url, max_pages=1).query("SELECT 1", time.monotonic() + 2)
            self.assertEqual(server.calls[-1][:2], ("DELETE", "/v1/statement/own/1"))

    def test_timeout_cancels_own_next_uri(self):
        def respond(method, path, body, server):
            if method == "POST":
                return 200, page(nextUri=server.url + "/v1/statement/own/1")
            if method == "GET":
                time.sleep(.15)
            return 200, page([])
        with Server(respond) as server:
            with self.assertRaises(trino.TrinoError):
                trino.TrinoClient(server.url).query("SELECT 1", time.monotonic() + .05)
            self.assertTrue(any(call[:2] == ("DELETE", "/v1/statement/own/1") for call in server.calls))

    def test_sigterm_cancels_own_next_uri(self):
        def respond(method, path, body, server):
            if method == "POST":
                return 200, page(nextUri=server.url + "/v1/statement/own/1")
            if method == "GET":
                signal.raise_signal(signal.SIGTERM)
            return 200, page([])
        with Server(respond) as server:
            with self.assertRaises(trino.TrinoError):
                trino.TrinoClient(server.url).query("SELECT 1", time.monotonic() + 2)
            self.assertEqual(server.calls[-1][0], "DELETE")


class GateTests(unittest.TestCase):
    def test_cli_final_result_and_failure_exit(self):
        gate, receipt = inputs()
        with Server(lambda m, p, sql, s: (200, readiness_response(sql))) as server:
            env = {"AIR02_PUBLICATION_RESULT": json.dumps(gate),
                   "AIR02_BRONZE_RECEIPT": json.dumps(receipt),
                   "AIR02_TRINO_ENDPOINT": server.url}
            for success in (True, False):
                if not success:
                    env["AIR02_PUBLICATION_RESULT"] = "{}"
                with patch.dict("os.environ", env, clear=True), redirect_stdout(io.StringIO()) as out:
                    code = trino.main([])
                lines = out.getvalue().splitlines()
                self.assertEqual(len(lines), 1)
                self.assertTrue(lines[-1].startswith("AIR02_TRINO_RESULT "))
                result = json.loads(lines[-1].split(" ", 1)[1])
                self.assertEqual(result["verdict"], "PASS" if success else "FAIL")
                self.assertEqual(code, 0 if success else 1)


    def test_empty_complete_is_ready_and_all_refs_rechecked(self):
        with Server(lambda m, p, sql, s: (200, readiness_response(sql))) as server:
            result = trino.check_readiness(*inputs(), client=trino.TrinoClient(server.url))
            self.assertEqual(result["verdict"], "PASS")
            self.assertEqual(len([c for c in server.calls if "$refs" in c[2]]), 6)

    def test_missing_stale_changed_ref_and_wrong_marks(self):
        for case in ("missing", "stale", "changed", "marks"):
            with self.subTest(case=case):
                seen = []
                def respond(method, path, sql, server):
                    response = readiness_response(sql)
                    if "$refs" in sql:
                        seen.append(sql)
                        if case == "missing":
                            response["data"] = []
                        if case == "stale" or (case == "changed" and len(seen) > 3):
                            response["data"] = [["999"]]
                    if case == "marks" and "$snapshots" in sql:
                        response["data"][0][1] = "old"
                    return 200, response
                with Server(respond) as server:
                    with self.assertRaises(trino.TrinoError):
                        trino.check_readiness(*inputs(), client=trino.TrinoClient(server.url))

    def test_missing_snapshot_and_wrong_bronze_mark(self):
        for case in ("missing", "bronze"):
            def respond(method, path, sql, server):
                result = readiness_response(sql)
                if "$snapshots" in sql:
                    if case == "missing":
                        result["data"] = []
                    else:
                        result["data"][0][2] = "999"
                return 200, result
            with self.subTest(case=case), Server(respond) as server:
                with self.assertRaises(trino.TrinoError):
                    trino.check_readiness(*inputs(), client=trino.TrinoClient(server.url))

    def test_wrong_timestamp_type_even_when_empty(self):
        def respond(method, path, sql, server):
            response = readiness_response(sql)
            if sql.startswith("DESCRIBE") and "audit" in sql:
                response["data"][0][1] = "timestamp(3) with time zone"
            return 200, response
        with Server(respond) as server:
            with self.assertRaises(trino.TrinoError):
                trino.check_readiness(*inputs(), client=trino.TrinoClient(server.url))

    def test_reject_bad_gate_before_http(self):
        gate, receipt = inputs()
        gate["launcher_exit"] = False
        with self.assertRaises(trino.TrinoError):
            trino.check_readiness(gate, receipt)

    def test_bootstrap_absent_vs_unknown_and_domain(self):
        cases = [("TABLE_NOT_FOUND", "ABSENT_ALLOWED"), ("CATALOG_NOT_FOUND", None),
                 ([], "IN_SCOPE"), ([["2026-01"], ["2026-10"]], "IN_SCOPE"),
                 ([[None]], None), ([["2026-11"]], None), ([["2026-1"]], None)]
        for domain, expected in cases:
            with self.subTest(domain=domain):
                def respond(method, path, sql, server):
                    if sql == "SELECT 1":
                        return 200, page([[1]], ["ok"])
                    if sql == "SHOW CATALOGS":
                        return 200, page([["iceberg"]], ["Catalog"])
                    if isinstance(domain, str):
                        return 200, {"id": "own-query", "error": {"errorName": domain, "message": "missing"}}
                    return 200, page(domain, ["source_month"])
                with Server(respond) as server:
                    client = trino.TrinoClient(server.url)
                    if expected:
                        result = trino.check_infrastructure(time.monotonic() + 2, client=client)
                        self.assertEqual(result["bronze_domain"]["verdict"], expected)
                    else:
                        with self.assertRaises(trino.TrinoError):
                            trino.check_infrastructure(time.monotonic() + 2, client=client)


if __name__ == "__main__":
    unittest.main()
