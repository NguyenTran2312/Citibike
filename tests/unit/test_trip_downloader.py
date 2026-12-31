"""BAT-01 / BAT-05: NYC archive selection, HTTP failures, retries and exit status.

Real urllib against a local HTTP server; no network, no Docker.
Run: PYTHONPATH=. python -m unittest tests.unit.test_trip_downloader -v
"""
import http.server
import os
import ssl
import tempfile
import threading
import time
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

from ingestion.trip_history import downloader as d

BODY = b"PK-fixture-bytes" * 1000
BIG = b"".join(b"%015d\n" % i for i in range(512 * 1024))  # 8 MiB, no repeated block
MIB = 1024 * 1024


class Handler(http.server.BaseHTTPRequestHandler):
    calls = []
    flaky_left = {}
    ranges = []  # (Range, If-Range) of each request to /breaks
    breaks = {}  # how /breaks behaves, set by the test

    def serve_breaking(self):
        """Serve BIG but close the connection after `per_call` bytes; answers If-Range like S3."""
        cfg = Handler.breaks
        call = len(Handler.ranges)
        wanted, condition = self.headers.get("Range"), self.headers.get("If-Range")
        Handler.ranges.append((wanted, condition))
        if call in cfg.get("fail_calls", ()):
            return self.send_error(503)
        etag = cfg["etags"][min(call, len(cfg["etags"]) - 1)]
        start = int(wanted[len("bytes="):-1]) if wanted and condition == etag else 0
        if start >= len(BIG):
            return self.send_error(416)
        self.send_response(206 if start else 200)
        if start:
            self.send_header("Content-Range", f"bytes {start + cfg.get('shift', 0)}-{len(BIG) - 1}/{len(BIG)}")
        if etag:
            self.send_header("ETag", etag)
        self.send_header("Content-Length", str(len(BIG) - start))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(BIG[start:start + cfg["per_call"]])
        self.close_connection = True

    def do_GET(self):
        Handler.calls.append(self.path)
        path = self.path.split("?")[0]
        if path == "/breaks":
            return self.serve_breaking()
        if path == "/404":
            return self.send_error(404)
        if path == "/503":
            return self.send_error(503)
        if path == "/flaky":  # 503 twice, then the body
            left = Handler.flaky_left.get(path, 2)
            if left:
                Handler.flaky_left[path] = left - 1
                return self.send_error(503)
        if path == "/slow":
            time.sleep(1.5)
        extra = 100 if path == "/short" else 0
        if path == "/listing":
            body = self.listing(self.path)
        else:
            body = BODY
        self.send_response(200)
        self.send_header("Content-Length", str(len(body) + extra))
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass
        self.close_connection = True

    @staticmethod
    def listing(raw_path):
        ns = 'xmlns="http://s3.amazonaws.com/doc/2006-03-01/"'
        if "marker=" not in raw_path:
            keys, truncated = ["202601-citibike-tripdata.zip"], "true"
        else:
            keys, truncated = ["JC-202602-citibike-tripdata.zip", "202603-citibike-tripdata.zip"], "false"
        contents = "".join(
            f"<Contents><Key>{k}</Key><Size>{len(k)}</Size><ETag>&quot;e-{k}&quot;</ETag>"
            f"<LastModified>2026-11-01T00:00:00.000Z</LastModified></Contents>" for k in keys)
        return f"<ListBucketResult {ns}><IsTruncated>{truncated}</IsTruncated>{contents}</ListBucketResult>".encode()

    def log_message(self, *args):
        pass


class HttpTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.url = "http://127.0.0.1:%d" % cls.server.server_port

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        Handler.calls.clear()
        Handler.flaky_left.clear()
        Handler.ranges.clear()
        Handler.breaks = {}
        self.tmp = tempfile.TemporaryDirectory()
        self.dest = Path(self.tmp.name) / "a.zip"
        self.sleeps = []

    def tearDown(self):
        self.tmp.cleanup()

    def fetch(self, path, attempts=3, **kwargs):
        return d.with_retries(lambda: d.download_to_file(self.url + path, self.dest, **kwargs),
                              "test", attempts=attempts, backoff_seconds=1,
                              sleep=self.sleeps.append)

    def assert_no_partial_files(self):
        self.assertEqual([p.name for p in Path(self.tmp.name).iterdir()
                          if p.name != "a.zip"], [])


class DownloadTest(HttpTestCase):
    def test_complete_body_is_written(self):
        self.assertEqual(self.fetch("/ok"), len(BODY))
        self.assertEqual(self.dest.read_bytes(), BODY)
        self.assertEqual(self.sleeps, [])
        self.assert_no_partial_files()

    def test_404_is_not_retried(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.fetch("/404")
        self.assertEqual(ctx.exception.code, 404)
        self.assertEqual(Handler.calls, ["/404"])
        self.assertFalse(self.dest.exists())
        self.assert_no_partial_files()

    def test_503_is_retried_a_bounded_number_of_times_with_backoff(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.fetch("/503", attempts=3)
        self.assertEqual(ctx.exception.code, 503)
        self.assertEqual(Handler.calls, ["/503"] * 3)
        self.assertEqual(self.sleeps, [1, 2])  # exponential, none after the last attempt
        self.assertFalse(self.dest.exists())

    def test_transient_failures_then_success(self):
        self.assertEqual(self.fetch("/flaky", attempts=4), len(BODY))
        self.assertEqual(Handler.calls, ["/flaky"] * 3)
        self.assertEqual(self.dest.read_bytes(), BODY)

    def test_timeout_is_transient_and_bounded(self):
        with self.assertRaises(Exception) as ctx:
            self.fetch("/slow", attempts=2, timeout=0.3)
        self.assertTrue(d.is_transient(ctx.exception), repr(ctx.exception))
        self.assertEqual(Handler.calls, ["/slow"] * 2)
        self.assertFalse(self.dest.exists())
        self.assert_no_partial_files()

    def test_short_body_is_rejected_and_previous_file_kept(self):
        self.dest.write_bytes(b"previous verified archive")
        with self.assertRaises(d.TransientDownloadError) as ctx:
            self.fetch("/short", attempts=2)
        self.assertIn("Content-Length", str(ctx.exception))
        self.assertEqual(Handler.calls, ["/short"] * 2)
        self.assertEqual(self.dest.read_bytes(), b"previous verified archive")
        self.assert_no_partial_files()

    def test_body_that_differs_from_the_listed_size_is_rejected(self):
        self.dest.write_bytes(b"previous verified archive")
        with self.assertRaises(d.TransientDownloadError) as ctx:
            self.fetch("/ok", attempts=2, expected_size=len(BODY) + 1)
        self.assertIn("bucket listing", str(ctx.exception))
        self.assertEqual(Handler.calls, ["/ok"] * 2)
        self.assertEqual(self.dest.read_bytes(), b"previous verified archive")
        self.assert_no_partial_files()

    def test_fetch_archive_checks_the_listed_size(self):
        retry = {"attempts": 1, "sleep": self.sleeps.append}
        self.assertEqual(d.fetch_archive(self.url + "/ok", self.dest, len(BODY), **retry), len(BODY))
        self.assertEqual(d.fetch_archive(self.url + "/ok", self.dest, None, **retry), len(BODY))
        with self.assertRaises(d.TransientDownloadError):
            d.fetch_archive(self.url + "/ok", self.dest, len(BODY) - 1, **retry)

    def fetch_big(self, attempts=2, expected_size=len(BIG), **breaks):
        Handler.breaks = {"etags": ['"v1"'], "per_call": 3 * MIB, **breaks}
        return d.fetch_archive(self.url + "/breaks", self.dest, expected_size,
                               attempts=attempts, backoff_seconds=1, sleep=self.sleeps.append)

    def test_a_download_that_breaks_off_continues_where_it_stopped(self):
        self.assertEqual(self.fetch_big(attempts=1), len(BIG))
        self.assertEqual(self.dest.read_bytes(), BIG)
        self.assertEqual(Handler.ranges, [(None, None), (f"bytes={3 * MIB}-", '"v1"'), (f"bytes={6 * MIB}-", '"v1"')])
        self.assertEqual(self.sleeps, [])  # each attempt made progress, so none was used up
        self.assert_no_partial_files()

    def test_attempts_without_enough_progress_are_bounded(self):
        with self.assertRaises(d.TransientDownloadError):
            self.fetch_big(attempts=3, per_call=1000)
        self.assertEqual(len(Handler.ranges), 3)
        self.assertEqual(self.sleeps, [1, 2])
        self.assertFalse(self.dest.exists())
        self.assert_no_partial_files()

    def test_a_file_that_changed_is_downloaded_from_the_start(self):
        self.assertEqual(self.fetch_big(attempts=4, per_call=5 * MIB, etags=['"v1"', '"v2"']), len(BIG))
        self.assertEqual(self.dest.read_bytes(), BIG)
        self.assertEqual(Handler.ranges[1:], [(f"bytes={5 * MIB}-", '"v1"'), (f"bytes={5 * MIB}-", '"v2"')])

    def test_without_a_strong_etag_every_attempt_starts_over(self):
        for etag in ("", 'W/"v1"'):
            Handler.ranges.clear()
            with self.assertRaises(d.TransientDownloadError):
                self.fetch_big(etags=[etag])
            self.assertEqual(Handler.ranges, [(None, None)] * 2)
            self.assert_no_partial_files()

    def test_a_failed_request_keeps_what_was_downloaded(self):
        self.assertEqual(self.fetch_big(per_call=5 * MIB, fail_calls=(1,)), len(BIG))
        self.assertEqual(self.dest.read_bytes(), BIG)
        self.assertEqual([r for r, _ in Handler.ranges], [None, f"bytes={5 * MIB}-", f"bytes={5 * MIB}-"])

    def test_a_wrong_range_is_never_appended(self):
        with self.assertRaises(d.TransientDownloadError) as ctx:
            self.fetch_big(attempts=1, shift=1)
        self.assertIn("asked for bytes", str(ctx.exception))
        self.assertFalse(self.dest.exists())
        self.assert_no_partial_files()

    def test_a_resumed_file_must_have_the_listed_size(self):
        with self.assertRaises(d.TransientDownloadError) as ctx:
            self.fetch_big(attempts=1, expected_size=len(BIG) + 1)
        self.assertIn("bucket listing", str(ctx.exception))
        self.assertFalse(self.dest.exists())
        self.assert_no_partial_files()

    def test_backoff_is_capped(self):
        calls = []

        def always_fail():
            calls.append(1)
            raise d.TransientDownloadError("x")

        with self.assertRaises(d.TransientDownloadError):
            d.with_retries(always_fail, "t", attempts=10, backoff_seconds=10,
                           sleep=self.sleeps.append)
        self.assertEqual(len(calls), 10)
        self.assertEqual(max(self.sleeps), d.HTTP_MAX_BACKOFF_SECONDS)

    def test_tls_failure_during_the_body_is_transient(self):
        self.assertTrue(d.is_transient(ssl.SSLError(1, "decryption failed or bad record mac")))

    def test_deterministic_errors_are_not_retried(self):
        calls = []

        def bad():
            calls.append(1)
            raise ValueError("bad zip")

        with self.assertRaises(ValueError):
            d.with_retries(bad, "t", attempts=5, sleep=self.sleeps.append)
        self.assertEqual(calls, [1])


class ListingAndSelectionTest(HttpTestCase):
    def test_listing_follows_pages_and_keeps_object_identity(self):
        listing = d.list_remote_tripdata(self.url + "/listing", sleep=self.sleeps.append)
        self.assertEqual(sorted(listing), ["202601-citibike-tripdata.zip", "202603-citibike-tripdata.zip",
                                           "JC-202602-citibike-tripdata.zip"])
        obj = listing["202601-citibike-tripdata.zip"]
        self.assertEqual(obj.etag, "e-202601-citibike-tripdata.zip")
        self.assertEqual(obj.size, len("202601-citibike-tripdata.zip"))
        self.assertEqual(len(Handler.calls), 2)
        self.assertIn("marker=202601-citibike-tripdata.zip", Handler.calls[1])

    def test_jersey_city_is_never_substituted(self):
        listing = {k: d.RemoteObject(k) for k in ["JC-202602-citibike-tripdata.zip",
                                                   "202602-something-else.zip"]}
        with self.assertRaises(d.MonthUnavailableError):
            d.resolve_archive_for_month("2026-02", listing)

    def test_nyc_archive_preferred_over_jc(self):
        listing = {k: d.RemoteObject(k) for k in ["JC-202601-citibike-tripdata.zip",
                                                   "202601-citibike-tripdata.zip"]}
        url, obj = d.resolve_archive_for_month("2026-01", listing)
        self.assertEqual(obj.key, "202601-citibike-tripdata.zip")
        self.assertTrue(url.endswith("/202601-citibike-tripdata.zip"))


class MainExitStatusTest(unittest.TestCase):
    def run_main(self, listing, process):
        env = {"TRIP_START_MONTH": "2026-01", "TRIP_END_MONTH": "2026-03"}
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.dict(os.environ, env), \
                mock.patch.object(d, "get_s3_client", return_value=object()), \
                mock.patch.object(d, "list_remote_tripdata", return_value=listing), \
                mock.patch.object(d, "choose_temp_root", return_value=Path(tmp)), \
                mock.patch.object(d, "process_month", side_effect=process) as pm:
            return d.main([]), pm

    def test_unavailable_month_makes_the_run_fail(self):
        def process(s3, bucket, ym, available, work_root, **kwargs):
            d.resolve_archive_for_month(ym, available)
            return "staged"

        listing = {k: d.RemoteObject(k) for k in ["202601-citibike-tripdata.zip",
                                                   "JC-202602-citibike-tripdata.zip",
                                                   "202603-citibike-tripdata.zip"]}
        code, pm = self.run_main(listing, process)
        self.assertEqual(code, 1)
        self.assertEqual([c.args[2] for c in pm.call_args_list], ["2026-01", "2026-02", "2026-03"])

    def test_all_months_ok_exits_zero(self):
        code, pm = self.run_main({}, lambda *a, **k: "reused")
        self.assertEqual(code, 0)
        self.assertEqual(pm.call_count, 3)

    def run_with_full_disk(self, process):
        env = {"TRIP_START_MONTH": "2026-01", "TRIP_END_MONTH": "2026-03"}
        with mock.patch.dict(os.environ, env), \
                mock.patch.object(d, "get_s3_client", return_value=object()), \
                mock.patch.object(d, "list_remote_tripdata", return_value={}), \
                mock.patch.object(d, "choose_temp_root", side_effect=RuntimeError("disk full")) as choose, \
                mock.patch.object(d, "process_month", side_effect=process):
            return d.main([]), choose

    def test_reused_months_need_no_temporary_space(self):
        code, choose = self.run_with_full_disk(lambda *a, **k: "reused")
        self.assertEqual(code, 0)
        choose.assert_not_called()

    def test_full_disk_fails_only_the_months_that_download(self):
        seen = []

        def process(s3, bucket, ym, available, work_root, **kwargs):
            seen.append(ym)
            if ym == "2026-02":
                work_root()
            return "reused"

        code, choose = self.run_with_full_disk(process)
        self.assertEqual(code, 1)
        self.assertEqual(seen, ["2026-01", "2026-02", "2026-03"])
        choose.assert_called_once()

    def test_temporary_directory_is_shared_and_removed(self):
        roots = []

        def process(s3, bucket, ym, available, work_root, **kwargs):
            roots.append(work_root())
            self.assertTrue(roots[-1].is_dir())
            return "staged"

        code, _ = self.run_main({}, process)
        self.assertEqual(code, 0)
        self.assertEqual(len(set(roots)), 1)
        self.assertFalse(roots[0].exists())

    def test_listing_failure_exits_nonzero(self):
        with mock.patch.object(d, "get_s3_client", return_value=object()), \
                mock.patch.object(d, "list_remote_tripdata", side_effect=urllib.error.URLError("down")):
            self.assertEqual(d.main([]), 1)


if __name__ == "__main__":
    unittest.main()
