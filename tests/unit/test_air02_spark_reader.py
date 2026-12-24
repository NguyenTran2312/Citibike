"""Real HTTP fixtures and actual isolated reader subprocesses; no Docker."""
import json
import os
import signal
import subprocess
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

from infra.airflow.launcher import air02_spark_reader as reader


def master(**changes):
    value={"status":"ALIVE","aliveworkers":1,"cores":1,"coresused":0,"activeapps":[]}
    value.update(changes)
    return value


class Server:
    def __init__(self, body=None, slow=None, status=200, declared_extra=0, chunked=None):
        owner=self
        self.body=json.dumps(master() if body is None else body).encode()
        self.slow=slow
        self.status=status
        self.declared_extra=declared_extra
        self.chunked=chunked
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args): pass
            def do_GET(self):
                owner.paths.append(self.path)
                if owner.slow=="headers": time.sleep(1)
                self.send_response(owner.status)
                if owner.chunked:
                    self.send_header("Transfer-Encoding","chunked")
                else:
                    self.send_header("Content-Length",str(len(owner.body)+owner.declared_extra))
                self.end_headers()
                try:
                    if owner.chunked:
                        size=len(owner.body)+(30 if owner.chunked=="short_chunk" else 0)
                        self.wfile.write(("%X\r\n"%size).encode("ascii")+owner.body)
                        if owner.chunked!="short_chunk":
                            self.wfile.write(b"\r\n")
                        if owner.chunked=="complete":
                            self.wfile.write(b"0\r\n\r\n")
                        self.wfile.flush()
                        self.close_connection=True
                    elif owner.slow=="body":
                        for byte in owner.body:
                            self.wfile.write(bytes([byte])); self.wfile.flush(); time.sleep(.03)
                    else: self.wfile.write(owner.body)
                except (BrokenPipeError,ConnectionResetError): pass
        self.paths=[]
        self.http=ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.http.daemon_threads=True
        self.url="http://127.0.0.1:%d"%self.http.server_port
        self.thread=threading.Thread(target=self.http.serve_forever,daemon=True)
    def __enter__(self): self.thread.start(); return self
    def __exit__(self,*args): self.http.shutdown(); self.http.server_close(); self.thread.join()


class SparkReaderTests(unittest.TestCase):
    def tracked(self, ignore_term=False):
        actual=subprocess.Popen
        children=[]
        def spawn(*args,**kwargs):
            child=actual(*args,**kwargs)
            if ignore_term: child.terminate=Mock()
            children.append(child)
            return child
        return children,spawn

    def reaped(self,child):
        self.assertIsNotNone(child.returncode)
        with self.assertRaises(ChildProcessError): os.waitpid(child.pid,os.WNOHANG)

    def test_success_and_busy_are_exact_one_subprocess_fixed_json_path(self):
        for payload in (master(),master(coresused=1,activeapps=[
                {"id":"app-1","name":"citibike-trips-silver","state":"RUNNING"}])):
            with self.subTest(payload=payload),Server(payload) as server:
                children,spawn=self.tracked()
                with patch.object(reader.subprocess,"Popen",side_effect=spawn) as start:
                    value=reader.bounded_fetch(server.url)
                self.assertEqual(value,payload)
                self.assertEqual(server.paths,["/json/"])
                self.assertEqual(len(children),1)
                self.assertEqual(start.call_args.args[0][1],"-I")
                self.reaped(children[0])

    def test_valid_idle_json_with_truncated_content_length_is_unknown_and_reaped(self):
        # The bytes are a complete, schema-valid idle response. Only the HTTP
        # transport is incomplete, so JSON validation alone must not allow idle.
        with Server(declared_extra=30) as server:
            self.assertEqual(reader._decode(server.body),master())
            children,spawn=self.tracked()
            with patch.object(reader.subprocess,"Popen",side_effect=spawn):
                with self.assertRaises(reader.SparkReadError):
                    reader.bounded_fetch(server.url)
            self.assertEqual(len(children),1)
            self.reaped(children[0])

    def test_truncated_chunked_idle_json_is_unknown_and_reaped(self):
        for mode in ("missing_final","short_chunk"):
            with self.subTest(mode=mode),Server(chunked=mode) as server:
                self.assertEqual(reader._decode(server.body),master())
                children,spawn=self.tracked()
                with patch.object(reader.subprocess,"Popen",side_effect=spawn):
                    with self.assertRaises(reader.SparkReadError):
                        reader.bounded_fetch(server.url)
                self.assertEqual(len(children),1)
                self.reaped(children[0])
        with Server(chunked="complete") as server:
            self.assertEqual(reader.bounded_fetch(server.url),master())

    def test_invalid_url_never_creates_a_process(self):
        for url in ("file:///etc/passwd","http://user:pass@localhost","http://localhost/json/",
                    "http://localhost?x=1","http://localhost/#fragment","http://localhost:99999"):
            with self.subTest(url=url),patch.object(reader.subprocess,"Popen") as start:
                with self.assertRaises(reader.SparkReadError): reader.bounded_fetch(url)
                start.assert_not_called()

    def test_unknown_schema_never_becomes_idle(self):
        for payload in ({},master(status="UNKNOWN"),master(activeapps=None),
                        master(activeapps=[{}]),master(activeapps=[{"id":"x","name":"","state":"RUNNING"}]),
                        master(activeapps=[{"id":"x","name":"citibike-trips-x","state":"UNKNOWN"}]),
                        master(cores=True),master(coresused=2),master(aliveworkers=-1)):
            with self.subTest(payload=payload),Server(payload) as server:
                with self.assertRaises(reader.SparkReadError): reader.bounded_fetch(server.url)

    def test_invalid_json_oversize_http_error_and_unreachable_are_unknown(self):
        for body,status in ((b"{",200),(b'{"activeapps":[],"activeapps":[]}',200),
                            (b"x"*(1048576+1),200),(b'{"huge":'+b"1"*1000+b"}",200),(b"{}",503)):
            with self.subTest(size=len(body),status=status),Server(status=status) as server:
                server.body=body
                with self.assertRaises(reader.SparkReadError): reader.bounded_fetch(server.url)
        with Server() as server: address=server.url
        with self.assertRaises(reader.SparkReadError):
            reader.bounded_fetch(address,timeout=.3,cleanup_timeout=.3)

    def test_slow_headers_and_trickling_body_are_killed_and_reaped(self):
        for slow in ("headers","body"):
            with self.subTest(slow=slow),Server(slow=slow) as server:
                children,spawn=self.tracked()
                started=time.monotonic()
                with patch.object(reader.subprocess,"Popen",side_effect=spawn):
                    with self.assertRaises(reader.SparkReadError):
                        reader.bounded_fetch(server.url,timeout=.2,cleanup_timeout=.4)
                self.assertLess(time.monotonic()-started,.9)
                self.assertEqual(len(children),1); self.reaped(children[0])

    def test_term_refusal_escalates_to_actual_kill_and_wait(self):
        with Server(slow="headers") as server:
            children,spawn=self.tracked(ignore_term=True)
            with patch.object(reader.subprocess,"Popen",side_effect=spawn):
                with self.assertRaises(reader.SparkReadError):
                    reader.bounded_fetch(server.url,timeout=.2,cleanup_timeout=.4)
            children[0].terminate.assert_called_once_with()
            self.assertEqual(children[0].returncode,-signal.SIGKILL)
            self.reaped(children[0])

    def test_sigterm_chains_prior_handler_restores_it_and_reaps(self):
        calls=[]
        def prior(signum,frame): calls.append(signum)
        original=signal.signal(signal.SIGTERM,prior)
        try:
            with Server(slow="body") as server:
                children,spawn=self.tracked()
                timer=threading.Timer(.15,lambda:os.kill(os.getpid(),signal.SIGTERM))
                timer.start()
                try:
                    with patch.object(reader.subprocess,"Popen",side_effect=spawn):
                        with self.assertRaises(reader.SparkReadError):
                            reader.bounded_fetch(server.url,timeout=1,cleanup_timeout=.4)
                finally: timer.cancel(); timer.join()
                self.assertEqual(calls,[signal.SIGTERM])
                self.assertIs(signal.getsignal(signal.SIGTERM),prior)
                self.assertEqual(len(children),1); self.reaped(children[0])
        finally: signal.signal(signal.SIGTERM,original)

    def test_non_main_thread_fails_closed_without_subprocess(self):
        errors=[]
        def run():
            try: reader.bounded_fetch("http://127.0.0.1:1")
            except reader.SparkReadError: errors.append(True)
        with patch.object(reader.subprocess,"Popen") as start:
            thread=threading.Thread(target=run); thread.start(); thread.join()
            self.assertEqual(errors,[True]); start.assert_not_called()


if __name__=="__main__": unittest.main()
