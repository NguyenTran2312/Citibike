"""Bounded AIR-02 Spark master observation in one isolated read-only subprocess.

The default observation deadline is 10 seconds, followed by at most the trusted
cleanup budget (default 1 second) for TERM/KILL/wait. Scheduling and kernel syscall
overshoot remain measurable; this is not a claim that reap completes at exactly
10 seconds. No launcher lifecycle timeout or safety routine is changed here.
Linux workers request parent-death SIGKILL; other platforms cannot promise that
hard parent death cleans up the reader. Normal exits and SIGTERM always execute
the parent's bounded cleanup. Only the parent's own reader PID is signalled.
"""
import json
import math
import os
from pathlib import Path
import selectors
import signal
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


MAX_BYTES=1024*1024


class SparkReadError(RuntimeError):
    """UNKNOWN observation: callers must fail closed, never infer Spark idle."""


def _need(condition, message):
    if not condition:
        raise SparkReadError(message)


def _endpoint(base):
    _need(type(base) is str and base.isascii() and not any(ord(c)<33 for c in base),
          "invalid trusted Spark master base")
    try:
        parsed=urlsplit(base)
        port=parsed.port
        _need(parsed.scheme in ("http","https") and bool(parsed.hostname)
              and parsed.username is None and parsed.password is None
              and parsed.path in ("","/") and not parsed.query and not parsed.fragment
              and (port is None or 1<=port<=65535),"invalid trusted Spark master origin")
    except ValueError as exc:
        raise SparkReadError("invalid trusted Spark master origin") from exc
    return urlunsplit((parsed.scheme,parsed.netloc,"/json/","",""))


def _pairs(items):
    result={}
    for key,value in items:
        _need(key not in result,"duplicate JSON field")
        result[key]=value
    return result


def _schema(value):
    _need(type(value) is dict and value.get("status")=="ALIVE","unknown Spark master status")
    for field in ("aliveworkers","cores","coresused"):
        _need(type(value.get(field)) is int and value[field]>=0,"unknown Spark capacity")
    _need(value["coresused"]<=value["cores"],"inconsistent Spark core observation")
    apps=value.get("activeapps")
    _need(type(apps) is list,"missing known active-app list")
    ids=set()
    for app in apps:
        _need(type(app) is dict,"malformed active application")
        for field in ("id","name"):
            text=app.get(field)
            _need(type(text) is str and bool(text) and text==text.strip()
                  and not any(ord(char)<32 for char in text),"unknown active application identity")
        _need(app.get("state") in ("WAITING","RUNNING"),"unknown active application state")
        _need(app["id"] not in ids,"duplicate active application")
        ids.add(app["id"])
    return value


def _decode(raw):
    _need(len(raw)<=MAX_BYTES,"Spark JSON exceeds 1 MiB")
    def nonfinite(value):
        raise SparkReadError("nonfinite Spark JSON")
    def integer(text):
        _need(len(text)<=20,"oversize JSON integer")
        return int(text)
    def floating(text):
        _need(len(text)<=64,"oversize JSON number")
        value=float(text)
        _need(math.isfinite(value),"nonfinite JSON number")
        return value
    try:
        parsed=json.loads(raw.decode("utf-8"),object_pairs_hook=_pairs,
                          parse_constant=nonfinite,parse_int=integer,parse_float=floating)
        return _schema(parsed)
    except (ValueError,UnicodeError,RecursionError) as exc:
        raise SparkReadError("malformed Spark JSON") from exc


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,req,fp,code,msg,headers,newurl):
        return None


def _parent_death(expected):
    # Called only inside the fixed worker, never in a launcher/writer process.
    if sys.platform.startswith("linux"):
        import ctypes
        libc=ctypes.CDLL(None,use_errno=True)
        _need(libc.prctl(1,signal.SIGKILL,0,0,0)==0,"could not set reader parent-death signal")
        _need(os.getppid()==expected,"reader parent exited before initialization")


def _worker(base, parent_pid):
    try:
        _parent_death(parent_pid)
        endpoint=_endpoint(base)
        request=Request(endpoint,method="GET",headers={"Accept":"application/json"})
        with build_opener(_NoRedirect()).open(request,timeout=10) as response:
            _need(response.status==200,"Spark HTTP failure")
            length=response.headers.get("Content-Length")
            if length is not None:
                _need(length.isascii() and length.isdigit() and int(length)<=MAX_BYTES,
                      "oversize or invalid Spark response length")
            raw=response.read(MAX_BYTES+1)
            # A bounded HTTPResponse.read(amt) can return a complete JSON prefix
            # at premature EOF without raising IncompleteRead. Require the
            # declared transport body in full before interpreting idle/busy.
            if length is not None:
                _need(len(raw)==int(length),"incomplete Spark response body")
        value=_decode(raw)
        encoded=json.dumps(value,ensure_ascii=True,allow_nan=False,separators=(",",":")).encode("ascii")
        _need(len(encoded)<=MAX_BYTES,"normalized Spark JSON exceeds 1 MiB")
        sys.stdout.buffer.write(encoded)
        sys.stdout.buffer.flush()
        return 0
    except Exception:
        # Diagnostics cannot include a credential-bearing server response.
        return 1


def _reap(proc, cleanup_timeout):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=cleanup_timeout/2)
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=cleanup_timeout/2)
            except subprocess.TimeoutExpired as exc:
                raise SparkReadError("UNKNOWN: reader reap unconfirmed after SIGKILL") from exc
    else:
        proc.wait()


def bounded_fetch(url, *, timeout=10.0, cleanup_timeout=1.0):
    """Return validated full Spark JSON, or raise SparkReadError (UNKNOWN).

    URLs are trusted deployment origins, never DagRun input. Keyword budgets are
    for trusted callers/tests; no environment variable changes the default.
    Signal chaining requires the main thread; other threads fail before spawn.
    """
    _endpoint(url)
    for value,maximum in ((timeout,10),(cleanup_timeout,2)):
        _need(type(value) in (int,float) and math.isfinite(value) and 0<value<=maximum,
              "invalid trusted observation/cleanup budget")
    _need(threading.current_thread() is threading.main_thread(),
          "Spark observation must run in the main thread")
    state={"cancelled":False}
    previous=signal.getsignal(signal.SIGTERM)
    def cancelled(signum, frame):
        state["cancelled"]=True
        if callable(previous):
            previous(signum,frame)
    proc=None
    selector=None
    limit=time.monotonic()+timeout
    signal.signal(signal.SIGTERM,cancelled)
    try:
        proc=subprocess.Popen(
            [sys.executable,"-I",str(Path(__file__).resolve()),"--worker",url,str(os.getpid())],
            stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
            close_fds=True)
        selector=selectors.DefaultSelector()
        selector.register(proc.stdout,selectors.EVENT_READ)
        data=bytearray()
        while True:
            _need(not state["cancelled"],"Spark observation cancelled")
            remaining=limit-time.monotonic()
            _need(remaining>0,"Spark observation deadline exceeded")
            if not selector.select(min(remaining,.05)):
                continue
            chunk=os.read(proc.stdout.fileno(),min(65536,MAX_BYTES+1-len(data)))
            if not chunk:
                break
            data.extend(chunk)
            _need(len(data)<=MAX_BYTES,"reader output exceeds 1 MiB")
        _need(not state["cancelled"],"Spark observation cancelled")
        remaining=limit-time.monotonic()
        _need(remaining>0,"Spark observation deadline exceeded")
        try:
            status=proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired as exc:
            raise SparkReadError("Spark observation deadline exceeded") from exc
        _need(status==0,"Spark master observation is UNKNOWN")
        value=_decode(bytes(data))
        _need(not state["cancelled"],"Spark observation cancelled")
        _need(time.monotonic()<limit,"Spark observation deadline exceeded")
        return value
    except SparkReadError:
        raise
    except (OSError,ValueError,subprocess.SubprocessError) as exc:
        raise SparkReadError("Spark reader subprocess/protocol failure") from exc
    finally:
        try:
            if proc is not None:
                _reap(proc,cleanup_timeout)
        finally:
            if selector is not None:
                selector.close()
            if proc is not None and proc.stdout is not None:
                proc.stdout.close()
            signal.signal(signal.SIGTERM,previous)


def main(argv=None):
    values=sys.argv[1:] if argv is None else argv
    if len(values)!=3 or values[0]!="--worker" or not values[2].isascii() or not values[2].isdigit():
        return 2
    return _worker(values[1],int(values[2]))


if __name__=="__main__":
    raise SystemExit(main())
