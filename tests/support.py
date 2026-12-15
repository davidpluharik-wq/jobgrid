"""Shared helpers for jobgrid tests: clocks, CLI runners and HTTP servers."""

from __future__ import annotations

import http.client
import io
import json
import re
import select
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from jobgrid.server import JobGridHTTPServer, create_server
from jobgrid.store import QueueStore, init_db

ROOT = Path(__file__).resolve().parent.parent


class FixedClock:
    """A manually advanced UTC clock for deterministic storage tests."""

    def __init__(self, text: str = "2026-02-01T12:00:00Z") -> None:
        self.moment = datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.moment

    def set(self, text: str) -> None:
        self.moment = datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)

    def advance(self, seconds: float) -> None:
        self.moment = self.moment + timedelta(seconds=seconds)


def make_database(directory: Path, name: str = "jobs.db") -> Path:
    path = directory / name
    init_db(path)
    return path


def run_cli(*args: str, timeout: float = 25.0) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "jobgrid", *args],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def run_json(*args: str, expect: int = 0) -> Any:
    proc = run_cli(*args)
    if proc.returncode != expect:
        raise AssertionError(
            "jobgrid {} exited {} (expected {}): {}{}".format(
                " ".join(args), proc.returncode, expect, proc.stdout, proc.stderr
            )
        )
    return json.loads(proc.stdout)


def invoke_cli(*args: str) -> subprocess.CompletedProcess:
    """Run ``jobgrid.cli.main`` in-process, capturing text and SystemExit codes.

    Most CLI tests use this to avoid paying interpreter startup for every command;
    subprocess tests cover the real process boundary and the worker tests exercise real
    subprocess exit codes end to end.
    """
    from jobgrid.cli import main

    stdout = io.StringIO()
    stderr = io.StringIO()
    try:
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = main(list(args))
    except SystemExit as exc:
        if exc.code is None:
            code = 0
        elif isinstance(exc.code, int):
            code = exc.code
        else:
            stderr.write(str(exc.code))
            code = 1
    return subprocess.CompletedProcess(
        ["jobgrid", *args], code, stdout.getvalue(), stderr.getvalue()
    )


def http_call(
    port: int,
    method: str,
    target: str,
    body: Any = None,
    raw_body: Optional[bytes] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: float = 10.0,
) -> Tuple[int, Dict[str, str], bytes]:
    request_headers: Dict[str, str] = dict(headers or {})
    data: Optional[bytes]
    if raw_body is not None:
        data = raw_body
    elif body is not None:
        data = json.dumps(body).encode("utf-8")
        request_headers.setdefault("Content-Type", "application/json")
    else:
        data = None
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request(method, target, body=data, headers=request_headers)
        response = connection.getresponse()
        payload = response.read()
        response_headers = {name.lower(): value for name, value in response.getheaders()}
        return response.status, response_headers, payload
    finally:
        connection.close()


def http_json(
    port: int,
    method: str,
    target: str,
    body: Any = None,
    raw_body: Optional[bytes] = None,
    headers: Optional[Dict[str, str]] = None,
) -> Tuple[int, Dict[str, str], Any]:
    status, response_headers, payload = http_call(
        port, method, target, body=body, raw_body=raw_body, headers=headers
    )
    try:
        decoded = json.loads(payload.decode("utf-8")) if payload else None
    except (ValueError, UnicodeDecodeError):
        decoded = payload
    return status, response_headers, decoded


class RunningHTTPServer:
    """Run an in-process jobgrid server on an ephemeral localhost port."""

    def __init__(self, db: Path, clock: Any = None) -> None:
        self.db = db
        self.clock = clock
        self.server: Optional[JobGridHTTPServer] = None
        self.thread: Optional[threading.Thread] = None

    def start(self) -> "RunningHTTPServer":
        self.server = create_server(self.db, host="127.0.0.1", port=0, clock=self.clock)
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.02},
            daemon=True,
        )
        self.thread.start()
        return self

    @property
    def port(self) -> int:
        if self.server is None:
            raise RuntimeError("server is not running")
        return int(self.server.server_address[1])

    @property
    def url(self) -> str:
        return "http://127.0.0.1:{}".format(self.port)

    def stop(self) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self.server = None
        if self.thread is not None:
            self.thread.join(timeout=5)
            self.thread = None

    def __enter__(self) -> "RunningHTTPServer":
        return self.start()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()


class TempDirMixin:
    """unittest mixin creating and cleaning a temporary directory per test."""

    tmp: Path

    def setUp(self) -> None:
        super().setUp()
        holder = tempfile.TemporaryDirectory(prefix="jobgrid-test-")
        self.addCleanup(holder.cleanup)
        self.tmp = Path(holder.name)


class ServerProcess:
    """Run ``jobgrid serve ... --port 0`` in a subprocess and read its ready line."""

    def __init__(self, db: Path, extra: Tuple[str, ...] = ()) -> None:
        self.db = db
        self.extra = extra
        self.process: Optional[subprocess.Popen] = None
        self.port: Optional[int] = None

    def start(self) -> "ServerProcess":
        self.process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "jobgrid",
                "serve",
                str(self.db),
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                *self.extra,
            ],
            cwd=str(ROOT),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        assert self.process.stdout is not None
        ready, _, _ = select.select([self.process.stdout], [], [], 10.0)
        if not ready:
            self.kill()
            raise RuntimeError("server did not print a listening line within 10 seconds")
        line = self.process.stdout.readline()
        match = re.match(r"^listening on http://127\.0\.0\.1:(\d+)\n?$", line)
        if not match:
            stderr = ""
            if self.process.poll() is not None and self.process.stderr is not None:
                stderr = self.process.stderr.read()
            self.kill()
            raise RuntimeError("unexpected ready line {!r}: {}".format(line, stderr))
        self.port = int(match.group(1))
        return self

    @property
    def url(self) -> str:
        if self.port is None:
            raise RuntimeError("server has not started")
        return "http://127.0.0.1:{}".format(self.port)

    def terminate(self, timeout: float = 10.0) -> Tuple[int, str, str]:
        if self.process is None:
            raise RuntimeError("server is not running")
        process = self.process
        if process.poll() is None:
            process.terminate()
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate(timeout=timeout)
        self.process = None
        return process.returncode, stdout, stderr

    def kill(self) -> None:
        process = self.process
        if process is None:
            return
        if process.poll() is None:
            process.kill()
        try:
            process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        self.process = None

    def __enter__(self) -> "ServerProcess":
        return self.start()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.kill()


def wait_for(predicate: Any, timeout: float = 5.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


def enqueue(store: QueueStore, payload: Any = None, **kwargs: Any) -> Dict[str, Any]:
    return store.enqueue({"value": payload} if payload is None else payload, **kwargs)
