"""HTTP client and worker loop: lease, execute a command, heartbeat, report."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from .errors import RemoteError
from .store import validate_lease_seconds

STREAM_TAIL_BYTES = 64 * 1024
DEFAULT_LEASE_SECONDS = 30.0
DEFAULT_POLL_INTERVAL = 1.0
DEFAULT_HEARTBEAT_FLOOR = 0.05


def default_heartbeat_interval(lease_seconds: float) -> float:
    """lease_seconds / 3, with a small floor that never exceeds half the lease."""
    return min(lease_seconds / 2.0, max(DEFAULT_HEARTBEAT_FLOOR, lease_seconds / 3.0))


def validate_interval(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("{} must be a positive number".format(field))
    number = float(value)
    if not (number > 0) or number != number or number == float("inf"):
        raise ValueError("{} must be a positive finite number".format(field))
    return number


class JobGridClient:
    """Minimal JSON-over-HTTP client using only the standard library."""

    def __init__(self, url: str, timeout: float = 30.0) -> None:
        split = urlsplit(url)
        if split.scheme not in ("http", "https") or not split.netloc:
            raise ValueError("server URL must be http://HOST:PORT or https://HOST:PORT")
        if split.query or split.fragment:
            raise ValueError("server URL must not contain a query string or fragment")
        self.base = url.rstrip("/")
        self.timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        body: Optional[Dict[str, Any]] = None,
        expect: Sequence[int] = (200,),
    ) -> Any:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = Request(self.base + path, data=data, headers=headers, method=method)
        try:
            with urlopen(request, timeout=self.timeout) as response:
                status = int(response.status)
                raw = response.read()
        except HTTPError as exc:
            status = int(exc.code)
            raw = b""
            try:
                raw = exc.read()
            except OSError:
                pass
            message = "HTTP {}".format(status)
            code = None
            try:
                payload = json.loads(raw.decode("utf-8"))
                error = payload.get("error") if isinstance(payload, dict) else None
                if isinstance(error, dict):
                    code = error.get("code")
                    message = "{}: {}".format(message, error.get("message", "request failed"))
            except (ValueError, UnicodeDecodeError, AttributeError):
                pass
            raise RemoteError(
                "server returned {} at {} {}".format(message, method, path),
                status=status,
                code=code if isinstance(code, str) else None,
            ) from None
        except (URLError, OSError, ValueError) as exc:
            reason = getattr(exc, "reason", exc)
            raise RemoteError("cannot reach {}: {}".format(self.base, reason)) from None
        if status not in expect:
            raise RemoteError(
                "unexpected HTTP {} at {} {}".format(status, method, path), status=status
            )
        if status == 204:
            return None
        try:
            return json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise RemoteError(
                "server returned invalid JSON at {} {}".format(method, path), status=status
            ) from None

    def lease(self, queue: str, worker: str, lease_seconds: float) -> Optional[Dict[str, Any]]:
        payload = self._request(
            "POST",
            "/v1/leases",
            {"queue": queue, "worker": worker, "lease_seconds": lease_seconds},
            expect=(200, 204),
        )
        if payload is None:
            return None
        if not isinstance(payload, dict) or not isinstance(payload.get("job"), dict):
            raise RemoteError("server returned a malformed lease response")
        return payload["job"]

    def heartbeat(self, job_id: int, worker: str, lease_seconds: float) -> Dict[str, Any]:
        payload = self._request(
            "POST",
            "/v1/jobs/{}/heartbeat".format(job_id),
            {"worker": worker, "lease_seconds": lease_seconds},
        )
        return self._job(payload)

    def complete(self, job_id: int, worker: str, result: Any = None) -> Dict[str, Any]:
        payload = self._request(
            "POST",
            "/v1/jobs/{}/complete".format(job_id),
            {"worker": worker, "result": result},
        )
        return self._job(payload)

    def fail(
        self,
        job_id: int,
        worker: str,
        error: str,
        retry_after: float = 0,
        permanent: bool = False,
    ) -> Dict[str, Any]:
        payload = self._request(
            "POST",
            "/v1/jobs/{}/fail".format(job_id),
            {
                "worker": worker,
                "error": error,
                "retry_after": retry_after,
                "permanent": permanent,
            },
        )
        return self._job(payload)

    @staticmethod
    def _job(payload: Any) -> Dict[str, Any]:
        if not isinstance(payload, dict) or not isinstance(payload.get("job"), dict):
            raise RemoteError("server returned a malformed job response")
        return payload["job"]


class _Heartbeat:
    """Background lease extender. A 4xx answer (lost lease) stops it; network errors retry."""

    def __init__(
        self,
        client: JobGridClient,
        job_id: int,
        worker: str,
        lease_seconds: float,
        interval: float,
    ) -> None:
        self.client = client
        self.job_id = job_id
        self.worker = worker
        self.lease_seconds = lease_seconds
        self.interval = interval
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="jobgrid-heartbeat-{}".format(job_id), daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                self.client.heartbeat(self.job_id, self.worker, self.lease_seconds)
            except RemoteError as exc:
                if exc.status is not None and 400 <= exc.status < 500:
                    return
            except Exception:  # pragma: no cover - never let the heartbeat thread die noisily
                continue


def _bounded_capture(stream: Any, chunks: List[bytes], lock: threading.Lock) -> None:
    buffer = bytearray()
    try:
        while True:
            chunk = stream.read(4096)
            if not chunk:
                break
            buffer.extend(chunk)
            if len(buffer) > STREAM_TAIL_BYTES * 2:
                del buffer[: len(buffer) - STREAM_TAIL_BYTES]
    except (OSError, ValueError):
        pass
    finally:
        with lock:
            chunks.append(bytes(buffer[-STREAM_TAIL_BYTES:]))


def _feed_stdin(stream: Any, data: bytes) -> None:
    try:
        stream.write(data)
        stream.flush()
    except (BrokenPipeError, OSError, ValueError):
        pass
    finally:
        try:
            stream.close()
        except (BrokenPipeError, OSError, ValueError):
            pass


def _run_command(
    command: Sequence[str],
    job: Dict[str, Any],
    worker_name: str,
) -> Tuple[Optional[int], str, str, Optional[str]]:
    """Run the command with the payload on stdin.

    Returns ``(exit_code, stdout, stderr, launch_error)``. ``launch_error`` is set when
    the process could not be started at all; the caller reports that as a job failure.
    """
    payload_text = json.dumps(
        job["payload"], ensure_ascii=True, separators=(",", ":"), allow_nan=False
    )
    stdin_bytes = (payload_text + "\n").encode("utf-8")
    env = os.environ.copy()
    env["JOBGRID_JOB_ID"] = str(job["id"])
    env["JOBGRID_QUEUE"] = str(job["queue"])
    env["JOBGRID_ATTEMPT"] = str(job["attempts"])
    env["JOBGRID_WORKER"] = worker_name
    try:
        process = subprocess.Popen(
            list(command),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            shell=False,
        )
    except (OSError, ValueError) as exc:
        return None, "", "", "cannot execute {!r}: {}".format(command[0], exc)

    lock = threading.Lock()
    stdout_chunks: List[bytes] = []
    stderr_chunks: List[bytes] = []
    stdout_reader = threading.Thread(
        target=_bounded_capture, args=(process.stdout, stdout_chunks, lock), daemon=True
    )
    stderr_reader = threading.Thread(
        target=_bounded_capture, args=(process.stderr, stderr_chunks, lock), daemon=True
    )
    stdin_writer = threading.Thread(
        target=_feed_stdin, args=(process.stdin, stdin_bytes), daemon=True
    )
    stdout_reader.start()
    stderr_reader.start()
    stdin_writer.start()
    try:
        exit_code = process.wait()
    finally:
        if process.poll() is None:  # pragma: no cover - only on interruption
            process.kill()
            process.wait()
    stdin_writer.join(timeout=5)
    stdout_reader.join(timeout=5)
    stderr_reader.join(timeout=5)
    with lock:
        stdout = b"".join(stdout_chunks)
        stderr = b"".join(stderr_chunks)
    return (
        int(exit_code),
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
        None,
    )


class Worker:
    """Leases one job at a time, runs its command and reports the outcome."""

    def __init__(
        self,
        client: JobGridClient,
        queue: str,
        name: str,
        command: Sequence[str],
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
        heartbeat_interval: Optional[float] = None,
        poll_interval: float = DEFAULT_POLL_INTERVAL,
    ) -> None:
        self.client = client
        self.queue = queue
        self.name = name
        self.command = list(command)
        self.lease_seconds = validate_lease_seconds(lease_seconds)
        if heartbeat_interval is None:
            heartbeat_interval = default_heartbeat_interval(self.lease_seconds)
        self.heartbeat_interval = validate_interval(heartbeat_interval, "heartbeat")
        self.poll_interval = validate_interval(poll_interval, "poll_interval")

    def run_once(self) -> str:
        """Lease at most one job. Returns ``empty``, ``done`` or ``failed``."""
        job = self.client.lease(self.queue, self.name, self.lease_seconds)
        if job is None:
            return "empty"
        return self.process(job)

    def process(self, job: Dict[str, Any]) -> str:
        job_id = int(job["id"])
        heartbeat = _Heartbeat(
            self.client,
            job_id,
            self.name,
            self.lease_seconds,
            self.heartbeat_interval,
        )
        heartbeat.start()
        try:
            exit_code, stdout, stderr, launch_error = _run_command(self.command, job, self.name)
            if launch_error is not None:
                self.client.fail(job_id, self.name, launch_error)
                return "failed"
            if exit_code == 0:
                result = {"result": {"exit_code": 0, "stdout": stdout, "stderr": stderr}}
                self.client.complete(job_id, self.name, result)
                return "done"
            detail = stderr.strip()
            error = "command exited with code {}".format(exit_code)
            if detail:
                error = "{}: {}".format(error, detail)
            self.client.fail(job_id, self.name, error)
            return "failed"
        finally:
            heartbeat.stop()


def run_worker(
    worker: Worker,
    once: bool,
    output: Optional[Callable[[str], None]] = None,
    sleeper: Callable[[float], None] = None,
) -> int:
    """Run the polling loop and return the CLI exit code (0 done, 1 failed, 2 error)."""
    import time

    emit = output or (lambda text: print(text, flush=True))
    sleep = sleeper or time.sleep
    try:
        while True:
            outcome = worker.run_once()
            if outcome == "empty":
                if once:
                    emit("no job available")
                    return 0
                sleep(worker.poll_interval)
                continue
            if once:
                return 0 if outcome == "done" else 1
    except KeyboardInterrupt:
        return 0
    except RemoteError as exc:
        print("jobgrid: {}".format(exc), file=sys.stderr)
        return 2
