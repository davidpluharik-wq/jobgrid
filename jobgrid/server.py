"""Small HTTP/1.x server exposing the job queue as JSON."""

from __future__ import annotations

import json
import signal
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlsplit

from . import __version__
from .errors import ConflictError, JobNotFound, StorageError, ValidationError
from .store import (
    DEFAULT_LIMIT,
    MAX_LIMIT,
    QueueStore,
    parse_job_id,
    validate_limit,
    validate_queue,
    validate_state,
)

MAX_BODY_BYTES = 1024 * 1024


class _BadRequest(Exception):
    def __init__(self, code: str, message: str, drain: int = 0) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.drain = drain


def _reject_constant(token: str) -> Any:
    raise ValueError("invalid JSON constant {}".format(token))


def _decode_body(raw: bytes) -> Dict[str, Any]:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise _BadRequest("invalid_json", "request body must be valid UTF-8 JSON") from None
    if not text.strip():
        raise _BadRequest("invalid_json", "request body must be valid JSON")
    try:
        value = json.loads(text, parse_constant=_reject_constant)
    except ValueError as exc:
        raise _BadRequest("invalid_json", "invalid JSON: {}".format(exc)) from None
    if not isinstance(value, dict):
        raise _BadRequest("invalid_request", "request body must be a JSON object")
    return value


def _check_fields(body: Dict[str, Any], allowed: Tuple[str, ...]) -> None:
    unknown = sorted(set(body) - set(allowed))
    if unknown:
        raise ValidationError("unknown field(s): {}".format(", ".join(unknown)))


def _required(body: Dict[str, Any], name: str) -> Any:
    if name not in body:
        raise ValidationError("{} is required".format(name))
    return body[name]


def _limit_from_query(value: str) -> int:
    if not value.isdigit():
        raise ValidationError("limit must be an integer between 1 and {}".format(MAX_LIMIT))
    return validate_limit(int(value))


class JobGridHTTPServer(ThreadingHTTPServer):
    """Threaded HTTP server holding a shared :class:`QueueStore`."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: Tuple[str, int], store: QueueStore) -> None:
        self.store = store
        super().__init__(address, JobGridRequestHandler)


class JobGridRequestHandler(BaseHTTPRequestHandler):
    server_version = "jobgrid/" + __version__
    sys_version = ""
    server: JobGridHTTPServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    # -- transport helpers ------------------------------------------------------

    def _send(
        self,
        status: int,
        payload: Optional[Dict[str, Any]] = None,
        allow: Optional[str] = None,
        body: Optional[bytes] = None,
    ) -> None:
        if body is None:
            body = (
                b""
                if payload is None
                else (
                    json.dumps(payload, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
                    + b"\n"
                )
            )
        try:
            self.send_response(status)
            if status != 204:
                self.send_header("Content-Type", "application/json; charset=utf-8")
            if allow is not None:
                self.send_header("Allow", allow)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            if body and self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def _error(self, status: int, code: str, message: str, allow: Optional[str] = None) -> None:
        self._send(status, {"error": {"code": code, "message": message}}, allow=allow)

    def _read_body(self) -> bytes:
        if self.headers.get("Transfer-Encoding"):
            self.close_connection = True
            raise _BadRequest(
                "invalid_request", "Transfer-Encoding is not supported; send Content-Length"
            )
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            length = 0
        else:
            text = raw_length.strip()
            if not text.isdigit():
                self.close_connection = True
                raise _BadRequest("invalid_request", "invalid Content-Length header")
            length = int(text)
        if length > MAX_BODY_BYTES:
            # Respond first, then drain a moderately oversized body (after the reply has
            # been flushed) so ordinary clients finish sending instead of seeing a reset.
            self.close_connection = True
            drain = length if length <= MAX_BODY_BYTES * 4 else 0
            raise _BadRequest(
                "payload_too_large",
                "request body exceeds {} bytes".format(MAX_BODY_BYTES),
                drain=drain,
            )
        if length == 0:
            return b""
        try:
            data = self.rfile.read(length)
        except OSError:
            self.close_connection = True
            raise _BadRequest("invalid_json", "request body could not be read") from None
        if len(data) != length:
            self.close_connection = True
            raise _BadRequest("invalid_json", "request body is truncated")
        return data

    def _drain_after_reply(self, length: int) -> None:
        """Discard an over-limit request body after the 413 reply is already sent."""
        try:
            self.connection.settimeout(1.0)
            remaining = length
            deadline = time.monotonic() + 2.0
            while remaining > 0 and time.monotonic() < deadline:
                chunk = self.rfile.read(min(65536, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
        except OSError:
            pass

    def _json_body(self) -> Dict[str, Any]:
        return _decode_body(self._read_body())

    def _query(self, allowed: Tuple[str, ...]) -> Dict[str, str]:
        split = urlsplit(self.path)
        parsed = parse_qs(split.query, keep_blank_values=True)
        result: Dict[str, str] = {}
        for key, values in parsed.items():
            if key not in allowed:
                raise ValidationError("unknown query parameter: {}".format(key))
            if len(values) != 1:
                raise ValidationError("query parameter {} must be given once".format(key))
            result[key] = values[0]
        return result

    # -- routing ----------------------------------------------------------------

    def _route(self) -> Tuple[str, Tuple[str, ...], Tuple[str, ...]]:
        path = urlsplit(self.path).path
        if path == "/health":
            return "health", ("GET",), ()
        if path == "/v1/stats":
            return "stats", ("GET",), ()
        if path == "/v1/jobs":
            return "jobs", ("GET", "POST"), ()
        if path == "/v1/leases":
            return "lease", ("POST",), ()
        parts = path.split("/")
        if len(parts) == 4 and parts[0] == "" and parts[1] == "v1" and parts[2] == "jobs":
            job_part = unquote(parts[3])
            if job_part:
                return "job", ("GET",), (job_part,)
        if (
            len(parts) == 5
            and parts[0] == ""
            and parts[1] == "v1"
            and parts[2] == "jobs"
            and parts[4] in ("heartbeat", "complete", "fail")
        ):
            job_part = unquote(parts[3])
            if job_part:
                return "job_" + parts[4], ("POST",), (job_part,)
        return "unknown", (), ()

    def _dispatch(self) -> None:
        try:
            name, allowed, params = self._route()
            if name == "unknown":
                self._error(404, "not_found", "unknown path {}".format(urlsplit(self.path).path))
                return
            if self.command not in allowed:
                self._error(
                    405,
                    "method_not_allowed",
                    "method {} is not allowed for this path".format(self.command),
                    allow=", ".join(allowed),
                )
                return
            handler = getattr(self, "_handle_" + name)
            handler(*params)
        except _BadRequest as exc:
            self._error(
                413 if exc.code == "payload_too_large" else 400,
                exc.code,
                exc.message,
            )
            if exc.drain:
                self._drain_after_reply(exc.drain)
        except ValidationError as exc:
            self._error(400, "invalid_request", str(exc))
        except JobNotFound as exc:
            self._error(404, "not_found", str(exc))
        except ConflictError as exc:
            self._error(409, "conflict", str(exc))
        except StorageError:
            traceback.print_exc(file=sys.stderr)
            self._error(500, "internal_error", "storage error")
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except Exception:  # pragma: no cover - defensive boundary
            traceback.print_exc(file=sys.stderr)
            self._error(500, "internal_error", "internal server error")

    # -- endpoint handlers ------------------------------------------------------

    def _handle_health(self) -> None:
        self._send(200, {"status": "ok", "version": __version__})

    def _handle_stats(self) -> None:
        query = self._query(("queue",))
        queue = query.get("queue")
        if queue is not None:
            queue = validate_queue(queue)
        self._send(200, self.server.store.stats(queue=queue))

    def _handle_jobs(self) -> None:
        if self.command == "POST":
            body = self._json_body()
            _check_fields(body, ("queue", "payload", "priority", "max_attempts", "delay_seconds"))
            payload = _required(body, "payload")
            job = self.server.store.enqueue(
                payload,
                queue=body.get("queue", "default"),
                priority=body.get("priority", 0),
                max_attempts=body.get("max_attempts", 3),
                delay_seconds=body.get("delay_seconds", 0),
            )
            self._send(201, job)
            return
        query = self._query(("queue", "state", "limit"))
        queue = query.get("queue")
        state = query.get("state")
        limit = _limit_from_query(query["limit"]) if "limit" in query else DEFAULT_LIMIT
        jobs = self.server.store.list_jobs(
            queue=None if queue is None else validate_queue(queue),
            state=None if state is None else validate_state(state),
            limit=limit,
        )
        self._send(200, {"jobs": jobs})

    def _handle_job(self, job_part: str) -> None:
        identifier = parse_job_id(job_part)
        job = self.server.store.get_job(identifier)
        if job is None:
            raise JobNotFound(identifier)
        self._send(200, job)

    def _handle_lease(self) -> None:
        body = self._json_body()
        _check_fields(body, ("queue", "worker", "lease_seconds"))
        job = self.server.store.lease(
            queue=_required(body, "queue"),
            worker=_required(body, "worker"),
            lease_seconds=_required(body, "lease_seconds"),
        )
        if job is None:
            self._send(204)
        else:
            self._send(200, {"job": job})

    def _handle_job_heartbeat(self, job_part: str) -> None:
        identifier = parse_job_id(job_part)
        body = self._json_body()
        _check_fields(body, ("worker", "lease_seconds"))
        job = self.server.store.heartbeat(
            identifier,
            worker=_required(body, "worker"),
            lease_seconds=_required(body, "lease_seconds"),
        )
        self._send(200, {"job": job})

    def _handle_job_complete(self, job_part: str) -> None:
        identifier = parse_job_id(job_part)
        body = self._json_body()
        _check_fields(body, ("worker", "result"))
        job = self.server.store.complete(
            identifier,
            worker=_required(body, "worker"),
            result=body.get("result"),
        )
        self._send(200, {"job": job})

    def _handle_job_fail(self, job_part: str) -> None:
        identifier = parse_job_id(job_part)
        body = self._json_body()
        _check_fields(body, ("worker", "error", "retry_after", "permanent"))
        job = self.server.store.fail(
            identifier,
            worker=_required(body, "worker"),
            error=_required(body, "error"),
            retry_after=body.get("retry_after", 0),
            permanent=body.get("permanent", False),
        )
        self._send(200, {"job": job})

    do_GET = _dispatch
    do_POST = _dispatch
    do_PUT = _dispatch
    do_PATCH = _dispatch
    do_DELETE = _dispatch
    do_OPTIONS = _dispatch
    do_HEAD = _dispatch


def create_server(
    db: Path,
    host: str = "127.0.0.1",
    port: int = 8765,
    clock: Optional[Callable[[], Any]] = None,
) -> JobGridHTTPServer:
    """Create a bound server. The database must already be initialized."""
    store = QueueStore(db, clock=clock)
    store.stats()  # validates the database and schema before binding a port
    return JobGridHTTPServer((host, port), store)


def format_host(host: str) -> str:
    return "[{}]".format(host) if ":" in host and not host.startswith("[") else host


def bound_url(server: JobGridHTTPServer, host: Optional[str] = None) -> str:
    address = server.server_address
    chosen_host = host if host is not None else str(address[0])
    return "http://{}:{}".format(format_host(chosen_host), int(address[1]))


def serve_server(
    server: JobGridHTTPServer,
    host: Optional[str] = None,
    on_ready: Optional[Callable[[str], None]] = None,
) -> None:
    """Serve until SIGINT/SIGTERM (or KeyboardInterrupt), then shut down cleanly."""
    stop = threading.Event()
    failures: List[BaseException] = []

    def serve() -> None:
        try:
            server.serve_forever(poll_interval=0.05)
        except BaseException as exc:  # pragma: no cover - defensive
            failures.append(exc)
        finally:
            stop.set()

    previous: Dict[int, Any] = {}

    def request_stop(signum: int, frame: Any) -> None:
        stop.set()

    if threading.current_thread() is threading.main_thread():
        for signum in (signal.SIGINT, signal.SIGTERM):
            try:
                previous[signum] = signal.signal(signum, request_stop)
            except (ValueError, OSError):  # pragma: no cover - platform dependent
                pass
    thread = threading.Thread(target=serve, name="jobgrid-http", daemon=True)
    thread.start()
    try:
        if on_ready is not None:
            on_ready(bound_url(server, host))
        while not stop.wait(0.2):
            pass
        if failures:  # pragma: no cover - serve_forever rarely raises
            raise failures[0]
    except KeyboardInterrupt:  # pragma: no cover - signal handler normally catches it
        pass
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()
        for signum, handler in previous.items():
            try:
                signal.signal(signum, handler)
            except (ValueError, OSError):  # pragma: no cover
                pass
