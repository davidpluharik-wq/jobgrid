"""SQLite storage and the job state machine.

Every public method opens its own connection, so a :class:`QueueStore` can be shared
between threads. Write operations run in ``BEGIN IMMEDIATE`` transactions; SQLite's
write lock plus the busy timeout make lease acquisition atomic across connections and
processes. All time comes from an injectable ``clock`` returning an aware UTC datetime.
"""

from __future__ import annotations

import json
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from .errors import ConflictError, JobNotFound, StorageError, ValidationError

SCHEMA_VERSION = 1
DEFAULT_QUEUE = "default"
DEFAULT_MAX_ATTEMPTS = 3
MAX_LEASE_SECONDS = 86400.0
MAX_QUEUE_LENGTH = 64
MAX_WORKER_LENGTH = 128
DEFAULT_LIMIT = 50
MAX_LIMIT = 500
STATES = ("queued", "leased", "done", "dead")
INT_MIN = -(2**31)
INT_MAX = 2**31 - 1

JOB_FIELDS = (
    "id",
    "queue",
    "payload",
    "state",
    "priority",
    "attempts",
    "max_attempts",
    "available_at",
    "created_at",
    "updated_at",
    "lease_until",
    "worker",
    "result",
    "last_error",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobgrid_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue TEXT NOT NULL,
    payload TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'leased', 'done', 'dead')),
    priority INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    available_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    lease_until TEXT,
    worker TEXT,
    result TEXT,
    last_error TEXT,
    available_at_us INTEGER NOT NULL,
    lease_until_us INTEGER
);
CREATE INDEX IF NOT EXISTS jobs_claim
    ON jobs (queue, state, priority DESC, created_at ASC, id ASC);
CREATE INDEX IF NOT EXISTS jobs_state ON jobs (state);
"""

Clock = Callable[[], datetime]
PathLike = Union[str, Path]


def utc_now() -> datetime:
    """Return the current time as an aware UTC datetime."""
    return datetime.now(timezone.utc)


def _check_text(value: Any, field: str, limit: int) -> str:
    if not isinstance(value, str):
        raise ValidationError("{} must be a string".format(field))
    text = value.strip()
    if not text:
        raise ValidationError("{} must not be empty".format(field))
    if len(text) > limit:
        raise ValidationError("{} must be at most {} characters".format(field, limit))
    if any(ord(char) < 32 or ord(char) == 127 for char in text):
        raise ValidationError("{} must not contain control characters".format(field))
    return text


def validate_queue(value: Any) -> str:
    return _check_text(value, "queue", MAX_QUEUE_LENGTH)


def validate_worker(value: Any) -> str:
    return _check_text(value, "worker", MAX_WORKER_LENGTH)


def validate_state(value: Any) -> str:
    if not isinstance(value, str) or value not in STATES:
        raise ValidationError("state must be one of: {}".format(", ".join(STATES)))
    return value


def _integer(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError("{} must be an integer".format(field))
    return value


def validate_priority(value: Any) -> int:
    number = _integer(value, "priority")
    if not INT_MIN <= number <= INT_MAX:
        raise ValidationError("priority must be between {} and {}".format(INT_MIN, INT_MAX))
    return number


def validate_max_attempts(value: Any) -> int:
    number = _integer(value, "max_attempts")
    if number < 1:
        raise ValidationError("max_attempts must be at least 1")
    if number > INT_MAX:
        raise ValidationError("max_attempts must be at most {}".format(INT_MAX))
    return number


def validate_attempts_like(value: Any, field: str) -> int:
    number = _integer(value, field)
    if number < 1:
        raise ValidationError("{} must be at least 1".format(field))
    if number > INT_MAX:
        raise ValidationError("{} must be at most {}".format(field, INT_MAX))
    return number


def _number(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValidationError("{} must be a number".format(field))
    number = float(value)
    if not math.isfinite(number):
        raise ValidationError("{} must be finite".format(field))
    return number


def validate_lease_seconds(value: Any) -> float:
    number = _number(value, "lease_seconds")
    if number <= 0:
        raise ValidationError("lease_seconds must be positive")
    if number > MAX_LEASE_SECONDS:
        raise ValidationError("lease_seconds must be at most 86400")
    return number


def validate_delay_seconds(value: Any) -> float:
    number = _number(value, "delay_seconds")
    if number < 0:
        raise ValidationError("delay_seconds must be at least 0")
    return number


def validate_retry_after(value: Any) -> float:
    number = _number(value, "retry_after")
    if number < 0:
        raise ValidationError("retry_after must be at least 0")
    return number


def validate_limit(value: Any) -> int:
    number = _integer(value, "limit")
    if not 1 <= number <= MAX_LIMIT:
        raise ValidationError("limit must be between 1 and {}".format(MAX_LIMIT))
    return number


def validate_error(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValidationError("error must be a non-empty string")
    return value


def encode_json(value: Any, field: str) -> str:
    """Serialize a JSON value compactly, rejecting NaN/Infinity and non-JSON objects."""
    try:
        return json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValidationError("{} is not valid JSON: {}".format(field, exc)) from None


def decode_json(text: Optional[str]) -> Any:
    if text is None:
        return None
    try:
        return json.loads(text)
    except ValueError as exc:  # pragma: no cover - only reachable with a corrupted database
        raise StorageError("corrupted JSON in database: {}".format(exc)) from None


EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
ONE_MICROSECOND = timedelta(microseconds=1)


def utc_text(moment: datetime) -> str:
    """Format an aware datetime as UTC text rounded down to whole seconds."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_microseconds(moment: datetime) -> int:
    """Exact integer microseconds since the Unix epoch for an aware datetime."""
    return (moment.astimezone(timezone.utc) - EPOCH) // ONE_MICROSECOND


def from_microseconds(value: int) -> datetime:
    return EPOCH + timedelta(microseconds=value)


def us_text(value: int, field: str) -> str:
    try:
        return utc_text(from_microseconds(value))
    except (OverflowError, OSError, ValueError):
        raise ValidationError("{} is too large".format(field)) from None


def future_us(now_us: int, seconds: float, field: str) -> int:
    target = now_us + int(round(seconds * 1_000_000))
    # Formatting below is the public overflow check; do it early for a clear error.
    us_text(target, field)
    return target


def _connect(path: PathLike, wal: bool = True) -> sqlite3.Connection:
    try:
        connection = sqlite3.connect(str(path), timeout=15.0, isolation_level=None)
    except (sqlite3.Error, OSError) as exc:
        raise StorageError("cannot open database {}: {}".format(path, exc)) from None
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA busy_timeout = 15000")
        if wal:
            connection.execute("PRAGMA journal_mode = WAL")
    except sqlite3.Error as exc:
        connection.close()
        raise StorageError("cannot open database {}: {}".format(path, exc)) from None
    return connection


def _schema_version(connection: sqlite3.Connection) -> Optional[int]:
    table = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'jobgrid_meta'"
    ).fetchone()
    if table is None:
        return None
    row = connection.execute(
        "SELECT value FROM jobgrid_meta WHERE key = 'schema_version'"
    ).fetchone()
    if row is None:
        return None
    try:
        return int(row[0])
    except (TypeError, ValueError):
        return None


def _require_initialized(connection: sqlite3.Connection, path: PathLike) -> None:
    try:
        version = _schema_version(connection)
    except sqlite3.Error as exc:
        raise StorageError("cannot open database {}: {}".format(path, exc)) from None
    if version is None:
        raise StorageError("database {} is not initialized; run `jobgrid init`".format(path))
    if version != SCHEMA_VERSION:
        raise StorageError(
            "database {} has schema version {}, expected {}".format(path, version, SCHEMA_VERSION)
        )


def init_db(path: PathLike) -> None:
    """Create the schema if needed. Safe to call repeatedly on an initialized database."""
    connection = _connect(path)
    try:
        connection.execute("BEGIN IMMEDIATE")
        try:
            for statement in SCHEMA.strip().split(";"):
                if statement.strip():
                    connection.execute(statement)
            version = _schema_version(connection)
            if version is None:
                connection.execute(
                    "INSERT INTO jobgrid_meta (key, value) VALUES ('schema_version', ?)",
                    (str(SCHEMA_VERSION),),
                )
            elif version != SCHEMA_VERSION:
                raise StorageError(
                    "database {} has schema version {}, expected {}".format(
                        path, version, SCHEMA_VERSION
                    )
                )
            connection.execute("PRAGMA user_version = {}".format(SCHEMA_VERSION))
            connection.execute("COMMIT")
        except BaseException:
            connection.execute("ROLLBACK")
            raise
    except sqlite3.Error as exc:
        raise StorageError("cannot initialize database {}: {}".format(path, exc)) from None
    finally:
        connection.close()


def _row_to_job(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "queue": row["queue"],
        "payload": decode_json(row["payload"]),
        "state": row["state"],
        "priority": row["priority"],
        "attempts": row["attempts"],
        "max_attempts": row["max_attempts"],
        "available_at": row["available_at"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "lease_until": row["lease_until"],
        "worker": row["worker"],
        "result": decode_json(row["result"]),
        "last_error": row["last_error"],
    }


def _fetch(connection: sqlite3.Connection, job_id: int) -> Optional[Dict[str, Any]]:
    row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    return None if row is None else _row_to_job(row)


class QueueStore:
    """SQLite-backed job store with one connection per call."""

    def __init__(self, path: PathLike, clock: Optional[Clock] = None) -> None:
        self.path = Path(path)
        self._clock = clock or utc_now

    def _now(self) -> datetime:
        moment = self._clock()
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return moment.astimezone(timezone.utc)

    def _open(self, wal: bool = True) -> sqlite3.Connection:
        connection = _connect(self.path, wal=wal)
        try:
            _require_initialized(connection, self.path)
        except BaseException:
            connection.close()
            raise
        return connection

    def _write(self, operation: Callable[[sqlite3.Connection], Any]) -> Any:
        connection = self._open(wal=True)
        try:
            connection.execute("BEGIN IMMEDIATE")
            try:
                result = operation(connection)
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            connection.execute("COMMIT")
            return result
        except sqlite3.Error as exc:
            raise StorageError("database error: {}".format(exc)) from None
        finally:
            connection.close()

    def _read(self, operation: Callable[[sqlite3.Connection], Any]) -> Any:
        # Readers leave the journal mode alone so read-only commands do not rewrite the
        # database header or create WAL side files next to a shipped rollback-journal DB.
        connection = self._open(wal=False)
        try:
            return operation(connection)
        except sqlite3.Error as exc:
            raise StorageError("database error: {}".format(exc)) from None
        finally:
            connection.close()

    # -- commands ---------------------------------------------------------------

    def enqueue(
        self,
        payload: Any,
        queue: Any = DEFAULT_QUEUE,
        priority: Any = 0,
        max_attempts: Any = DEFAULT_MAX_ATTEMPTS,
        delay_seconds: Any = 0,
    ) -> Dict[str, Any]:
        queue_name = validate_queue(queue)
        priority_value = validate_priority(priority)
        attempts_limit = validate_max_attempts(max_attempts)
        delay = validate_delay_seconds(delay_seconds)
        payload_text = encode_json(payload, "payload")
        now = self._now()
        now_text = utc_text(now)
        now_us = to_microseconds(now)
        available_us = future_us(now_us, delay, "delay_seconds")
        available_at = us_text(available_us, "delay_seconds")

        def operation(connection: sqlite3.Connection) -> Dict[str, Any]:
            cursor = connection.execute(
                """
                INSERT INTO jobs (
                    queue, payload, state, priority, attempts, max_attempts,
                    available_at, created_at, updated_at, lease_until, worker,
                    result, last_error, available_at_us, lease_until_us
                ) VALUES (?, ?, 'queued', ?, 0, ?, ?, ?, ?, NULL, NULL, NULL, NULL, ?, NULL)
                """,
                (
                    queue_name,
                    payload_text,
                    priority_value,
                    attempts_limit,
                    available_at,
                    now_text,
                    now_text,
                    available_us,
                ),
            )
            job = _fetch(connection, int(cursor.lastrowid))
            assert job is not None
            return job

        return self._write(operation)

    def lease(self, queue: Any, worker: Any, lease_seconds: Any) -> Optional[Dict[str, Any]]:
        queue_name = validate_queue(queue)
        worker_name = validate_worker(worker)
        seconds = validate_lease_seconds(lease_seconds)
        now = self._now()
        now_text = utc_text(now)
        now_us = to_microseconds(now)
        lease_until_us = future_us(now_us, seconds, "lease_seconds")
        lease_until = us_text(lease_until_us, "lease_seconds")

        def operation(connection: sqlite3.Connection) -> Optional[Dict[str, Any]]:
            while True:
                row = connection.execute(
                    """
                    SELECT * FROM jobs
                    WHERE queue = ? AND (
                        (state = 'queued' AND available_at_us <= ?) OR
                        (state = 'leased' AND lease_until_us IS NOT NULL AND lease_until_us <= ?)
                    )
                    ORDER BY priority DESC, created_at ASC, id ASC
                    LIMIT 1
                    """,
                    (queue_name, now_us, now_us),
                ).fetchone()
                if row is None:
                    return None
                job_id = int(row["id"])
                if int(row["attempts"]) + 1 > int(row["max_attempts"]):
                    connection.execute(
                        """
                        UPDATE jobs
                        SET state = 'dead',
                            lease_until = NULL,
                            lease_until_us = NULL,
                            last_error = COALESCE(last_error, 'max attempts exceeded'),
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (now_text, job_id),
                    )
                    continue
                connection.execute(
                    """
                    UPDATE jobs
                    SET state = 'leased',
                        worker = ?,
                        lease_until = ?,
                        lease_until_us = ?,
                        attempts = attempts + 1,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (worker_name, lease_until, lease_until_us, now_text, job_id),
                )
                return _fetch(connection, job_id)

        return self._write(operation)

    def heartbeat(self, job_id: Any, worker: Any, lease_seconds: Any) -> Dict[str, Any]:
        identifier = validate_attempts_like(job_id, "job id")
        worker_name = validate_worker(worker)
        seconds = validate_lease_seconds(lease_seconds)
        now = self._now()
        now_text = utc_text(now)
        now_us = to_microseconds(now)
        lease_until_us = future_us(now_us, seconds, "lease_seconds")
        lease_until = us_text(lease_until_us, "lease_seconds")

        def operation(connection: sqlite3.Connection) -> Dict[str, Any]:
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (identifier,)).fetchone()
            if row is None:
                raise JobNotFound(identifier)
            self._require_lease(row, worker_name, now_us)
            connection.execute(
                """
                UPDATE jobs
                SET lease_until = ?, lease_until_us = ?, updated_at = ?
                WHERE id = ?
                """,
                (lease_until, lease_until_us, now_text, identifier),
            )
            job = _fetch(connection, identifier)
            assert job is not None
            return job

        return self._write(operation)

    def complete(self, job_id: Any, worker: Any, result: Any = None) -> Dict[str, Any]:
        identifier = validate_attempts_like(job_id, "job id")
        worker_name = validate_worker(worker)
        result_text = encode_json(result, "result")
        now = self._now()
        now_text = utc_text(now)
        now_us = to_microseconds(now)

        def operation(connection: sqlite3.Connection) -> Dict[str, Any]:
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (identifier,)).fetchone()
            if row is None:
                raise JobNotFound(identifier)
            self._require_lease(row, worker_name, now_us)
            # The worker stays on the row as a record of who ran the job; the lease ends.
            connection.execute(
                """
                UPDATE jobs
                SET state = 'done',
                    result = ?,
                    lease_until = NULL,
                    lease_until_us = NULL,
                    updated_at = ?
                WHERE id = ?
                """,
                (result_text, now_text, identifier),
            )
            job = _fetch(connection, identifier)
            assert job is not None
            return job

        return self._write(operation)

    def fail(
        self,
        job_id: Any,
        worker: Any,
        error: Any,
        retry_after: Any = 0,
        permanent: Any = False,
    ) -> Dict[str, Any]:
        identifier = validate_attempts_like(job_id, "job id")
        worker_name = validate_worker(worker)
        error_text = validate_error(error)
        delay = validate_retry_after(retry_after)
        if not isinstance(permanent, bool):
            raise ValidationError("permanent must be a boolean")
        now = self._now()
        now_text = utc_text(now)
        now_us = to_microseconds(now)
        available_us = future_us(now_us, delay, "retry_after")
        available_at = us_text(available_us, "retry_after")

        def operation(connection: sqlite3.Connection) -> Dict[str, Any]:
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (identifier,)).fetchone()
            if row is None:
                raise JobNotFound(identifier)
            self._require_lease(row, worker_name, now_us)
            if permanent or int(row["attempts"]) >= int(row["max_attempts"]):
                connection.execute(
                    """
                    UPDATE jobs
                    SET state = 'dead',
                        lease_until = NULL,
                        lease_until_us = NULL,
                        last_error = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (error_text, now_text, identifier),
                )
            else:
                connection.execute(
                    """
                    UPDATE jobs
                    SET state = 'queued',
                        available_at = ?,
                        available_at_us = ?,
                        worker = NULL,
                        lease_until = NULL,
                        lease_until_us = NULL,
                        last_error = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (available_at, available_us, error_text, now_text, identifier),
                )
            job = _fetch(connection, identifier)
            assert job is not None
            return job

        return self._write(operation)

    # -- queries ----------------------------------------------------------------

    def get_job(self, job_id: Any) -> Optional[Dict[str, Any]]:
        identifier = validate_attempts_like(job_id, "job id")
        return self._read(lambda connection: _fetch(connection, identifier))

    def list_jobs(
        self,
        queue: Optional[Any] = None,
        state: Optional[Any] = None,
        limit: Any = DEFAULT_LIMIT,
    ) -> List[Dict[str, Any]]:
        queue_name = None if queue is None else validate_queue(queue)
        state_name = None if state is None else validate_state(state)
        limit_value = validate_limit(limit)
        clauses: List[str] = []
        params: List[Any] = []
        if queue_name is not None:
            clauses.append("queue = ?")
            params.append(queue_name)
        if state_name is not None:
            clauses.append("state = ?")
            params.append(state_name)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        params.append(limit_value)

        def operation(connection: sqlite3.Connection) -> List[Dict[str, Any]]:
            rows = connection.execute(
                "SELECT * FROM jobs{} ORDER BY id ASC LIMIT ?".format(where), params
            ).fetchall()
            return [_row_to_job(row) for row in rows]

        return self._read(operation)

    def stats(self, queue: Optional[Any] = None) -> Dict[str, Any]:
        queue_name = None if queue is None else validate_queue(queue)

        def operation(connection: sqlite3.Connection) -> Dict[str, Any]:
            if queue_name is None:
                rows = connection.execute(
                    "SELECT queue, state, COUNT(*) AS count FROM jobs GROUP BY queue, state"
                ).fetchall()
            else:
                rows = connection.execute(
                    "SELECT queue, state, COUNT(*) AS count FROM jobs "
                    "WHERE queue = ? GROUP BY queue, state",
                    (queue_name,),
                ).fetchall()
            queues: Dict[str, Dict[str, int]] = {}
            totals = {state: 0 for state in STATES}
            for row in rows:
                bucket = queues.setdefault(row["queue"], {state: 0 for state in STATES})
                count = int(row["count"])
                bucket[row["state"]] = count
                totals[row["state"]] += count
            return {
                "queues": {name: queues[name] for name in sorted(queues)},
                "totals": totals,
            }

        return self._read(operation)

    @staticmethod
    def _require_lease(row: sqlite3.Row, worker: str, now_us: int) -> None:
        job_id = int(row["id"])
        if row["state"] != "leased":
            raise ConflictError("job {} is not leased (state is {})".format(job_id, row["state"]))
        if row["worker"] != worker:
            raise ConflictError("job {} is leased by another worker".format(job_id))
        lease_until_us = row["lease_until_us"]
        if lease_until_us is None or int(lease_until_us) <= now_us:
            raise ConflictError("lease for job {} has expired".format(job_id))


def parse_job_id(value: Any) -> int:
    """Parse a job id from an HTTP path or CLI argument, accepting positive integers only."""
    if isinstance(value, bool):
        raise ValidationError("job id must be a positive integer")
    if isinstance(value, int):
        number = value
    elif isinstance(value, str):
        text = value.strip()
        if not text or not text.isdigit():
            raise ValidationError("job id must be a positive integer")
        number = int(text)
    else:
        raise ValidationError("job id must be a positive integer")
    if number < 1 or number > INT_MAX:
        raise ValidationError("job id must be a positive integer")
    return number


def row_tuple(job: Dict[str, Any]) -> Tuple[Any, ...]:
    """Return job values in :data:`JOB_FIELDS` order (handy for snapshots)."""
    return tuple(job[name] for name in JOB_FIELDS)
