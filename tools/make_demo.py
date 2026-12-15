#!/usr/bin/env python3
"""Generate the synthetic jobgrid example database deterministically.

Usage:
    python tools/make_demo.py           # write examples/demo.db
    python tools/make_demo.py --check   # verify examples/ without byte-comparing SQLite
"""

from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from jobgrid.store import JOB_FIELDS, QueueStore, init_db  # noqa: E402

DEFAULT_OUT = ROOT / "examples"
DEMO_FILE = "demo.db"

_SELECT = "SELECT {} FROM jobs ORDER BY id ASC".format(", ".join(JOB_FIELDS))


class _Clock:
    """Fixed, manually advanced UTC clock for reproducible demo rows."""

    def __init__(self) -> None:
        self.moment = datetime(2026, 1, 12, 9, 0, 0, tzinfo=timezone.utc)

    def at(self, text: str) -> None:
        self.moment = datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.moment


def build_demo_db(path: Path) -> None:
    """Create a deterministic database containing jobs in all four states."""
    if path.exists():
        path.unlink()
    init_db(path)
    clock = _Clock()
    store = QueueStore(path, clock=clock)

    # 1: default/done, straight through on worker-1.
    clock.at("2026-01-12T09:00:00Z")
    store.enqueue({"task": "resize", "width": 800}, queue="default", priority=0, max_attempts=3)
    clock.at("2026-01-12T09:00:05Z")
    store.lease("default", "worker-1", 30)
    clock.at("2026-01-12T09:00:12Z")
    store.complete(
        1,
        "worker-1",
        {"result": {"exit_code": 0, "stdout": "resized 42 images\n", "stderr": ""}},
    )

    # 2: reports/queued, older than job 3 but lower priority, so job 3 runs first.
    clock.at("2026-01-12T09:01:00Z")
    store.enqueue({"report": "daily", "format": "csv"}, queue="reports", priority=1, max_attempts=3)

    # 3: reports/done after one failure and a retry on another worker.
    clock.at("2026-01-12T09:02:00Z")
    store.enqueue(
        {"report": "weekly", "format": "json"}, queue="reports", priority=2, max_attempts=3
    )
    clock.at("2026-01-12T09:02:10Z")
    store.lease("reports", "worker-1", 30)
    clock.at("2026-01-12T09:02:11Z")
    store.fail(3, "worker-1", "command exited with code 1: upstream timeout", retry_after=20)
    clock.at("2026-01-12T09:02:35Z")
    store.lease("reports", "worker-2", 30)
    clock.at("2026-01-12T09:02:41Z")
    store.complete(
        3,
        "worker-2",
        {"result": {"exit_code": 0, "stdout": "wrote weekly.json\n", "stderr": ""}},
    )

    # 4: emails/dead after three failed attempts.
    clock.at("2026-01-12T09:03:00Z")
    store.enqueue(
        {"to": "ops@example.test", "template": "digest"}, queue="emails", priority=0, max_attempts=3
    )
    for attempt_start, attempt_end in (
        ("2026-01-12T09:03:05Z", "2026-01-12T09:03:10Z"),
        ("2026-01-12T09:03:25Z", "2026-01-12T09:03:30Z"),
        ("2026-01-12T09:03:45Z", "2026-01-12T09:03:50Z"),
    ):
        clock.at(attempt_start)
        store.lease("emails", "worker-2", 15)
        clock.at(attempt_end)
        store.fail(4, "worker-2", "command exited with code 1: smtp connection refused")

    # 5: reports/leased with a ten-minute lease.
    clock.at("2026-01-12T09:04:00Z")
    store.enqueue(
        {"report": "monthly", "format": "pdf"}, queue="reports", priority=3, max_attempts=3
    )
    clock.at("2026-01-12T09:04:05Z")
    store.lease("reports", "worker-2", 600)

    # 6: default/queued but delayed for an hour.
    clock.at("2026-01-12T09:05:00Z")
    store.enqueue(
        {"task": "cleanup", "older_than_days": 30},
        queue="default",
        priority=1,
        max_attempts=3,
        delay_seconds=3600,
    )


def _connect_read_only(path: Path) -> sqlite3.Connection:
    uri = path.resolve().as_uri() + "?mode=ro"
    return sqlite3.connect(uri, uri=True)


def logical_snapshot(path: Path) -> Dict[str, Any]:
    """Read the parts of the database the demo promises, ignoring raw SQLite bytes."""
    connection = _connect_read_only(path)
    connection.row_factory = sqlite3.Row
    try:
        user_version = int(connection.execute("PRAGMA user_version").fetchone()[0])
        meta = connection.execute("SELECT value FROM jobgrid_meta WHERE key = 'schema_version'")
        meta_row = meta.fetchone()
        rows = []
        for row in connection.execute(_SELECT).fetchall():
            record = {field: row[field] for field in JOB_FIELDS}
            record["payload"] = json.loads(record["payload"])
            if record["result"] is not None:
                record["result"] = json.loads(record["result"])
            rows.append(record)
        try:
            sequence_row = connection.execute(
                "SELECT seq FROM sqlite_sequence WHERE name = 'jobs'"
            ).fetchone()
            sequence = None if sequence_row is None else int(sequence_row[0])
        except sqlite3.Error:
            sequence = None
        return {
            "schema_version": None if meta_row is None else meta_row[0],
            "user_version": user_version,
            "jobs": rows,
            "jobs_sequence": sequence,
        }
    finally:
        connection.close()


def _snapshot_files(out: Path) -> Dict[str, Any]:
    snapshot: Dict[str, Any] = {}
    for path in sorted(out.iterdir()):
        if path.name == DEMO_FILE:
            snapshot[path.name] = ("logical", logical_snapshot(path))
        elif path.is_file():
            snapshot[path.name] = ("bytes", path.read_bytes())
    return snapshot


def _expected_snapshot() -> Dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="jobgrid-demo-") as tmp:
        db_path = Path(tmp) / DEMO_FILE
        build_demo_db(db_path)
        return logical_snapshot(db_path)


def _describe_difference(expected: Dict[str, Any], actual: Dict[str, Any]) -> List[str]:
    problems: List[str] = []
    if expected["schema_version"] != actual["schema_version"]:
        problems.append(
            "schema_version is {!r}, expected {!r}".format(
                actual["schema_version"], expected["schema_version"]
            )
        )
    if expected["user_version"] != actual["user_version"]:
        problems.append(
            "user_version is {!r}, expected {!r}".format(
                actual["user_version"], expected["user_version"]
            )
        )
    if expected["jobs_sequence"] != actual["jobs_sequence"]:
        problems.append(
            "jobs autoincrement sequence is {!r}, expected {!r}".format(
                actual["jobs_sequence"], expected["jobs_sequence"]
            )
        )
    expected_jobs = expected["jobs"]
    actual_jobs = actual["jobs"]
    if len(expected_jobs) != len(actual_jobs):
        problems.append(
            "jobs table has {} row(s), expected {}".format(len(actual_jobs), len(expected_jobs))
        )
    for wanted, got in zip(expected_jobs, actual_jobs):
        for field in JOB_FIELDS:
            if wanted[field] != got[field]:
                problems.append(
                    "job {} field {} is {!r}, expected {!r}".format(
                        wanted["id"], field, got[field], wanted[field]
                    )
                )
    if [job["id"] for job in expected_jobs] != [job["id"] for job in actual_jobs]:
        problems.append("job ids or their order differ from the expected sequence")
    return problems


def write_demo(out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="jobgrid-demo-") as tmp:
        temp_db = Path(tmp) / DEMO_FILE
        build_demo_db(temp_db)
        # Checkpoint the WAL, then use a rollback journal so read-only verification
        # of the packaged file never creates -wal/-shm side files next to it.
        connection = sqlite3.connect(str(temp_db))
        try:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            connection.execute("PRAGMA journal_mode = DELETE")
        finally:
            connection.close()
        shutil.copyfile(str(temp_db), str(out / DEMO_FILE))


def check_demo(out: Path) -> int:
    if not out.exists():
        print("{} does not exist; run tools/make_demo.py".format(out))
        return 1
    expected_snapshot = _expected_snapshot()
    actual_files = _snapshot_files(out)
    expected_names = {DEMO_FILE}
    failed = False
    for name in sorted(expected_names - set(actual_files)):
        print("missing    {}".format(name))
        failed = True
    for name in sorted(set(actual_files) - expected_names):
        print("unexpected {}".format(name))
        failed = True
    if DEMO_FILE in actual_files:
        actual_snapshot = actual_files[DEMO_FILE][1]
        problems = _describe_difference(expected_snapshot, actual_snapshot)
        if problems:
            failed = True
            print("changed    {}".format(DEMO_FILE))
            for problem in problems:
                print("  {}".format(problem))
    if failed:
        print("{} is out of date; run tools/make_demo.py".format(out))
        return 1
    print("{} is up to date ({} files)".format(out, len(expected_names)))
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Generate the jobgrid demo database.")
    parser.add_argument("--out", default=str(DEFAULT_OUT), help="output directory")
    parser.add_argument("--check", action="store_true", help="verify instead of writing")
    args = parser.parse_args(argv)
    out = Path(args.out)
    if args.check:
        return check_demo(out)
    write_demo(out)
    print("wrote {} (1 files)".format(out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
