"""Deterministic unit tests for the SQLite store and state machine."""

from __future__ import annotations

import math
import sqlite3
import unittest
from datetime import datetime, timedelta, timezone

from jobgrid.errors import ConflictError, JobNotFound, StorageError, ValidationError
from jobgrid.store import (
    JOB_FIELDS,
    QueueStore,
    init_db,
    parse_job_id,
    validate_limit,
    validate_state,
)
from tests.support import FixedClock, TempDirMixin, make_database


class StoreTestCase(TempDirMixin, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.db = make_database(self.tmp)
        self.clock = FixedClock()
        self.store = QueueStore(self.db, clock=self.clock)

    def enqueue(self, payload=None, **kwargs):
        if payload is None:
            payload = {"task": "test"}
        return self.store.enqueue(payload, **kwargs)


class InitTests(TempDirMixin, unittest.TestCase):
    def test_init_is_idempotent_and_preserves_jobs(self):
        db = self.tmp / "jobs.db"
        init_db(db)
        init_db(db)
        store = QueueStore(db)
        first = store.enqueue({"first": True})
        init_db(db)
        self.assertEqual([job["id"] for job in store.list_jobs()], [first["id"]])
        second = store.enqueue({"second": True})
        self.assertEqual(second["id"], 2)

    def test_init_writes_schema_version_and_wal(self):
        db = self.tmp / "jobs.db"
        init_db(db)
        connection = sqlite3.connect(str(db))
        try:
            version = connection.execute(
                "SELECT value FROM jobgrid_meta WHERE key = 'schema_version'"
            ).fetchone()
            user_version = connection.execute("PRAGMA user_version").fetchone()
            journal_mode = connection.execute("PRAGMA journal_mode").fetchone()
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                ).fetchall()
            }
        finally:
            connection.close()
        self.assertEqual(version, ("1",))
        self.assertEqual(user_version, (1,))
        self.assertEqual(journal_mode[0].lower(), "wal")
        self.assertIn("jobs", tables)
        self.assertIn("jobgrid_meta", tables)

    def test_operations_require_initialized_database(self):
        db = self.tmp / "empty.db"
        store = QueueStore(db)
        with self.assertRaises(StorageError) as caught:
            store.enqueue({"x": 1})
        self.assertIn("not initialized", str(caught.exception))
        with self.assertRaises(StorageError):
            store.list_jobs()

    def test_wrong_schema_version_is_rejected(self):
        db = make_database(self.tmp)
        connection = sqlite3.connect(str(db))
        try:
            connection.execute("UPDATE jobgrid_meta SET value = '99' WHERE key = 'schema_version'")
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(StorageError) as caught:
            QueueStore(db).list_jobs()
        self.assertIn("schema version 99", str(caught.exception))
        with self.assertRaises(StorageError):
            init_db(db)

    def test_non_database_file_is_reported(self):
        bad = self.tmp / "not-a-db.txt"
        bad.write_text("hello, this is not sqlite\n", encoding="utf-8")
        with self.assertRaises(StorageError):
            init_db(bad)
        with self.assertRaises(StorageError):
            QueueStore(bad).stats()

    def test_missing_parent_directory_is_reported(self):
        missing = self.tmp / "nope" / "jobs.db"
        with self.assertRaises(StorageError):
            init_db(missing)


class EnqueueValidationTests(StoreTestCase):
    def test_defaults_and_all_job_fields(self):
        job = self.store.enqueue({"hello": "world"})
        self.assertEqual(tuple(job.keys()), JOB_FIELDS)
        self.assertEqual(job["id"], 1)
        self.assertEqual(job["queue"], "default")
        self.assertEqual(job["payload"], {"hello": "world"})
        self.assertEqual(job["state"], "queued")
        self.assertEqual(job["priority"], 0)
        self.assertEqual(job["attempts"], 0)
        self.assertEqual(job["max_attempts"], 3)
        self.assertEqual(job["available_at"], "2026-02-01T12:00:00Z")
        self.assertEqual(job["created_at"], "2026-02-01T12:00:00Z")
        self.assertEqual(job["updated_at"], "2026-02-01T12:00:00Z")
        self.assertIsNone(job["lease_until"])
        self.assertIsNone(job["worker"])
        self.assertIsNone(job["result"])
        self.assertIsNone(job["last_error"])

    def test_payload_can_be_any_json_value(self):
        values = [None, True, 0, -1, 1.5, "text", [1, {"a": 2}], {"nested": {"x": [1, 2]}}]
        for index, value in enumerate(values, start=1):
            with self.subTest(value=value):
                job = self.store.enqueue(value, queue="json")
                self.assertEqual(job["id"], index)
                self.assertEqual(job["payload"], value)
                self.assertEqual(self.store.get_job(index)["payload"], value)

    def test_options_are_applied_and_trimmed(self):
        job = self.enqueue(
            {"x": 1},
            queue="  reports  ",
            priority=-7,
            max_attempts=9,
            delay_seconds=30,
        )
        self.assertEqual(job["queue"], "reports")
        self.assertEqual(job["priority"], -7)
        self.assertEqual(job["max_attempts"], 9)
        self.assertEqual(job["available_at"], "2026-02-01T12:00:30Z")
        self.assertEqual(job["created_at"], "2026-02-01T12:00:00Z")

    def test_invalid_queue_names(self):
        for value in ("", "   ", "x" * 65, 5, None, "bad\nname", "bad\x00name", "bad\x7fname"):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    self.store.enqueue({}, queue=value)

    def test_invalid_priority_values(self):
        for value in (True, 1.5, "1", None, 2**31, -(2**31) - 1, math.inf, math.nan):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    self.store.enqueue({}, priority=value)

    def test_invalid_max_attempts_values(self):
        for value in (0, -1, True, 1.0, "3", None, 2**31):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    self.store.enqueue({}, max_attempts=value)

    def test_invalid_delay_values(self):
        for value in (-0.1, -1, True, "1", None, math.inf, -math.inf, math.nan, 10**20):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    self.store.enqueue({}, delay_seconds=value)

    def test_non_json_payload_is_rejected(self):
        for value in (math.nan, math.inf, {1, 2}, object()):
            with self.subTest(value=repr(value)):
                with self.assertRaises(ValidationError):
                    self.store.enqueue(value)

    def test_fractional_times_keep_second_text_but_schedule_precisely(self):
        clock = FixedClock()
        clock.moment = datetime(2026, 2, 1, 12, 0, 0, 900000, tzinfo=timezone.utc)
        store = QueueStore(self.db, clock=clock)
        job = store.enqueue({"x": 1}, delay_seconds=0.2)
        self.assertEqual(job["created_at"], "2026-02-01T12:00:00Z")
        self.assertEqual(job["available_at"], "2026-02-01T12:00:01Z")
        self.assertIsNone(store.lease("default", "w", 10))
        clock.moment += timedelta(milliseconds=199)
        self.assertIsNone(store.lease("default", "w", 10))
        clock.moment += timedelta(milliseconds=2)
        leased = store.lease("default", "w", 0.2)
        self.assertIsNotNone(leased)
        self.assertEqual(leased["available_at"], "2026-02-01T12:00:01Z")


class LeaseTests(StoreTestCase):
    def test_empty_queue_returns_none(self):
        self.assertIsNone(self.store.lease("default", "worker-1", 30))

    def test_lease_priority_then_fifo_order(self):
        low = self.enqueue({"n": "low"}, priority=0)
        self.clock.advance(1)
        high_a = self.enqueue({"n": "high-a"}, priority=10)
        self.clock.advance(1)
        high_b = self.enqueue({"n": "high-b"}, priority=10)
        self.clock.advance(1)
        middle = self.enqueue({"n": "middle"}, priority=5)
        order = []
        for index in range(4):
            job = self.store.lease("default", "worker-{}".format(index), 30)
            order.append(job["id"])
        self.assertEqual(order, [high_a["id"], high_b["id"], middle["id"], low["id"]])
        self.assertIsNone(self.store.lease("default", "worker-x", 30))

    def test_same_timestamp_ties_break_by_id(self):
        first = self.enqueue({"n": 1}, priority=3)
        second = self.enqueue({"n": 2}, priority=3)
        third = self.enqueue({"n": 3}, priority=3)
        self.assertEqual(
            [self.store.lease("default", "w", 30)["id"] for _ in range(3)],
            [first["id"], second["id"], third["id"]],
        )

    def test_lease_is_scoped_to_queue(self):
        self.enqueue({"q": "a"}, queue="alpha")
        self.enqueue({"q": "b"}, queue="beta")
        job = self.store.lease("beta", "w", 30)
        self.assertEqual(job["queue"], "beta")
        self.assertEqual(job["payload"], {"q": "b"})
        self.assertIsNone(self.store.lease("gamma", "w", 30))

    def test_lease_sets_ownership_attempts_and_times(self):
        created = self.enqueue({"x": 1})
        self.clock.advance(5)
        leased = self.store.lease("default", "worker-1", 45)
        self.assertEqual(leased["id"], created["id"])
        self.assertEqual(leased["state"], "leased")
        self.assertEqual(leased["worker"], "worker-1")
        self.assertEqual(leased["lease_until"], "2026-02-01T12:00:50Z")
        self.assertEqual(leased["attempts"], 1)
        self.assertEqual(leased["updated_at"], "2026-02-01T12:00:05Z")
        self.assertEqual(leased["created_at"], "2026-02-01T12:00:00Z")
        self.assertIsNone(leased["result"])

    def test_delayed_job_is_ineligible_until_exact_time(self):
        job = self.enqueue({"x": 1}, delay_seconds=10)
        self.assertEqual(job["available_at"], "2026-02-01T12:00:10Z")
        self.clock.advance(9)
        self.assertIsNone(self.store.lease("default", "w", 30))
        self.clock.advance(1)
        leased = self.store.lease("default", "w", 30)
        self.assertEqual(leased["id"], job["id"])

    def test_expired_lease_is_re_eligible_before_queued_jobs(self):
        expired = self.enqueue({"n": "old"}, priority=10)
        self.clock.advance(1)
        self.store.lease("default", "worker-1", 10)
        newer = self.enqueue({"n": "new"}, priority=1)
        # The lease ends at 12:00:11. The expired job is then re-eligible and its
        # higher priority puts it ahead of newer queued jobs.
        self.clock.advance(10)
        re_leased = self.store.lease("default", "worker-2", 30)
        self.assertEqual(re_leased["id"], expired["id"])
        self.assertEqual(re_leased["attempts"], 2)
        self.assertEqual(re_leased["worker"], "worker-2")
        self.assertEqual(re_leased["lease_until"], "2026-02-01T12:00:41Z")
        self.assertEqual(re_leased["last_error"], None)
        following = self.store.lease("default", "worker-2", 30)
        self.assertEqual(following["id"], newer["id"])

    def test_expired_lease_still_held_before_exact_expiry(self):
        self.enqueue({"x": 1})
        self.store.lease("default", "worker-1", 10)
        self.clock.advance(9.999)
        self.assertIsNone(self.store.lease("default", "worker-2", 10))
        self.clock.advance(0.001)
        again = self.store.lease("default", "worker-2", 10)
        self.assertEqual(again["worker"], "worker-2")
        self.assertEqual(again["attempts"], 2)

    def test_exhausted_expired_job_becomes_dead_without_extra_attempt(self):
        job = self.enqueue({"x": 1}, max_attempts=1)
        self.store.lease("default", "worker-1", 10)
        self.clock.advance(10)
        self.assertIsNone(self.store.lease("default", "worker-2", 30))
        dead = self.store.get_job(job["id"])
        self.assertEqual(dead["state"], "dead")
        self.assertEqual(dead["attempts"], 1)
        self.assertEqual(dead["worker"], "worker-1")
        self.assertIsNone(dead["lease_until"])
        self.assertEqual(dead["last_error"], "max attempts exceeded")
        self.assertEqual(dead["updated_at"], "2026-02-01T12:00:10Z")

    def test_exhausted_job_is_marked_dead_and_next_job_still_leased(self):
        dead_job = self.enqueue({"n": "dead"}, priority=10, max_attempts=1)
        next_job = self.enqueue({"n": "next"}, priority=1)
        self.store.lease("default", "w1", 10)
        self.clock.advance(10)
        leased = self.store.lease("default", "w2", 30)
        self.assertEqual(leased["id"], next_job["id"])
        self.assertEqual(leased["attempts"], 1)
        self.assertEqual(self.store.get_job(dead_job["id"])["state"], "dead")

    def test_max_attempts_keeps_last_error_when_present(self):
        job = self.enqueue({"x": 1}, max_attempts=2)
        self.store.lease("default", "w1", 10)
        self.clock.advance(5)
        self.store.fail(job["id"], "w1", "first failure", retry_after=0)
        self.store.lease("default", "w2", 10)
        self.clock.advance(10)
        self.assertIsNone(self.store.lease("default", "w3", 10))
        dead = self.store.get_job(job["id"])
        self.assertEqual(dead["state"], "dead")
        self.assertEqual(dead["attempts"], 2)
        self.assertEqual(dead["last_error"], "first failure")

    def test_lease_validation(self):
        self.enqueue({})
        for kwargs in (
            {"queue": "", "worker": "w", "lease_seconds": 1},
            {"queue": "default", "worker": "", "lease_seconds": 1},
            {"queue": "default", "worker": "w", "lease_seconds": 0},
            {"queue": "default", "worker": "w", "lease_seconds": -1},
            {"queue": "default", "worker": "w", "lease_seconds": 86400.01},
            {"queue": "default", "worker": "w", "lease_seconds": True},
            {"queue": "default", "worker": "w", "lease_seconds": "5"},
            {"queue": "default", "worker": "w", "lease_seconds": math.nan},
            {"queue": "default", "worker": "w", "lease_seconds": math.inf},
        ):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValidationError):
                    self.store.lease(**kwargs)
        self.assertEqual(self.store.lease("default", "w", 86400)["attempts"], 1)

    def test_worker_and_queue_are_trimmed_on_lease(self):
        self.enqueue({})
        job = self.store.lease(" default ", " worker-7 ", 5)
        self.assertEqual(job["queue"], "default")
        self.assertEqual(job["worker"], "worker-7")


class HeartbeatTests(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.job = self.enqueue({"x": 1})
        self.leased = self.store.lease("default", "worker-1", 30)

    def test_heartbeat_extends_lease_for_owner(self):
        self.clock.advance(20)
        updated = self.store.heartbeat(self.job["id"], "worker-1", 60)
        self.assertEqual(updated["state"], "leased")
        self.assertEqual(updated["lease_until"], "2026-02-01T12:01:20Z")
        self.assertEqual(updated["updated_at"], "2026-02-01T12:00:20Z")
        self.assertEqual(updated["attempts"], 1)
        self.assertEqual(updated["worker"], "worker-1")

    def test_heartbeat_wrong_worker_is_conflict(self):
        with self.assertRaises(ConflictError):
            self.store.heartbeat(self.job["id"], "worker-2", 30)
        self.assertEqual(self.store.get_job(self.job["id"])["worker"], "worker-1")

    def test_heartbeat_after_expiry_is_conflict_even_for_owner(self):
        self.clock.advance(30)
        with self.assertRaises(ConflictError) as caught:
            self.store.heartbeat(self.job["id"], "worker-1", 30)
        self.assertIn("expired", str(caught.exception))
        self.assertEqual(self.store.get_job(self.job["id"])["state"], "leased")
        self.assertEqual(self.store.get_job(self.job["id"])["lease_until"], "2026-02-01T12:00:30Z")

    def test_heartbeat_missing_job_is_not_found(self):
        with self.assertRaises(JobNotFound):
            self.store.heartbeat(999, "worker-1", 30)

    def test_heartbeat_not_leased_for_other_states(self):
        self.store.complete(self.job["id"], "worker-1", {"ok": True})
        for identifier in (self.job["id"], self.enqueue({"other": True})["id"]):
            with self.subTest(identifier=identifier):
                with self.assertRaises(ConflictError):
                    self.store.heartbeat(identifier, "worker-1", 30)

    def test_heartbeat_validation(self):
        for args in (
            (0, "worker-1", 30),
            (-1, "worker-1", 30),
            ("abc", "worker-1", 30),
            (True, "worker-1", 30),
            (self.job["id"], "", 30),
            (self.job["id"], "worker-1", 0),
            (self.job["id"], "worker-1", 86401),
            (self.job["id"], "worker-1", math.nan),
        ):
            with self.subTest(args=args):
                with self.assertRaises(ValidationError):
                    self.store.heartbeat(*args)


class CompleteAndFailTests(StoreTestCase):
    def setUp(self):
        super().setUp()
        self.job = self.enqueue({"x": 1})
        self.leased = self.store.lease("default", "worker-1", 30)

    def test_complete_stores_any_json_result(self):
        for result in ({"ok": True, "n": [1, 2]}, [1, 2, 3], "text", 42, None, False):
            with self.subTest(result=result):
                job = self.enqueue({"n": result})
                self.store.lease("default", "w", 30)
                done = self.store.complete(job["id"], "w", result)
                self.assertEqual(done["state"], "done")
                self.assertEqual(done["result"], result)
                self.assertIsNone(done["lease_until"])
                self.assertEqual(done["worker"], "w")
                self.assertEqual(self.store.get_job(job["id"])["result"], result)

    def test_complete_without_result_stores_null(self):
        done = self.store.complete(self.job["id"], "worker-1")
        self.assertEqual(done["state"], "done")
        self.assertIsNone(done["result"])

    def test_complete_wrong_worker_is_conflict_and_changes_nothing(self):
        with self.assertRaises(ConflictError):
            self.store.complete(self.job["id"], "worker-2", {"stolen": True})
        current = self.store.get_job(self.job["id"])
        self.assertEqual(current["state"], "leased")
        self.assertIsNone(current["result"])
        self.assertEqual(current["worker"], "worker-1")

    def test_complete_requires_current_unexpired_lease(self):
        self.clock.advance(30)
        with self.assertRaises(ConflictError):
            self.store.complete(self.job["id"], "worker-1", {"ok": True})
        self.assertEqual(self.store.get_job(self.job["id"])["state"], "leased")
        with self.assertRaises(JobNotFound):
            self.store.complete(999, "worker-1", {"ok": True})

    def test_complete_non_leased_states_conflict(self):
        done = self.store.complete(self.job["id"], "worker-1", {"first": True})
        self.assertEqual(done["state"], "done")
        with self.assertRaises(ConflictError):
            self.store.complete(self.job["id"], "worker-1", {"second": True})
        queued = self.enqueue({"q": 1})
        with self.assertRaises(ConflictError):
            self.store.complete(queued["id"], "worker-1", {})
        with self.assertRaises(JobNotFound):
            self.store.fail(999, "worker-1", "error")

    def test_fail_requeues_with_retry_delay(self):
        self.clock.advance(2)
        failed = self.store.fail(self.job["id"], "worker-1", "boom", retry_after=10)
        self.assertEqual(failed["state"], "queued")
        self.assertEqual(failed["attempts"], 1)
        self.assertEqual(failed["available_at"], "2026-02-01T12:00:12Z")
        self.assertEqual(failed["updated_at"], "2026-02-01T12:00:02Z")
        self.assertEqual(failed["last_error"], "boom")
        self.assertIsNone(failed["worker"])
        self.assertIsNone(failed["lease_until"])
        self.assertIsNone(failed["result"])
        self.assertIsNone(self.store.lease("default", "worker-2", 30))
        self.clock.advance(10)
        retried = self.store.lease("default", "worker-2", 30)
        self.assertEqual(retried["id"], self.job["id"])
        self.assertEqual(retried["attempts"], 2)
        self.assertEqual(retried["worker"], "worker-2")
        self.assertEqual(retried["last_error"], "boom")

    def test_fail_with_zero_retry_is_immediately_available(self):
        failed = self.store.fail(self.job["id"], "worker-1", "boom")
        self.assertEqual(failed["state"], "queued")
        self.assertEqual(failed["available_at"], "2026-02-01T12:00:00Z")
        again = self.store.lease("default", "worker-2", 30)
        self.assertEqual(again["id"], self.job["id"])
        self.assertEqual(again["attempts"], 2)

    def test_fail_at_max_attempts_marks_dead(self):
        job = self.enqueue({"x": 2}, max_attempts=1)
        self.store.lease("default", "w1", 30)
        dead = self.store.fail(job["id"], "w1", "only attempt failed")
        self.assertEqual(dead["state"], "dead")
        self.assertEqual(dead["last_error"], "only attempt failed")
        self.assertEqual(dead["worker"], "w1")
        self.assertIsNone(dead["lease_until"])
        self.assertEqual(dead["attempts"], 1)

    def test_fail_permanent_marks_dead_before_max_attempts(self):
        dead = self.store.fail(self.job["id"], "worker-1", "bad input", permanent=True)
        self.assertEqual(dead["state"], "dead")
        self.assertEqual(dead["attempts"], 1)
        self.assertEqual(dead["max_attempts"], 3)
        self.assertEqual(dead["last_error"], "bad input")
        self.assertIsNone(dead["lease_until"])
        self.assertIsNone(self.store.lease("default", "worker-2", 30))

    def test_fail_permanent_ignores_retry_after(self):
        dead = self.store.fail(self.job["id"], "worker-1", "fatal", retry_after=999, permanent=True)
        self.assertEqual(dead["state"], "dead")

    def test_fail_wrong_worker_expired_and_wrong_state_conflict(self):
        with self.assertRaises(ConflictError):
            self.store.fail(self.job["id"], "worker-2", "stolen")
        self.clock.advance(30)
        with self.assertRaises(ConflictError):
            self.store.fail(self.job["id"], "worker-1", "too late")
        self.assertEqual(self.store.get_job(self.job["id"])["state"], "leased")
        self.assertIsNone(self.store.get_job(self.job["id"])["last_error"])

    def test_fail_validation(self):
        cases = [
            (0, "w", "x"),
            ("abc", "w", "x"),
            (self.job["id"], "", "x"),
        ]
        for args in cases:
            with self.subTest(args=args):
                with self.assertRaises(ValidationError):
                    self.store.fail(*args)
        for kwargs in (
            {"error": ""},
            {"error": "   "},
            {"error": 5},
            {"error": None},
            {"error": "x", "retry_after": -1},
            {"error": "x", "retry_after": True},
            {"error": "x", "retry_after": math.nan},
            {"error": "x", "retry_after": "5"},
            {"error": "x", "permanent": 1},
            {"error": "x", "permanent": "yes"},
            {"error": "x", "permanent": None},
        ):
            with self.subTest(kwargs=kwargs):
                arguments = {"retry_after": 0, "permanent": False}
                arguments.update(kwargs)
                with self.assertRaises(ValidationError):
                    self.store.fail(self.job["id"], "worker-1", **arguments)

    def test_complete_validation_for_bad_result_and_ids(self):
        for value in (math.nan, math.inf, {1, 2}):
            with self.subTest(value=repr(value)):
                with self.assertRaises(ValidationError):
                    self.store.complete(self.job["id"], "worker-1", value)
        for identifier in (0, -5, "x", True, None):
            with self.subTest(identifier=identifier):
                with self.assertRaises(ValidationError):
                    self.store.complete(identifier, "worker-1", {})


class QueryTests(StoreTestCase):
    def populate(self):
        first = self.enqueue({"n": 1}, queue="reports", priority=5)
        second = self.enqueue({"n": 2}, queue="default")
        third = self.enqueue({"n": 3}, queue="reports")
        fourth = self.enqueue({"n": 4}, queue="emails")
        self.store.lease("reports", "w", 30)
        self.store.fail(first["id"], "w", "broken", permanent=True)
        self.store.lease("default", "w", 30)
        self.store.complete(second["id"], "w", {"ok": True})
        return first, second, third, fourth

    def test_get_job_returns_copy_or_none(self):
        job = self.enqueue({"a": [1, 2]})
        loaded = self.store.get_job(job["id"])
        self.assertEqual(loaded, job)
        loaded["payload"]["a"].append(3)
        self.assertEqual(self.store.get_job(job["id"])["payload"], {"a": [1, 2]})
        self.assertIsNone(self.store.get_job(12345))

    def test_list_jobs_is_in_id_order_with_filters_and_limit(self):
        first, second, third, fourth = self.populate()
        self.assertEqual(
            [job["id"] for job in self.store.list_jobs()],
            [first["id"], second["id"], third["id"], fourth["id"]],
        )
        self.assertEqual(
            [job["id"] for job in self.store.list_jobs(queue="reports")],
            [first["id"], third["id"]],
        )
        self.assertEqual(
            [job["id"] for job in self.store.list_jobs(state="queued")],
            [third["id"], fourth["id"]],
        )
        self.assertEqual(
            [job["id"] for job in self.store.list_jobs(queue="reports", state="queued")],
            [third["id"]],
        )
        self.assertEqual(
            [job["id"] for job in self.store.list_jobs(limit=2)],
            [first["id"], second["id"]],
        )
        self.assertEqual(self.store.list_jobs(queue="missing"), [])
        self.assertEqual([job["id"] for job in self.store.list_jobs(state="done")], [second["id"]])
        self.assertEqual(tuple(self.store.list_jobs()[0].keys()), JOB_FIELDS)

    def test_list_default_limit_is_fifty(self):
        for index in range(55):
            self.enqueue({"n": index})
        jobs = self.store.list_jobs()
        self.assertEqual(len(jobs), 50)
        self.assertEqual(jobs[0]["id"], 1)
        self.assertEqual(jobs[-1]["id"], 50)

    def test_list_validation(self):
        for kwargs in (
            {"queue": ""},
            {"queue": 5},
            {"state": "running"},
            {"state": ""},
            {"state": 1},
            {"limit": 0},
            {"limit": -1},
            {"limit": 501},
            {"limit": True},
            {"limit": 1.5},
            {"limit": "10"},
        ):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValidationError):
                    self.store.list_jobs(**kwargs)
        self.assertEqual(self.store.list_jobs(limit=500), [])

    def test_stats_counts_per_queue_and_totals(self):
        first, second, third, fourth = self.populate()
        stats = self.store.stats()
        self.assertEqual(
            stats,
            {
                "queues": {
                    "default": {"queued": 0, "leased": 0, "done": 1, "dead": 0},
                    "emails": {"queued": 1, "leased": 0, "done": 0, "dead": 0},
                    "reports": {"queued": 1, "leased": 0, "done": 0, "dead": 1},
                },
                "totals": {"queued": 2, "leased": 0, "done": 1, "dead": 1},
            },
        )
        self.assertEqual(
            self.store.stats(queue="reports"),
            {
                "queues": {"reports": {"queued": 1, "leased": 0, "done": 0, "dead": 1}},
                "totals": {"queued": 1, "leased": 0, "done": 0, "dead": 1},
            },
        )
        self.assertEqual(
            self.store.stats(queue="missing"),
            {
                "queues": {},
                "totals": {"queued": 0, "leased": 0, "done": 0, "dead": 0},
            },
        )
        with self.assertRaises(ValidationError):
            self.store.stats(queue=" ")

    def test_empty_stats_shape(self):
        self.assertEqual(
            self.store.stats(),
            {
                "queues": {},
                "totals": {"queued": 0, "leased": 0, "done": 0, "dead": 0},
            },
        )

    def test_stats_counts_leased_jobs(self):
        self.enqueue({"q": "a"}, queue="alpha")
        self.store.lease("alpha", "w", 30)
        self.enqueue({"q": "b"}, queue="alpha")
        stats = self.store.stats(queue="alpha")
        self.assertEqual(stats["queues"]["alpha"], {"queued": 1, "leased": 1, "done": 0, "dead": 0})
        self.assertEqual(stats["totals"], {"queued": 1, "leased": 1, "done": 0, "dead": 0})

    def test_parse_job_id(self):
        self.assertEqual(parse_job_id("1"), 1)
        self.assertEqual(parse_job_id(" 42 "), 42)
        self.assertEqual(parse_job_id(7), 7)
        for value in (0, -1, "0", "-1", "1.5", "abc", "", True, None, 2**31, "99999999999"):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    parse_job_id(value)

    def test_validate_helpers_accept_edges(self):
        self.assertEqual(validate_limit(1), 1)
        self.assertEqual(validate_limit(500), 500)
        self.assertEqual(validate_state("dead"), "dead")


if __name__ == "__main__":
    unittest.main()
