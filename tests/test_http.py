"""HTTP protocol tests against a real ThreadingHTTPServer on an ephemeral port."""

from __future__ import annotations

import http.client
import json
import signal
import socket
import threading
import time
import unittest
from typing import Any, Dict, List, Tuple

from jobgrid import __version__
from jobgrid.server import MAX_BODY_BYTES
from jobgrid.store import JOB_FIELDS, QueueStore
from tests.support import (
    RunningHTTPServer,
    ServerProcess,
    TempDirMixin,
    http_call,
    http_json,
    make_database,
    run_cli,
)


class HttpTestCase(TempDirMixin, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.db = make_database(self.tmp)
        self.store = QueueStore(self.db)
        self.server = RunningHTTPServer(self.db).start()
        self.addCleanup(self.server.stop)

    @property
    def port(self) -> int:
        return self.server.port

    def call(
        self,
        method: str,
        target: str,
        body: Any = None,
        raw_body: bytes = None,
        headers: Dict[str, str] = None,
    ) -> Tuple[int, Dict[str, str], Any]:
        return http_json(self.port, method, target, body=body, raw_body=raw_body, headers=headers)

    def assert_error(
        self,
        status: int,
        payload: Any,
        expected_status: int,
        expected_code: str,
        headers: Dict[str, str] = None,
    ) -> None:
        self.assertEqual(status, expected_status, payload)
        self.assertIsInstance(payload, dict)
        self.assertEqual(set(payload), {"error"})
        error = payload["error"]
        self.assertEqual(set(error), {"code", "message"})
        self.assertEqual(error["code"], expected_code)
        self.assertIsInstance(error["message"], str)
        self.assertTrue(error["message"])
        if headers is not None and expected_status == 405:
            self.assertIn("allow", headers)

    def create_job(self, payload: Any = None, **extra: Any) -> Dict[str, Any]:
        body: Dict[str, Any] = {"payload": {"n": 1} if payload is None else payload}
        body.update(extra)
        status, _, job = self.call("POST", "/v1/jobs", body)
        self.assertEqual(status, 201, job)
        return job

    def lease_job(self, queue: str = "default", worker: str = "worker-1", lease_seconds: Any = 30):
        return self.call(
            "POST",
            "/v1/leases",
            {"queue": queue, "worker": worker, "lease_seconds": lease_seconds},
        )


class HealthAndRoutingTests(HttpTestCase):
    def test_health(self):
        status, headers, payload = self.call("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(payload, {"status": "ok", "version": __version__})
        self.assertEqual(headers["content-type"], "application/json; charset=utf-8")
        self.assertEqual(headers["cache-control"], "no-store")
        self.assertEqual(headers["x-content-type-options"], "nosniff")

    def test_unknown_paths_are_json_404(self):
        for method, target in (
            ("GET", "/"),
            ("GET", "/v1"),
            ("GET", "/v1/jobs/"),
            ("GET", "/v1/jobs/1/unknown"),
            ("POST", "/v1/jobs/1/unknown"),
            ("GET", "/v1/nope"),
            ("DELETE", "/v2/jobs"),
        ):
            with self.subTest(method=method, target=target):
                status, _, payload = self.call(method, target)
                self.assert_error(status, payload, 404, "not_found")

    def test_wrong_methods_are_405_with_allow(self):
        cases = [
            ("POST", "/health", "GET"),
            ("PUT", "/v1/stats", "GET"),
            ("DELETE", "/v1/jobs", "GET, POST"),
            ("PUT", "/v1/jobs", "GET, POST"),
            ("GET", "/v1/leases", "POST"),
            ("PATCH", "/v1/leases", "POST"),
            ("POST", "/v1/jobs/1", "GET"),
            ("DELETE", "/v1/jobs/1", "GET"),
            ("GET", "/v1/jobs/1/heartbeat", "POST"),
            ("PUT", "/v1/jobs/1/complete", "POST"),
            ("DELETE", "/v1/jobs/1/fail", "POST"),
            ("OPTIONS", "/v1/jobs", "GET, POST"),
        ]
        for method, target, allow in cases:
            with self.subTest(method=method, target=target):
                status, headers, payload = self.call(method, target)
                self.assert_error(status, payload, 405, "method_not_allowed", headers)
                self.assertEqual(headers["allow"], allow)

    def test_405_happens_before_job_lookup(self):
        status, headers, payload = self.call("DELETE", "/v1/jobs/999")
        self.assert_error(status, payload, 405, "method_not_allowed", headers)
        self.assertEqual(headers["allow"], "GET")

    def test_post_needs_json_object_body(self):
        cases = [
            (b"", "invalid_json"),
            (b"   ", "invalid_json"),
            (b"{", "invalid_json"),
            (b'{"payload": 1,}', "invalid_json"),
            (b'{"payload": NaN}', "invalid_json"),
            (b'{"payload": Infinity}', "invalid_json"),
            (b"\xff\xfe", "invalid_json"),
            (b"[]", "invalid_request"),
            (b"null", "invalid_request"),
            (b"42", "invalid_request"),
            (b'"text"', "invalid_request"),
            (b"true", "invalid_request"),
        ]
        for raw, code in cases:
            with self.subTest(raw=raw):
                status, _, payload = self.call(
                    "POST", "/v1/jobs", raw_body=raw, headers={"Content-Type": "application/json"}
                )
                self.assert_error(status, payload, 400, code)


class CreateJobTests(HttpTestCase):
    def test_create_with_defaults(self):
        status, _, job = self.call("POST", "/v1/jobs", {"payload": {"hello": "world"}})
        self.assertEqual(status, 201)
        self.assertEqual(tuple(job.keys()), JOB_FIELDS)
        self.assertEqual(job["id"], 1)
        self.assertEqual(job["queue"], "default")
        self.assertEqual(job["payload"], {"hello": "world"})
        self.assertEqual(job["state"], "queued")
        self.assertEqual(job["priority"], 0)
        self.assertEqual(job["attempts"], 0)
        self.assertEqual(job["max_attempts"], 3)
        self.assertEqual(job["available_at"], job["created_at"])
        self.assertEqual(job["updated_at"], job["created_at"])
        self.assertIsNone(job["lease_until"])
        self.assertIsNone(job["worker"])
        self.assertIsNone(job["result"])
        self.assertIsNone(job["last_error"])
        self.assertRegex(job["created_at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")

    def test_create_with_options_and_any_json_payload(self):
        status, _, job = self.call(
            "POST",
            "/v1/jobs",
            {
                "queue": " reports ",
                "payload": [1, None, {"ok": True}],
                "priority": 7,
                "max_attempts": 5,
                "delay_seconds": 3600,
            },
        )
        self.assertEqual(status, 201, job)
        self.assertEqual(job["queue"], "reports")
        self.assertEqual(job["payload"], [1, None, {"ok": True}])
        self.assertEqual(job["priority"], 7)
        self.assertEqual(job["max_attempts"], 5)
        self.assertNotEqual(job["available_at"], job["created_at"])
        self.assertEqual(self.store.get_job(job["id"]), job)

    def test_payload_null_is_valid_when_key_present(self):
        status, _, job = self.call("POST", "/v1/jobs", {"payload": None})
        self.assertEqual(status, 201)
        self.assertIsNone(job["payload"])

    def test_create_validation_errors(self):
        cases = [
            ({}, "payload is required"),
            ({"payload": 1, "extra": True}, "unknown field"),
            ({"payload": 1, "queue": ""}, "queue"),
            ({"payload": 1, "queue": "   "}, "queue"),
            ({"payload": 1, "queue": 5}, "queue"),
            ({"payload": 1, "queue": "x" * 65}, "queue"),
            ({"payload": 1, "queue": "bad\nname"}, "queue"),
            ({"payload": 1, "priority": "high"}, "priority"),
            ({"payload": 1, "priority": 1.5}, "priority"),
            ({"payload": 1, "priority": True}, "priority"),
            ({"payload": 1, "priority": 2**31}, "priority"),
            ({"payload": 1, "max_attempts": 0}, "max_attempts"),
            ({"payload": 1, "max_attempts": -1}, "max_attempts"),
            ({"payload": 1, "max_attempts": True}, "max_attempts"),
            ({"payload": 1, "max_attempts": 1.5}, "max_attempts"),
            ({"payload": 1, "delay_seconds": -1}, "delay_seconds"),
            ({"payload": 1, "delay_seconds": True}, "delay_seconds"),
            ({"payload": 1, "delay_seconds": "10"}, "delay_seconds"),
            ({"payload": 1, "delay_seconds": 10**30}, "delay_seconds"),
        ]
        for body, needle in cases:
            with self.subTest(body=body):
                status, _, payload = self.call("POST", "/v1/jobs", body)
                self.assert_error(status, payload, 400, "invalid_request")
                self.assertIn(needle, payload["error"]["message"])
        self.assertEqual(self.store.list_jobs(), [])

    def test_delayed_job_is_not_leased_until_available(self):
        job = self.create_job({"later": True}, delay_seconds=0.15)
        self.assertEqual(self.lease_job()[0], 204)
        time.sleep(0.25)
        status, _, payload = self.lease_job()
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["job"]["id"], job["id"])

    def test_lease_prefers_higher_priority(self):
        low = self.create_job({"n": "low"}, priority=0)
        high = self.create_job({"n": "high"}, priority=9)
        status, _, payload = self.lease_job()
        self.assertEqual(status, 200)
        self.assertEqual(payload["job"]["id"], high["id"])
        self.assertNotEqual(payload["job"]["id"], low["id"])


class LeaseEndpointTests(HttpTestCase):
    def test_empty_lease_is_204_without_body(self):
        status, headers, raw = http_call(
            self.port,
            "POST",
            "/v1/leases",
            body={"queue": "default", "worker": "w1", "lease_seconds": 30},
        )
        self.assertEqual(status, 204)
        self.assertEqual(raw, b"")
        self.assertEqual(headers["content-length"], "0")

    def test_lease_returns_wrapped_job(self):
        job = self.create_job({"work": 1})
        status, _, payload = self.lease_job(queue="default", worker="worker-1", lease_seconds=60)
        self.assertEqual(status, 200)
        self.assertEqual(set(payload), {"job"})
        leased = payload["job"]
        self.assertEqual(tuple(leased.keys()), JOB_FIELDS)
        self.assertEqual(leased["id"], job["id"])
        self.assertEqual(leased["state"], "leased")
        self.assertEqual(leased["worker"], "worker-1")
        self.assertEqual(leased["attempts"], 1)
        self.assertIsNotNone(leased["lease_until"])
        self.assertEqual(self.store.get_job(job["id"]), leased)
        self.assertEqual(self.lease_job()[0], 204)

    def test_expired_lease_is_re_leased_with_higher_attempts(self):
        job = self.create_job({"work": 1}, max_attempts=3)
        status, _, first = self.lease_job(worker="w1", lease_seconds=0.12)
        self.assertEqual(status, 200)
        self.assertEqual(first["job"]["attempts"], 1)
        time.sleep(0.22)
        status, _, second = self.lease_job(worker="w2", lease_seconds=0.12)
        self.assertEqual(status, 200, second)
        self.assertEqual(second["job"]["id"], job["id"])
        self.assertEqual(second["job"]["worker"], "w2")
        self.assertEqual(second["job"]["attempts"], 2)

    def test_exhausted_expired_lease_marks_job_dead(self):
        job = self.create_job({"work": 1}, max_attempts=1)
        self.assertEqual(self.lease_job(worker="w1", lease_seconds=0.12)[0], 200)
        time.sleep(0.22)
        self.assertEqual(self.lease_job(worker="w2", lease_seconds=10)[0], 204)
        dead = self.store.get_job(job["id"])
        self.assertEqual(dead["state"], "dead")
        self.assertEqual(dead["attempts"], 1)
        self.assertIsNone(dead["lease_until"])
        self.assertEqual(dead["last_error"], "max attempts exceeded")

    def test_lease_validation(self):
        cases = [
            ({}, "queue"),
            ({"queue": "default", "worker": "w"}, "lease_seconds"),
            ({"queue": "default", "lease_seconds": 10}, "worker"),
            ({"worker": "w", "lease_seconds": 10}, "queue"),
            ({"queue": "", "worker": "w", "lease_seconds": 10}, "queue"),
            ({"queue": "default", "worker": "  ", "lease_seconds": 10}, "worker"),
            ({"queue": "default", "worker": 5, "lease_seconds": 10}, "worker"),
            ({"queue": "default", "worker": "w", "lease_seconds": 0}, "lease_seconds"),
            ({"queue": "default", "worker": "w", "lease_seconds": -1}, "lease_seconds"),
            ({"queue": "default", "worker": "w", "lease_seconds": 86400.1}, "lease_seconds"),
            ({"queue": "default", "worker": "w", "lease_seconds": 86401}, "lease_seconds"),
            ({"queue": "default", "worker": "w", "lease_seconds": "10"}, "lease_seconds"),
            ({"queue": "default", "worker": "w", "lease_seconds": True}, "lease_seconds"),
            ({"queue": "default", "worker": "w", "lease_seconds": 10, "extra": 1}, "unknown"),
        ]
        for body, needle in cases:
            with self.subTest(body=body):
                status, _, payload = self.call("POST", "/v1/leases", body)
                self.assert_error(status, payload, 400, "invalid_request")
                self.assertIn(needle, payload["error"]["message"])

    def test_lease_accepts_max_86400(self):
        self.create_job({})
        status, _, payload = self.lease_job(lease_seconds=86400)
        self.assertEqual(status, 200, payload)


class ListAndGetTests(HttpTestCase):
    def setUp(self):
        super().setUp()
        self.first = self.create_job({"n": 1}, queue="reports", priority=5)
        self.second = self.create_job({"n": 2})
        self.third = self.create_job({"n": 3}, queue="reports")
        self.fourth = self.create_job({"n": 4}, queue="emails")
        status, _, leased = self.call(
            "POST", "/v1/leases", {"queue": "emails", "worker": "w", "lease_seconds": 30}
        )
        self.assertEqual(status, 200)
        status, _, done = self.call(
            "POST", "/v1/jobs/{}/complete".format(leased["job"]["id"]), {"worker": "w", "result": 7}
        )
        self.assertEqual(status, 200)

    def test_list_returns_jobs_in_id_order(self):
        status, _, payload = self.call("GET", "/v1/jobs")
        self.assertEqual(status, 200)
        self.assertEqual(set(payload), {"jobs"})
        self.assertEqual(
            [job["id"] for job in payload["jobs"]],
            [self.first["id"], self.second["id"], self.third["id"], self.fourth["id"]],
        )
        self.assertEqual(payload["jobs"][0], self.store.get_job(self.first["id"]))

    def test_list_filters_and_limit(self):
        cases = [
            ("?queue=reports", [self.first["id"], self.third["id"]]),
            ("?queue=default", [self.second["id"]]),
            ("?state=queued", [self.first["id"], self.second["id"], self.third["id"]]),
            ("?state=done", [self.fourth["id"]]),
            ("?queue=reports&state=queued", [self.first["id"], self.third["id"]]),
            ("?limit=2", [self.first["id"], self.second["id"]]),
            ("?queue=reports&limit=1", [self.first["id"]]),
            ("?queue=missing", []),
            (
                "?limit=500",
                [self.first["id"], self.second["id"], self.third["id"], self.fourth["id"]],
            ),
        ]
        for query, expected in cases:
            with self.subTest(query=query):
                status, _, payload = self.call("GET", "/v1/jobs" + query)
                self.assertEqual(status, 200, payload)
                self.assertEqual([job["id"] for job in payload["jobs"]], expected)

    def test_list_default_limit_is_50(self):
        for index in range(52):
            self.create_job({"extra": index})
        status, _, payload = self.call("GET", "/v1/jobs")
        self.assertEqual(status, 200)
        self.assertEqual(len(payload["jobs"]), 50)

    def test_list_bad_query_parameters(self):
        for query in (
            "?limit=0",
            "?limit=-1",
            "?limit=501",
            "?limit=abc",
            "?limit=1.5",
            "?limit=",
            "?limit=10&limit=20",
            "?state=running",
            "?state=",
            "?state=DONE",
            "?queue=",
            "?queue=%20",
            "?unknown=1",
            "?queue=reports&unknown=1",
        ):
            with self.subTest(query=query):
                status, _, payload = self.call("GET", "/v1/jobs" + query)
                self.assert_error(status, payload, 400, "invalid_request")

    def test_get_one_job(self):
        status, _, job = self.call("GET", "/v1/jobs/{}".format(self.first["id"]))
        self.assertEqual(status, 200)
        self.assertEqual(job, self.store.get_job(self.first["id"]))
        self.assertEqual(tuple(job.keys()), JOB_FIELDS)

    def test_get_missing_job_is_404(self):
        for target in ("/v1/jobs/999", "/v1/jobs/9999?x=1"):
            with self.subTest(target=target):
                status, _, payload = self.call("GET", target)
                self.assert_error(status, payload, 404, "not_found")
                self.assertEqual(
                    payload["error"]["message"],
                    "job 999 not found" if target.endswith("999") else payload["error"]["message"],
                )

    def test_get_bad_job_ids_are_400(self):
        for identifier in ("abc", "0", "-1", "1.5", "%20", "99999999999999999999"):
            with self.subTest(identifier=identifier):
                status, _, payload = self.call("GET", "/v1/jobs/" + identifier)
                self.assert_error(status, payload, 400, "invalid_request")


class StatsEndpointTests(HttpTestCase):
    def test_stats_empty_and_populated(self):
        status, _, payload = self.call("GET", "/v1/stats")
        self.assertEqual(status, 200)
        self.assertEqual(
            payload,
            {"queues": {}, "totals": {"queued": 0, "leased": 0, "done": 0, "dead": 0}},
        )
        self.create_job({"n": 1}, queue="reports")
        self.create_job({"n": 2}, queue="reports")
        self.create_job({"n": 3}, queue="default")
        self.lease_job(queue="reports", worker="w", lease_seconds=30)
        status, _, payload = self.call("GET", "/v1/stats")
        self.assertEqual(status, 200)
        self.assertEqual(
            payload,
            {
                "queues": {
                    "default": {"queued": 1, "leased": 0, "done": 0, "dead": 0},
                    "reports": {"queued": 1, "leased": 1, "done": 0, "dead": 0},
                },
                "totals": {"queued": 2, "leased": 1, "done": 0, "dead": 0},
            },
        )

    def test_stats_queue_filter(self):
        self.create_job({"n": 1}, queue="reports")
        self.create_job({"n": 2}, queue="emails")
        status, _, payload = self.call("GET", "/v1/stats?queue=reports")
        self.assertEqual(status, 200)
        self.assertEqual(
            payload,
            {
                "queues": {"reports": {"queued": 1, "leased": 0, "done": 0, "dead": 0}},
                "totals": {"queued": 1, "leased": 0, "done": 0, "dead": 0},
            },
        )
        status, _, payload = self.call("GET", "/v1/stats?queue=missing")
        self.assertEqual(status, 200)
        self.assertEqual(payload["queues"], {})
        self.assertEqual(payload["totals"], {"queued": 0, "leased": 0, "done": 0, "dead": 0})

    def test_stats_bad_query_parameters(self):
        for query in ("?queue=", "?queue=%20", "?unknown=1", "?queue=a&queue=b"):
            with self.subTest(query=query):
                status, _, payload = self.call("GET", "/v1/stats" + query)
                self.assert_error(status, payload, 400, "invalid_request")


class HeartbeatCompleteFailTests(HttpTestCase):
    def test_full_lifecycle(self):
        job = self.create_job({"task": "x"})
        status, _, payload = self.lease_job(worker="worker-1", lease_seconds=30)
        self.assertEqual(status, 200)
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/heartbeat".format(job["id"]),
            {"worker": "worker-1", "lease_seconds": 60},
        )
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["job"]["state"], "leased")
        self.assertEqual(payload["job"]["worker"], "worker-1")
        self.assertEqual(payload["job"]["attempts"], 1)
        result = {"result": {"exit_code": 0, "stdout": "ok\n", "stderr": ""}}
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/complete".format(job["id"]),
            {"worker": "worker-1", "result": result},
        )
        self.assertEqual(status, 200, payload)
        done = payload["job"]
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["result"], result)
        self.assertIsNone(done["lease_until"])
        self.assertEqual(done["worker"], "worker-1")
        self.assertEqual(self.store.get_job(job["id"]), done)

    def test_complete_without_result_stores_null(self):
        job = self.create_job({})
        self.assertEqual(self.lease_job(worker="w")[0], 200)
        status, _, payload = self.call(
            "POST", "/v1/jobs/{}/complete".format(job["id"]), {"worker": "w"}
        )
        self.assertEqual(status, 200)
        self.assertIsNone(payload["job"]["result"])

    def test_heartbeat_ownership_and_state_conflicts(self):
        job = self.create_job({})
        self.assertEqual(self.lease_job(worker="w1")[0], 200)
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/heartbeat".format(job["id"]),
            {"worker": "w2", "lease_seconds": 30},
        )
        self.assert_error(status, payload, 409, "conflict")
        self.assertEqual(
            self.call("POST", "/v1/jobs/999/heartbeat", {"worker": "w1", "lease_seconds": 30})[0],
            404,
        )
        self.assertEqual(
            self.call("POST", "/v1/jobs/{}/complete".format(job["id"]), {"worker": "w1"})[0], 200
        )
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/heartbeat".format(job["id"]),
            {"worker": "w1", "lease_seconds": 30},
        )
        self.assert_error(status, payload, 409, "conflict")
        second = self.create_job({})
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/heartbeat".format(second["id"]),
            {"worker": "w1", "lease_seconds": 30},
        )
        self.assert_error(status, payload, 409, "conflict")

    def test_heartbeat_after_expiry_is_409(self):
        job = self.create_job({})
        self.assertEqual(self.lease_job(worker="w1", lease_seconds=0.12)[0], 200)
        time.sleep(0.22)
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/heartbeat".format(job["id"]),
            {"worker": "w1", "lease_seconds": 30},
        )
        self.assert_error(status, payload, 409, "conflict")
        self.assertIn("expired", payload["error"]["message"])
        self.assertEqual(self.store.get_job(job["id"])["state"], "leased")

    def test_complete_and_fail_require_owner_and_active_lease(self):
        job = self.create_job({})
        self.assertEqual(self.lease_job(worker="w1", lease_seconds=30)[0], 200)
        for action, body in (
            ("complete", {"worker": "w2", "result": {}}),
            ("fail", {"worker": "w2", "error": "nope"}),
        ):
            with self.subTest(action=action, wrong="worker"):
                status, _, payload = self.call(
                    "POST", "/v1/jobs/{}/{}".format(job["id"], action), body
                )
                self.assert_error(status, payload, 409, "conflict")
                self.assertEqual(self.store.get_job(job["id"])["state"], "leased")
        for action, body in (
            ("complete", {"worker": "w1"}),
            ("fail", {"worker": "w1", "error": "nope"}),
        ):
            with self.subTest(action=action, missing="job"):
                status, _, payload = self.call("POST", "/v1/jobs/999/" + action, body)
                self.assert_error(status, payload, 404, "not_found")
        queued = self.create_job({})
        for action, body in (
            ("complete", {"worker": "w1"}),
            ("fail", {"worker": "w1", "error": "nope"}),
        ):
            with self.subTest(action=action, state="queued"):
                status, _, payload = self.call(
                    "POST", "/v1/jobs/{}/{}".format(queued["id"], action), body
                )
                self.assert_error(status, payload, 409, "conflict")

    def test_expired_lease_cannot_be_completed_or_failed_by_old_owner(self):
        for index, (action, body) in enumerate(
            (
                ("complete", {"worker": "w1", "result": {}}),
                ("fail", {"worker": "w1", "error": "late"}),
            )
        ):
            queue = "expired-{}".format(index)
            with self.subTest(action=action):
                job = self.create_job({}, queue=queue)
                status, _, leased = self.lease_job(queue=queue, worker="w1", lease_seconds=0.12)
                self.assertEqual(status, 200)
                self.assertEqual(leased["job"]["id"], job["id"])
                time.sleep(0.22)
                status, _, payload = self.call(
                    "POST", "/v1/jobs/{}/{}".format(job["id"], action), body
                )
                self.assert_error(status, payload, 409, "conflict")
                self.assertIn("expired", payload["error"]["message"])

    def test_fail_requeues_and_is_leaseable_immediately(self):
        job = self.create_job({"x": 1}, max_attempts=3)
        self.assertEqual(self.lease_job(worker="w1")[0], 200)
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/fail".format(job["id"]),
            {"worker": "w1", "error": "boom"},
        )
        self.assertEqual(status, 200, payload)
        failed = payload["job"]
        self.assertEqual(failed["state"], "queued")
        self.assertEqual(failed["attempts"], 1)
        self.assertEqual(failed["last_error"], "boom")
        self.assertIsNone(failed["worker"])
        self.assertIsNone(failed["lease_until"])
        status, _, payload = self.lease_job(worker="w2")
        self.assertEqual(status, 200)
        self.assertEqual(payload["job"]["id"], job["id"])
        self.assertEqual(payload["job"]["attempts"], 2)
        self.assertEqual(payload["job"]["worker"], "w2")

    def test_fail_with_retry_after_delays_requeue(self):
        job = self.create_job({})
        self.assertEqual(self.lease_job(worker="w1")[0], 200)
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/fail".format(job["id"]),
            {"worker": "w1", "error": "wait", "retry_after": 0.2},
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["job"]["state"], "queued")
        self.assertEqual(self.lease_job(worker="w2")[0], 204)
        time.sleep(0.3)
        status, _, payload = self.lease_job(worker="w2")
        self.assertEqual(status, 200)
        self.assertEqual(payload["job"]["id"], job["id"])

    def test_fail_at_max_attempts_and_permanent_become_dead(self):
        exhausted = self.create_job({}, max_attempts=1)
        self.assertEqual(self.lease_job(worker="w1")[0], 200)
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/fail".format(exhausted["id"]),
            {"worker": "w1", "error": "only try"},
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["job"]["state"], "dead")
        self.assertEqual(payload["job"]["last_error"], "only try")
        self.assertIsNone(payload["job"]["lease_until"])
        permanent = self.create_job({}, max_attempts=5)
        self.assertEqual(self.lease_job(worker="w1")[0], 200)
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/fail".format(permanent["id"]),
            {"worker": "w1", "error": "fatal", "retry_after": 999, "permanent": True},
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["job"]["state"], "dead")
        self.assertEqual(payload["job"]["attempts"], 1)
        self.assertEqual(self.lease_job(worker="w2")[0], 204)

    def test_action_body_validation(self):
        job = self.create_job({})
        self.assertEqual(self.lease_job(worker="w1")[0], 200)
        heartbeat_cases = [
            ({}, "worker"),
            ({"worker": "w1"}, "lease_seconds"),
            ({"worker": "", "lease_seconds": 10}, "worker"),
            ({"worker": "w1", "lease_seconds": 0}, "lease_seconds"),
            ({"worker": "w1", "lease_seconds": 86401}, "lease_seconds"),
            ({"worker": "w1", "lease_seconds": True}, "lease_seconds"),
            ({"worker": "w1", "lease_seconds": 10, "extra": 1}, "unknown"),
        ]
        for body, needle in heartbeat_cases:
            with self.subTest(action="heartbeat", body=body):
                status, _, payload = self.call(
                    "POST", "/v1/jobs/{}/heartbeat".format(job["id"]), body
                )
                self.assert_error(status, payload, 400, "invalid_request")
                self.assertIn(needle, payload["error"]["message"])
        complete_cases = [
            ({}, "worker"),
            ({"worker": "", "result": 1}, "worker"),
            ({"worker": "w1", "result": 1, "extra": 2}, "unknown"),
        ]
        for body, needle in complete_cases:
            with self.subTest(action="complete", body=body):
                status, _, payload = self.call(
                    "POST", "/v1/jobs/{}/complete".format(job["id"]), body
                )
                self.assert_error(status, payload, 400, "invalid_request")
                self.assertIn(needle, payload["error"]["message"])
        fail_cases = [
            ({}, "worker"),
            ({"worker": "w1"}, "error"),
            ({"worker": "w1", "error": ""}, "error"),
            ({"worker": "w1", "error": "   "}, "error"),
            ({"worker": "w1", "error": 5}, "error"),
            ({"worker": "w1", "error": "x", "retry_after": -1}, "retry_after"),
            ({"worker": "w1", "error": "x", "retry_after": True}, "retry_after"),
            ({"worker": "w1", "error": "x", "permanent": "yes"}, "permanent"),
            ({"worker": "w1", "error": "x", "permanent": 1}, "permanent"),
            ({"worker": "w1", "error": "x", "extra": 1}, "unknown"),
        ]
        for body, needle in fail_cases:
            with self.subTest(action="fail", body=body):
                status, _, payload = self.call("POST", "/v1/jobs/{}/fail".format(job["id"]), body)
                self.assert_error(status, payload, 400, "invalid_request")
                self.assertIn(needle, payload["error"]["message"])
        self.assertEqual(self.store.get_job(job["id"])["state"], "leased")

    def test_action_invalid_json_and_ids(self):
        for action in ("heartbeat", "complete", "fail"):
            with self.subTest(action=action, body="bad-json"):
                status, _, payload = self.call("POST", "/v1/jobs/1/" + action, raw_body=b"{oops")
                self.assert_error(status, payload, 400, "invalid_json")
            with self.subTest(action=action, body="array"):
                status, _, payload = self.call("POST", "/v1/jobs/1/" + action, body=[1])
                self.assert_error(status, payload, 400, "invalid_request")
            with self.subTest(action=action, job_id="abc"):
                status, _, payload = self.call("POST", "/v1/jobs/abc/" + action, body={})
                self.assert_error(status, payload, 400, "invalid_request")


class BodyLimitTests(HttpTestCase):
    def _manual_request(self, headers: List[Tuple[str, str]]) -> Tuple[int, Any]:
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            connection.putrequest("POST", "/v1/jobs")
            for name, value in headers:
                connection.putheader(name, value)
            connection.endheaders()
            response = connection.getresponse()
            raw = response.read()
            return response.status, json.loads(raw.decode("utf-8")) if raw else None
        finally:
            connection.close()

    def test_oversized_content_length_is_413_without_sending_body(self):
        status, payload = self._manual_request(
            [("Content-Length", str(MAX_BODY_BYTES + 1)), ("Content-Type", "application/json")]
        )
        self.assert_error(status, payload, 413, "payload_too_large")
        status, _, health = self.call("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(health["status"], "ok")

    def test_actual_body_one_byte_over_limit_is_413(self):
        prefix = b'{"payload":"'
        suffix = b'"}'
        size = MAX_BODY_BYTES - len(prefix) - len(suffix) + 1
        raw = prefix + (b"x" * size) + suffix
        self.assertEqual(len(raw), MAX_BODY_BYTES + 1)
        status, _, payload = http_json(
            self.port,
            "POST",
            "/v1/jobs",
            raw_body=raw,
            headers={"Content-Type": "application/json"},
        )
        self.assert_error(status, payload, 413, "payload_too_large")
        self.assertEqual(self.store.list_jobs(), [])
        self.assertEqual(self.call("GET", "/health")[0], 200)

    def test_body_exactly_at_limit_is_accepted(self):
        prefix = b'{"payload":"'
        suffix = b'"}'
        size = MAX_BODY_BYTES - len(prefix) - len(suffix)
        raw = prefix + (b"x" * size) + suffix
        self.assertEqual(len(raw), MAX_BODY_BYTES)
        status, _, payload = http_json(
            self.port,
            "POST",
            "/v1/jobs",
            raw_body=raw,
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(status, 201, payload)
        self.assertEqual(len(payload["payload"]), size)
        self.assertEqual(payload["payload"], "x" * size)

    def test_oversized_limit_on_other_post_endpoints_is_413(self):
        for target in (
            "/v1/leases",
            "/v1/jobs/1/heartbeat",
            "/v1/jobs/1/complete",
            "/v1/jobs/1/fail",
        ):
            with self.subTest(target=target):
                status, _, payload = self.call("POST", target, raw_body=b"x" * (MAX_BODY_BYTES + 1))
                self.assert_error(status, payload, 413, "payload_too_large")

    def test_invalid_content_length_is_400(self):
        for value in ("abc", "-1", "1.5", ""):
            with self.subTest(value=value):
                status, payload = self._manual_request([("Content-Length", value)])
                self.assert_error(status, payload, 400, "invalid_request")

    def test_transfer_encoding_is_rejected(self):
        status, payload = self._manual_request([("Transfer-Encoding", "chunked")])
        self.assert_error(status, payload, 400, "invalid_request")


class ConcurrencyTests(HttpTestCase):
    def test_two_threads_leasing_many_jobs_never_receive_duplicates(self):
        total = 60
        for index in range(total):
            self.store.enqueue({"n": index}, priority=index % 5, max_attempts=5)
        barrier = threading.Barrier(2)
        results: Dict[str, List[int]] = {}
        errors: List[BaseException] = []

        def run(name: str) -> None:
            claimed: List[int] = []
            try:
                barrier.wait(timeout=10)
                while True:
                    status, _, payload = http_json(
                        self.port,
                        "POST",
                        "/v1/leases",
                        {"queue": "default", "worker": name, "lease_seconds": 60},
                    )
                    if status == 204:
                        break
                    if status != 200:
                        raise AssertionError(
                            "unexpected lease response: {} {}".format(status, payload)
                        )
                    claimed.append(payload["job"]["id"])
            except BaseException as exc:  # noqa: BLE001 - re-raised in the main thread below
                errors.append(exc)
            finally:
                results[name] = claimed

        threads = [
            threading.Thread(target=run, args=("worker-a",)),
            threading.Thread(target=run, args=("worker-b",)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        combined = results["worker-a"] + results["worker-b"]
        self.assertEqual(len(combined), total)
        self.assertEqual(sorted(combined), list(range(1, total + 1)))
        jobs = self.store.list_jobs(limit=500)
        self.assertEqual({job["state"] for job in jobs}, {"leased"})
        self.assertEqual({job["attempts"] for job in jobs}, {1})
        self.assertTrue({job["worker"] for job in jobs} <= {"worker-a", "worker-b"})

    def test_threads_racing_heartbeats_and_complete_keep_one_owner(self):
        job = self.create_job({"race": True})
        self.assertEqual(self.lease_job(worker="owner", lease_seconds=30)[0], 200)
        outcomes: List[int] = []
        lock = threading.Lock()
        barrier = threading.Barrier(6)

        def heartbeat() -> None:
            barrier.wait(timeout=10)
            status, _, _ = http_json(
                self.port,
                "POST",
                "/v1/jobs/{}/heartbeat".format(job["id"]),
                {"worker": "owner", "lease_seconds": 30},
            )
            with lock:
                outcomes.append(status)

        threads = [threading.Thread(target=heartbeat) for _ in range(5)]
        for thread in threads:
            thread.start()
        barrier.wait(timeout=10)
        status, _, payload = self.call(
            "POST",
            "/v1/jobs/{}/complete".format(job["id"]),
            {"worker": "owner", "result": {"ok": True}},
        )
        self.assertEqual(status, 200, payload)
        for thread in threads:
            thread.join(timeout=10)
        # Heartbeats either ran before completion (200) or after it (409); nothing else.
        self.assertTrue(set(outcomes) <= {200, 409}, outcomes)
        final = self.store.get_job(job["id"])
        self.assertEqual(final["state"], "done")
        self.assertEqual(final["result"], {"ok": True})


class ServerProcessTests(TempDirMixin, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.db = make_database(self.tmp)

    def test_port_zero_prints_ready_line_serves_and_stops_on_sigterm(self):
        server = ServerProcess(self.db)
        with server:
            assert server.port is not None
            self.assertGreater(server.port, 0)
            status, _, health = http_json(server.port, "GET", "/health")
            self.assertEqual(status, 200)
            self.assertEqual(health, {"status": "ok", "version": "0.1.0"})
            status, _, job = http_json(server.port, "POST", "/v1/jobs", {"payload": {"e2e": True}})
            self.assertEqual(status, 201)
            self.assertEqual(job["id"], 1)
            status, _, payload = http_json(server.port, "GET", "/v1/jobs/1")
            self.assertEqual(status, 200)
            self.assertEqual(payload["payload"], {"e2e": True})
            code, stdout, stderr = server.terminate()
        self.assertEqual(code, 0, stderr)
        self.assertEqual(stdout, "")
        self.assertEqual(stderr, "")
        with self.assertRaises(OSError):
            socket.create_connection(("127.0.0.1", server.port or 1), timeout=0.5).close()

    def test_sigint_also_shuts_down_cleanly(self):
        server = ServerProcess(self.db)
        with server:
            assert server.process is not None
            status, _, _ = http_json(server.port or 1, "GET", "/health")
            self.assertEqual(status, 200)
            server.process.send_signal(signal.SIGINT)
            stdout, stderr = server.process.communicate(timeout=10)
            code = server.process.returncode
            server.process = None
        self.assertEqual(code, 0, stderr)
        self.assertEqual(stdout, "")
        self.assertEqual(stderr, "")

    def test_requests_do_not_produce_access_log_lines(self):
        server = ServerProcess(self.db)
        with server:
            for _ in range(3):
                http_json(server.port or 1, "GET", "/health")
                http_json(server.port or 1, "GET", "/v1/no-such-path")
            code, stdout, stderr = server.terminate()
        self.assertEqual(code, 0)
        self.assertEqual(stdout, "")
        self.assertEqual(stderr, "")

    def test_serve_refuses_uninitialized_database(self):
        missing = self.tmp / "missing.db"
        proc = run_cli("serve", str(missing), "--port", "0")
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(proc.stdout, "")
        self.assertTrue(proc.stderr.startswith("jobgrid: "), proc.stderr)
        self.assertIn("not initialized", proc.stderr)
        self.assertEqual(len(proc.stderr.splitlines()), 1)

    def test_serve_rejects_bad_port_and_busy_port(self):
        proc = run_cli("serve", str(self.db), "--port", "70000")
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(proc.stdout, "")
        self.assertTrue(proc.stderr.startswith("jobgrid: "))
        server = ServerProcess(self.db)
        with server:
            assert server.port is not None
            busy = run_cli("serve", str(self.db), "--port", str(server.port), "--host", "127.0.0.1")
            self.assertEqual(busy.returncode, 2)
            self.assertEqual(busy.stdout, "")
            self.assertTrue(busy.stderr.startswith("jobgrid: "), busy.stderr)
            code, _, _ = server.terminate()
        self.assertEqual(code, 0)


if __name__ == "__main__":
    unittest.main()
