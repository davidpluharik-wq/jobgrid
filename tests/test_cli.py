"""CLI text/JSON output, validation and exit-code contract tests."""

from __future__ import annotations

import json
import unittest

from jobgrid.store import JOB_FIELDS, QueueStore
from tests.support import FixedClock, TempDirMixin, invoke_cli
from tests.support import run_cli as subprocess_cli


def run_cli(*args: str):
    return invoke_cli(*args)


def run_json(*args: str, expect: int = 0):
    proc = run_cli(*args)
    if proc.returncode != expect:
        raise AssertionError(
            "jobgrid {} exited {} (expected {}): {}{}".format(
                " ".join(args), proc.returncode, expect, proc.stdout, proc.stderr
            )
        )
    return json.loads(proc.stdout)


class CliTestCase(TempDirMixin, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.db = str(self.tmp / "jobs.db")

    def assert_error(self, proc, code: int, prefix: str = "jobgrid: ") -> None:
        self.assertEqual(proc.returncode, code, proc.stdout + proc.stderr)
        self.assertEqual(proc.stdout, "", proc.stdout)
        self.assertTrue(proc.stderr.startswith(prefix), proc.stderr)
        self.assertEqual(len(proc.stderr.splitlines()), 1, proc.stderr)
        self.assertNotIn("Traceback", proc.stderr)

    def init(self) -> None:
        proc = run_cli("init", self.db)
        self.assertEqual(proc.returncode, 0, proc.stderr)

    def populate(self):
        self.init()
        clock = FixedClock("2026-03-04T05:06:07Z")
        store = QueueStore(self.db, clock=clock)
        first = store.enqueue({"n": 1}, queue="reports", priority=5)
        clock.advance(1)
        second = store.enqueue({"n": 2}, queue="default")
        clock.advance(1)
        third = store.enqueue({"n": 3}, queue="reports")
        clock.advance(1)
        fourth = store.enqueue({"n": 4}, queue="emails")
        store.lease("reports", "worker-1", 30)
        store.fail(first["id"], "worker-1", "line1\nline2", permanent=True)
        store.lease("default", "worker-1", 30)
        store.complete(
            second["id"], "worker-1", {"result": {"exit_code": 0, "stdout": "ok\n", "stderr": ""}}
        )
        return store, [first, second, third, fourth]


class VersionAndUsageTests(CliTestCase):
    def test_version_before_and_after_subcommand(self):
        for args in (("--version",), ("list", "--version"), ("--json", "--version")):
            with self.subTest(args=args):
                proc = run_cli(*args)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertEqual(proc.stdout, "jobgrid 0.1.0\n")
                self.assertEqual(proc.stderr, "")

    def test_no_arguments_and_unknown_command(self):
        self.assert_error(run_cli(), 2)
        self.assert_error(run_cli("--json"), 2)
        proc = run_cli("bogus")
        self.assert_error(proc, 2)
        self.assertIn("bogus", proc.stderr)

    def test_missing_arguments_and_bad_options(self):
        cases = [
            ("init",),
            ("enqueue",),
            ("enqueue", self.db),
            ("list",),
            ("show",),
            ("show", self.db),
            ("stats",),
            ("serve",),
            ("worker",),
        ]
        for args in cases:
            with self.subTest(args=args):
                self.assert_error(run_cli(*args), 2)
        self.assert_error(run_cli("list", self.db, "extra"), 2)
        self.assert_error(run_cli("show", self.db, "1", "extra"), 2)

    def test_help_prints_usage_and_exits_zero(self):
        for args in (("--help",), ("enqueue", "--help"), ("worker", "--help")):
            with self.subTest(args=args):
                proc = run_cli(*args)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertIn("usage:", proc.stdout.lower())
        worker_help = run_cli("worker", "--help")
        self.assertIn("-- COMMAND", worker_help.stdout)

    def test_json_flag_is_accepted_before_or_after_subcommand(self):
        self.init()
        before = run_json("--json", "enqueue", self.db, '{"a": 1}')
        after = run_json("enqueue", self.db, '{"a": 2}', "--json")
        self.assertEqual(before["id"], 1)
        self.assertEqual(after["id"], 2)
        self.assertEqual(run_json("--json", "list", self.db), {"jobs": [before, after]})
        self.assertEqual(run_json("list", self.db, "--json"), {"jobs": [before, after]})
        self.assertEqual(run_json("--json", "show", self.db, "1"), before)
        self.assertEqual(run_json("show", self.db, "1", "--json"), before)
        self.assertEqual(run_json("stats", self.db, "--json"), run_json("--json", "stats", self.db))

    def test_errors_are_never_json_even_with_json_flag(self):
        for args in (
            ("--json", "show", self.db, "1"),
            ("--json", "list", "missing-dir/nope.db"),
            ("show", "missing-dir/nope.db", "1", "--json"),
        ):
            with self.subTest(args=args):
                proc = run_cli(*args)
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(proc.stdout, "")
                self.assertTrue(proc.stderr.startswith("jobgrid: "), proc.stderr)


class InitCommandTests(CliTestCase):
    def test_init_creates_database_and_is_idempotent(self):
        proc = run_cli("init", self.db)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stdout, "initialized {}\n".format(self.db))
        self.assertEqual(proc.stderr, "")
        first = run_cli("enqueue", self.db, '{"x": 1}')
        self.assertEqual(first.returncode, 0, first.stderr)
        again = run_cli("init", self.db)
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertEqual(again.stdout, "initialized {}\n".format(self.db))
        listed = run_json("--json", "list", self.db)
        self.assertEqual([job["id"] for job in listed["jobs"]], [1])

    def test_init_json_output(self):
        payload = run_json("--json", "init", self.db)
        self.assertEqual(payload, {"database": self.db, "schema_version": 1, "initialized": True})
        self.assertTrue((self.tmp / "jobs.db").is_file())

    def test_commands_on_uninitialized_database_exit_two(self):
        for args in (
            ("list", self.db),
            ("show", self.db, "1"),
            ("stats", self.db),
            ("enqueue", self.db, "{}"),
        ):
            with self.subTest(args=args):
                proc = run_cli(*args)
                self.assert_error(proc, 2)
                self.assertIn("not initialized", proc.stderr)

    def test_init_in_missing_directory_or_directory_path_is_exit_two(self):
        missing = str(self.tmp / "nope" / "jobs.db")
        proc = run_cli("init", missing)
        self.assert_error(proc, 2)
        self.assertIn("cannot open database", proc.stderr)
        directory = self.tmp / "a-directory"
        directory.mkdir()
        proc = run_cli("init", str(directory))
        self.assert_error(proc, 2)


class EnqueueCommandTests(CliTestCase):
    def setUp(self):
        super().setUp()
        self.init()

    def test_enqueue_prints_id_and_stores_payload(self):
        proc = run_cli("enqueue", self.db, '{"task": "resize", "width": 800}')
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stdout, "1\n")
        self.assertEqual(proc.stderr, "")
        proc = run_cli(
            "enqueue",
            self.db,
            "null",
            "--queue",
            "reports",
            "--priority",
            "7",
            "--max-attempts",
            "5",
            "--delay",
            "60",
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stdout, "2\n")
        jobs = run_json("--json", "list", self.db)["jobs"]
        self.assertEqual(jobs[0]["payload"], {"task": "resize", "width": 800})
        self.assertEqual(jobs[1]["queue"], "reports")
        self.assertEqual(jobs[1]["payload"], None)
        self.assertEqual(jobs[1]["priority"], 7)
        self.assertEqual(jobs[1]["max_attempts"], 5)
        self.assertNotEqual(jobs[1]["available_at"], jobs[1]["created_at"])

    def test_enqueue_json_prints_full_job(self):
        job = run_json("enqueue", self.db, '[1, 2, {"three": 3}]', "--json")
        self.assertEqual(tuple(job.keys()), JOB_FIELDS)
        self.assertEqual(job["id"], 1)
        self.assertEqual(job["payload"], [1, 2, {"three": 3}])
        self.assertEqual(run_json("show", self.db, "1", "--json"), job)

    def test_invalid_payload_json_is_exit_two(self):
        for payload in ("{", "not json", "{'single': 1}", "", "[1,"):
            with self.subTest(payload=payload):
                proc = run_cli("enqueue", self.db, payload)
                self.assert_error(proc, 2)
                self.assertIn("invalid payload JSON", proc.stderr)
        self.assertEqual(run_json("--json", "list", self.db), {"jobs": []})

    def test_invalid_enqueue_options_are_exit_two(self):
        cases = [
            (("--queue", ""), "queue"),
            (("--queue", "bad\nname"), "queue"),
            (("--queue", "x" * 65), "queue"),
            (("--priority", "abc"), "priority"),
            (("--priority", "2147483648"), "priority"),
            (("--max-attempts", "0"), "max_attempts"),
            (("--max-attempts", "-1"), "max_attempts"),
            (("--max-attempts", "abc"), "--max-attempts"),
            (("--delay", "-1"), "non-negative"),
            (("--delay", "abc"), "non-negative"),
            (("--delay", "nan"), "non-negative"),
            (("--delay", "1e30"), "delay_seconds"),
        ]
        for options, needle in cases:
            with self.subTest(options=options):
                proc = run_cli("enqueue", self.db, "{}", *options)
                self.assert_error(proc, 2)
                self.assertIn(needle.lower(), proc.stderr.lower())
        self.assertEqual(run_json("--json", "list", self.db), {"jobs": []})

    def test_enqueue_on_missing_database_is_exit_two(self):
        proc = run_cli("enqueue", str(self.tmp / "missing.db"), "{}")
        self.assert_error(proc, 2)
        self.assertIn("not initialized", proc.stderr)


class ListCommandTests(CliTestCase):
    def test_list_empty_prints_header_only(self):
        self.init()
        proc = run_cli("list", self.db)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            proc.stdout.splitlines(),
            ["id  queue  state  priority  attempts  worker  available_at  last_error"],
        )
        self.assertEqual(run_json("--json", "list", self.db), {"jobs": []})

    def test_list_text_table_columns_and_newline_escaping(self):
        self.populate()
        proc = run_cli("list", self.db)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stderr, "")
        lines = proc.stdout.splitlines()
        self.assertEqual(
            lines[0].split(),
            [
                "id",
                "queue",
                "state",
                "priority",
                "attempts",
                "worker",
                "available_at",
                "last_error",
            ],
        )
        self.assertEqual(len(lines), 5)
        self.assertIn("reports", lines[1])
        self.assertIn("dead", lines[1])
        self.assertIn("worker-1", lines[1])
        self.assertIn("line1\\nline2", lines[1])
        self.assertNotIn("line1\nline2", proc.stdout)
        self.assertIn("done", lines[2])
        self.assertIn("2026-03-04T05:06:07Z", lines[1])
        self.assertIn("2026-03-04T05:06:10Z", lines[4])

    def test_list_filters_and_limit(self):
        self.populate()
        jobs = run_json("--json", "list", self.db)["jobs"]
        self.assertEqual([job["id"] for job in jobs], [1, 2, 3, 4])
        self.assertEqual(
            [
                job["id"]
                for job in run_json("list", self.db, "--json", "--queue", "reports")["jobs"]
            ],
            [1, 3],
        )
        self.assertEqual(
            [job["id"] for job in run_json("list", self.db, "--json", "--state", "queued")["jobs"]],
            [3, 4],
        )
        self.assertEqual(
            [
                job["id"]
                for job in run_json(
                    "list", self.db, "--json", "--queue", "reports", "--state", "queued"
                )["jobs"]
            ],
            [3],
        )
        self.assertEqual(
            [job["id"] for job in run_json("list", self.db, "--json", "--limit", "2")["jobs"]],
            [1, 2],
        )

    def test_list_validation_errors(self):
        self.populate()
        cases = [
            (("--state", "running"), "state"),
            (("--state", ""), "state"),
            (("--limit", "0"), "limit"),
            (("--limit", "501"), "limit"),
            (("--limit", "-1"), "limit"),
            (("--limit", "abc"), "limit"),
            (("--queue", ""), "queue"),
            (("--queue", "bad\nname"), "queue"),
        ]
        for options, needle in cases:
            with self.subTest(options=options):
                proc = run_cli("list", self.db, *options)
                self.assert_error(proc, 2)
                self.assertIn(needle, proc.stderr.lower())
        self.assertEqual(run_cli("list", self.db, "--limit", "500").returncode, 0)

    def test_list_missing_database_is_exit_two(self):
        proc = run_cli("list", str(self.tmp / "missing.db"))
        self.assert_error(proc, 2)
        self.assertIn("not initialized", proc.stderr)


class ShowCommandTests(CliTestCase):
    def test_show_text_contains_every_field(self):
        self.populate()
        proc = run_cli("show", self.db, "1")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stderr, "")
        text = proc.stdout
        for field in JOB_FIELDS:
            self.assertIn("{}:".format(field), text)
        self.assertIn('payload:      {"n":1}', text)
        self.assertIn("queue:        reports", text)
        self.assertIn("state:        dead", text)
        self.assertIn("priority:     5", text)
        self.assertIn("attempts:     1", text)
        self.assertIn("max_attempts: 3", text)
        self.assertIn("available_at: 2026-03-04T05:06:07Z", text)
        self.assertIn("created_at:   2026-03-04T05:06:07Z", text)
        self.assertIn("updated_at:   2026-03-04T05:06:10Z", text)
        self.assertIn("lease_until:  -", text)
        self.assertIn("worker:       worker-1", text)
        self.assertIn("result:       -", text)
        self.assertIn('last_error:   "line1\\nline2"', text)
        done_text = run_cli("show", self.db, "2").stdout
        self.assertIn(
            'result:       {"result":{"exit_code":0,"stdout":"ok\\n","stderr":""}}', done_text
        )

    def test_show_json_matches_stored_job(self):
        store, jobs = self.populate()
        for identifier in (1, 2, 3, 4):
            with self.subTest(identifier=identifier):
                payload = run_json("show", self.db, str(identifier), "--json")
                self.assertEqual(payload, store.get_job(identifier))
                self.assertEqual(tuple(payload.keys()), JOB_FIELDS)

    def test_show_missing_job_exits_one(self):
        self.populate()
        for args in (("show", self.db, "999"), ("--json", "show", self.db, "999")):
            with self.subTest(args=args):
                proc = run_cli(*args)
                self.assert_error(proc, 1)
                self.assertEqual(proc.stderr, "jobgrid: job 999 not found\n")

    def test_show_invalid_id_is_exit_two(self):
        self.populate()
        for identifier in ("abc", "0", "-1", "1.5"):
            with self.subTest(identifier=identifier):
                proc = run_cli("show", self.db, identifier)
                self.assert_error(proc, 2)
                self.assertIn("job id", proc.stderr)


class StatsCommandTests(CliTestCase):
    def test_stats_empty_text_and_json(self):
        self.init()
        proc = run_cli("stats", self.db)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            proc.stdout,
            "queue  queued  leased  done  dead\ntotal       0       0     0     0\n",
        )
        self.assertEqual(
            run_json("stats", self.db, "--json"),
            {"queues": {}, "totals": {"queued": 0, "leased": 0, "done": 0, "dead": 0}},
        )

    def test_stats_text_table_counts(self):
        self.populate()
        proc = run_cli("stats", self.db)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stderr, "")
        self.assertEqual(
            proc.stdout,
            "queue    queued  leased  done  dead\n"
            "default       0       0     1     0\n"
            "emails        1       0     0     0\n"
            "reports       1       0     0     1\n"
            "total         2       0     1     1\n",
        )
        self.assertEqual(run_cli("stats", self.db).stdout, proc.stdout)

    def test_stats_queue_filter_and_json(self):
        self.populate()
        proc = run_cli("stats", self.db, "--queue", "reports")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(
            proc.stdout,
            "queue    queued  leased  done  dead\n"
            "reports       1       0     0     1\n"
            "total         1       0     0     1\n",
        )
        self.assertEqual(
            run_json("stats", self.db, "--queue", "reports", "--json"),
            {
                "queues": {"reports": {"queued": 1, "leased": 0, "done": 0, "dead": 1}},
                "totals": {"queued": 1, "leased": 0, "done": 0, "dead": 1},
            },
        )
        missing = run_json("stats", self.db, "--queue", "missing", "--json")
        self.assertEqual(missing["queues"], {})
        self.assertEqual(
            run_cli("stats", self.db, "--queue", "missing").stdout,
            "queue  queued  leased  done  dead\ntotal       0       0     0     0\n",
        )

    def test_stats_validation_errors(self):
        self.populate()
        for options in (("--queue", ""), ("--queue", "   "), ("--queue", "bad\nname")):
            with self.subTest(options=options):
                proc = run_cli("stats", self.db, *options)
                self.assert_error(proc, 2)
                self.assertIn("queue", proc.stderr)

    def test_stats_is_deterministic_and_has_no_current_time(self):
        self.populate()
        first = run_cli("--json", "stats", self.db).stdout
        second = run_cli("--json", "stats", self.db).stdout
        self.assertEqual(first, second)
        self.assertNotIn("2026-03-04T05:06:07Z", first)
        self.assertEqual(
            json.loads(first),
            {
                "queues": {
                    "default": {"queued": 0, "leased": 0, "done": 1, "dead": 0},
                    "emails": {"queued": 1, "leased": 0, "done": 0, "dead": 0},
                    "reports": {"queued": 1, "leased": 0, "done": 0, "dead": 1},
                },
                "totals": {"queued": 2, "leased": 0, "done": 1, "dead": 1},
            },
        )


class ServeOptionTests(CliTestCase):
    def test_serve_bad_port_is_usage_error(self):
        self.init()
        for value in ("70000", "-1", "abc"):
            with self.subTest(value=value):
                proc = run_cli("serve", self.db, "--port", value)
                self.assert_error(proc, 2)
                self.assertIn("port", proc.stderr.lower())

    def test_serve_missing_database_is_domain_io_error(self):
        proc = run_cli("serve", str(self.tmp / "missing.db"), "--port", "0")
        self.assert_error(proc, 2)
        self.assertIn("not initialized", proc.stderr)


class RoundTripTests(CliTestCase):
    def test_commands_share_one_database_with_http_store(self):
        proc = run_cli("init", self.db)
        self.assertEqual(proc.returncode, 0)
        job = run_json(
            "enqueue", self.db, '{"round": "trip"}', "--queue", "q", "--priority", "4", "--json"
        )
        store = QueueStore(self.db)
        leased = store.lease("q", "http-worker", 30)
        self.assertEqual(leased["id"], job["id"])
        self.assertEqual(leased["worker"], "http-worker")
        shown = run_json("show", self.db, str(job["id"]), "--json")
        self.assertEqual(shown["state"], "leased")
        self.assertEqual(shown["attempts"], 1)
        listed = run_json("list", self.db, "--state", "leased", "--json")
        self.assertEqual([item["id"] for item in listed["jobs"]], [job["id"]])
        self.assertEqual(run_json("stats", self.db, "--json")["totals"]["leased"], 1)

    def test_cli_reads_example_database_from_readme(self):
        proc = subprocess_cli("stats", "examples/demo.db")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("reports", proc.stdout)


class SubprocessCliTests(CliTestCase):
    """A few real-process checks for exit codes, streams and startup."""

    def test_version_subprocess(self):
        proc = subprocess_cli("--version")
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(proc.stdout, "jobgrid 0.1.0\n")
        self.assertEqual(proc.stderr, "")

    def test_usage_error_subprocess_is_exit_two(self):
        proc = subprocess_cli("show", self.db)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(proc.stdout, "")
        self.assertEqual(len(proc.stderr.splitlines()), 1, proc.stderr)
        self.assertTrue(proc.stderr.startswith("jobgrid: "), proc.stderr)

    def test_init_enqueue_list_stats_show_subprocess(self):
        self.assertEqual(subprocess_cli("init", self.db).returncode, 0)
        enqueued = subprocess_cli("enqueue", self.db, '{"sub": true}', "--queue", "reports")
        self.assertEqual(enqueued.returncode, 0, enqueued.stderr)
        self.assertEqual(enqueued.stdout, "1\n")
        listed = subprocess_cli("--json", "list", self.db, "--queue", "reports")
        self.assertEqual(listed.returncode, 0, listed.stderr)
        self.assertEqual([job["id"] for job in json.loads(listed.stdout)["jobs"]], [1])
        stats = subprocess_cli("stats", self.db)
        self.assertEqual(stats.returncode, 0, stats.stderr)
        self.assertIn("reports", stats.stdout)
        shown = subprocess_cli("show", self.db, "1", "--json")
        self.assertEqual(shown.returncode, 0, shown.stderr)
        self.assertEqual(json.loads(shown.stdout)["payload"], {"sub": True})

    def test_show_missing_job_subprocess_is_exit_one(self):
        self.assertEqual(subprocess_cli("init", self.db).returncode, 0)
        proc = subprocess_cli("show", self.db, "404")
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(proc.stdout, "")
        self.assertEqual(proc.stderr, "jobgrid: job 404 not found\n")


if __name__ == "__main__":
    unittest.main()
