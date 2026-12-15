"""End-to-end worker tests: CLI worker subprocess against a real localhost server."""

from __future__ import annotations

import signal
import subprocess
import sys
import time
import unittest
from typing import List

from jobgrid.store import QueueStore
from tests.support import (
    ROOT,
    RunningHTTPServer,
    TempDirMixin,
    make_database,
    run_cli,
    wait_for,
)


class WorkerTestCase(TempDirMixin, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.db = make_database(self.tmp)
        self.store = QueueStore(self.db)
        self.server = RunningHTTPServer(self.db).start()
        self.addCleanup(self.server.stop)
        self.processes: List[subprocess.Popen] = []

    def tearDown(self):
        for process in self.processes:
            if process.poll() is None:
                process.kill()
            try:
                process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        super().tearDown()

    def worker_args(self, *args: str) -> List[str]:
        return [sys.executable, "-m", "jobgrid", "worker", self.server.url, *args]

    def run_worker(self, *args: str, timeout: float = 25.0) -> subprocess.CompletedProcess:
        return subprocess.run(
            self.worker_args(*args),
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def start_worker(self, *args: str) -> subprocess.Popen:
        process = subprocess.Popen(
            self.worker_args(*args),
            cwd=str(ROOT),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.processes.append(process)
        return process

    def once(self, *args: str, queue: str = "default", name: str = "worker-1"):
        return self.run_worker("--queue", queue, "--name", name, "--once", *args)


class WorkerSuccessTests(WorkerTestCase):
    def test_command_receives_payload_stdin_and_environment(self):
        script = (
            "import json, os, sys\n"
            "raw = sys.stdin.buffer.read()\n"
            "assert raw.endswith(b'\\n'), raw\n"
            "payload = json.loads(raw)\n"
            "print('sum', payload['a'] + payload['b'])\n"
            "print(os.environ['JOBGRID_JOB_ID'], os.environ['JOBGRID_QUEUE'], "
            "os.environ['JOBGRID_ATTEMPT'], os.environ['JOBGRID_WORKER'])\n"
            "print('on-stderr', file=sys.stderr)\n"
        )
        job = self.store.enqueue({"a": 2, "b": 3}, queue="math")
        proc = self.once("--", sys.executable, "-c", script, queue="math", name="worker-42")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(proc.stdout, "")
        self.assertEqual(proc.stderr, "")
        done = self.store.get_job(job["id"])
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["attempts"], 1)
        self.assertEqual(done["worker"], "worker-42")
        self.assertIsNone(done["lease_until"])
        self.assertEqual(
            done["result"],
            {
                "result": {
                    "exit_code": 0,
                    "stdout": "sum 5\n{} math 1 worker-42\n".format(job["id"]),
                    "stderr": "on-stderr\n",
                }
            },
        )

    def test_payload_is_compact_json_for_scalars_and_collections(self):
        cases = [
            ({"b": 2, "a": 1}, '{"b":2,"a":1}'),
            ([1, "x", None], '[1,"x",null]'),
            (None, "null"),
            ("hello", '"hello"'),
            (42, "42"),
        ]
        for payload, expected_stdin in cases:
            with self.subTest(payload=payload):
                job = self.store.enqueue(payload, queue="payloads")
                script = (
                    "import sys\n"
                    "raw = sys.stdin.buffer.read()\n"
                    "assert raw == ({} + '\\n').encode(), raw\n"
                    "sys.stdout.write('ok')\n".format(repr(expected_stdin))
                )
                proc = self.once("--", sys.executable, "-c", script, queue="payloads")
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                done = self.store.get_job(job["id"])
                self.assertEqual(done["state"], "done")
                self.assertEqual(done["result"]["result"]["stdout"], "ok")

    def test_default_worker_name_uses_pid(self):
        job = self.store.enqueue({})
        proc = self.run_worker(
            "--queue", "default", "--once", "--", sys.executable, "-c", "print('done')"
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        done = self.store.get_job(job["id"])
        self.assertEqual(done["state"], "done")
        self.assertRegex(done["worker"], r"^worker-\d+$")

    def test_large_stdout_and_stderr_are_bounded_tails(self):
        script = (
            "import sys\n"
            "sys.stdout.write('A' * 70000 + 'OUT-TAIL\\n')\n"
            "sys.stderr.write('B' * 70000 + 'ERR-TAIL\\n')\n"
        )
        job = self.store.enqueue({})
        proc = self.once("--", sys.executable, "-c", script)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        done = self.store.get_job(job["id"])
        result = done["result"]["result"]
        self.assertEqual(len(result["stdout"]), 65536)
        self.assertEqual(len(result["stderr"]), 65536)
        self.assertTrue(result["stdout"].endswith("OUT-TAIL\n"))
        self.assertTrue(result["stderr"].endswith("ERR-TAIL\n"))
        self.assertEqual(result["stdout"], "A" * (65536 - len("OUT-TAIL\n")) + "OUT-TAIL\n")

    def test_command_that_exits_zero_with_empty_outputs(self):
        job = self.store.enqueue({"x": 1})
        proc = self.once("--", sys.executable, "-c", "pass")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        done = self.store.get_job(job["id"])
        self.assertEqual(done["result"], {"result": {"exit_code": 0, "stdout": "", "stderr": ""}})

    def test_no_job_available_prints_message_and_exits_zero(self):
        proc = self.run_worker("--queue", "empty", "--once", "--", sys.executable, "-c", "pass")
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(proc.stdout, "no job available\n")
        self.assertEqual(proc.stderr, "")
        self.assertEqual(self.store.list_jobs(), [])

    def test_delayed_job_only_is_not_available_yet(self):
        job = self.store.enqueue({}, queue="later", delay_seconds=3600)
        proc = self.run_worker("--queue", "later", "--once", "--", sys.executable, "-c", "pass")
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(proc.stdout, "no job available\n")
        self.assertEqual(self.store.get_job(job["id"])["state"], "queued")


class WorkerFailureTests(WorkerTestCase):
    def test_nonzero_exit_fails_job_requeues_and_eventually_dies(self):
        job = self.store.enqueue({"x": 1}, queue="flaky", max_attempts=2)
        script = "import sys; print('bad input', file=sys.stderr); sys.exit(7)"
        first = self.once("--", sys.executable, "-c", script, queue="flaky", name="w1")
        self.assertEqual(first.returncode, 1, first.stdout + first.stderr)
        self.assertEqual(first.stdout, "")
        self.assertEqual(first.stderr, "")
        after_first = self.store.get_job(job["id"])
        self.assertEqual(after_first["state"], "queued")
        self.assertEqual(after_first["attempts"], 1)
        self.assertIsNone(after_first["worker"])
        self.assertIsNone(after_first["lease_until"])
        self.assertIsNone(after_first["result"])
        self.assertIn("command exited with code 7", after_first["last_error"])
        self.assertIn("bad input", after_first["last_error"])
        self.assertEqual(after_first["available_at"], after_first["updated_at"])

        # Retry immediately: the retry_after default is 0. This run exhausts max_attempts.
        second = self.once("--", sys.executable, "-c", script, queue="flaky", name="w2")
        self.assertEqual(second.returncode, 1, second.stdout + second.stderr)
        self.assertEqual(second.stdout, "")
        self.assertEqual(second.stderr, "")
        dead = self.store.get_job(job["id"])
        self.assertEqual(dead["state"], "dead")
        self.assertEqual(dead["attempts"], 2)
        self.assertEqual(dead["max_attempts"], 2)
        self.assertEqual(dead["worker"], "w2")
        self.assertIsNone(dead["lease_until"])
        self.assertIn("command exited with code 7", dead["last_error"])

        third = self.once("--", sys.executable, "-c", script, queue="flaky", name="w3")
        self.assertEqual(third.returncode, 0, third.stdout + third.stderr)
        self.assertEqual(third.stdout, "no job available\n")

    def test_attempt_number_is_passed_and_retry_can_succeed(self):
        job = self.store.enqueue({"x": 1}, queue="retry", max_attempts=3)
        script = (
            "import os, sys\n"
            "attempt = int(os.environ['JOBGRID_ATTEMPT'])\n"
            "print('attempt', attempt)\n"
            "if attempt == 1:\n"
            "    print('first try fails', file=sys.stderr)\n"
            "    sys.exit(3)\n"
        )
        first = self.once("--", sys.executable, "-c", script, queue="retry", name="w1")
        self.assertEqual(first.returncode, 1)
        waiting = self.store.get_job(job["id"])
        self.assertEqual(waiting["state"], "queued")
        self.assertEqual(waiting["attempts"], 1)
        self.assertIn("command exited with code 3", waiting["last_error"])
        second = self.once("--", sys.executable, "-c", script, queue="retry", name="w2")
        self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
        done = self.store.get_job(job["id"])
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["attempts"], 2)
        self.assertEqual(done["worker"], "w2")
        self.assertEqual(done["result"]["result"]["stdout"], "attempt 2\n")
        self.assertIn("first try fails", done["last_error"])

    def test_failure_with_empty_stderr_has_code_only(self):
        job = self.store.enqueue({})
        proc = self.once("--", sys.executable, "-c", "import sys; sys.exit(5)")
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertEqual(self.store.get_job(job["id"])["last_error"], "command exited with code 5")

    def test_stderr_tail_is_included_in_error_and_stored(self):
        job = self.store.enqueue({}, max_attempts=1)
        script = "import sys; sys.stderr.write('E' * 70000 + 'LAST-ERR\\n'); sys.exit(2)"
        proc = self.once("--", sys.executable, "-c", script)
        self.assertEqual(proc.returncode, 1)
        dead = self.store.get_job(job["id"])
        self.assertEqual(dead["state"], "dead")
        error = dead["last_error"]
        self.assertTrue(error.startswith("command exited with code 2: "))
        self.assertIn("LAST-ERR", error)
        self.assertNotIn("E" * 66000, error)
        self.assertLess(len(error), 65536 + 100)

    def test_missing_executable_is_reported_as_failed_job_not_a_crash(self):
        job = self.store.enqueue({}, queue="missing", max_attempts=1)
        missing = str(self.tmp / "no-such-command")
        proc = self.once("--", missing, "arg", queue="missing", name="w-missing")
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertEqual(proc.stdout, "")
        self.assertEqual(proc.stderr, "")
        self.assertNotIn("Traceback", proc.stderr)
        dead = self.store.get_job(job["id"])
        self.assertEqual(dead["state"], "dead")
        self.assertEqual(dead["attempts"], 1)
        self.assertEqual(dead["worker"], "w-missing")
        self.assertIn("cannot execute", dead["last_error"])
        self.assertIn(missing, dead["last_error"])
        self.assertIsNone(dead["result"])

    def test_missing_executable_requeues_when_attempts_remain(self):
        job = self.store.enqueue({}, queue="missing", max_attempts=3)
        missing = str(self.tmp / "no-such-command")
        proc = self.once("--", missing, queue="missing")
        self.assertEqual(proc.returncode, 1)
        current = self.store.get_job(job["id"])
        self.assertEqual(current["state"], "queued")
        self.assertEqual(current["attempts"], 1)
        self.assertIn("cannot execute", current["last_error"])


class WorkerHeartbeatTests(WorkerTestCase):
    def test_heartbeat_keeps_short_lease_alive_during_longer_command(self):
        job = self.store.enqueue({"slow": True}, queue="slow")
        script = "import time; time.sleep(1.4); print('finished after sleep')"
        process = self.start_worker(
            "--queue",
            "slow",
            "--name",
            "slow-worker",
            "--once",
            "--lease-seconds",
            "0.6",
            "--heartbeat",
            "0.15",
            "--",
            sys.executable,
            "-c",
            script,
        )
        self.assertTrue(
            wait_for(lambda: self.store.get_job(job["id"])["state"] == "leased", timeout=10)
        )
        # Wait past the original 0.6s lease. The command is still running; only a
        # successful heartbeat can keep another worker from leasing the job.
        time.sleep(0.85)
        self.assertIsNone(
            self.store.lease("slow", "intruder", 10),
            "lease expired because heartbeats did not extend it",
        )
        self.assertEqual(self.store.get_job(job["id"])["state"], "leased")
        stdout, stderr = process.communicate(timeout=20)
        self.assertEqual(process.returncode, 0, stdout + stderr)
        self.assertEqual(stdout, "")
        self.assertEqual(stderr, "")
        done = self.store.get_job(job["id"])
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["attempts"], 1)
        self.assertEqual(done["worker"], "slow-worker")
        self.assertEqual(done["result"]["result"]["stdout"], "finished after sleep\n")
        self.assertEqual(self.store.stats(queue="slow")["totals"]["leased"], 0)

    def test_default_heartbeat_allows_fractional_lease_longer_than_lease(self):
        job = self.store.enqueue({}, queue="slow")
        process = self.start_worker(
            "--queue",
            "slow",
            "--name",
            "default-hb",
            "--once",
            "--lease-seconds",
            "0.6",
            "--",
            sys.executable,
            "-c",
            "import time; time.sleep(0.95); print('ok')",
        )
        stdout, stderr = process.communicate(timeout=20)
        self.assertEqual(process.returncode, 0, stdout + stderr)
        done = self.store.get_job(job["id"])
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["attempts"], 1)
        self.assertEqual(done["result"]["result"]["stdout"], "ok\n")


class WorkerLoopAndErrorTests(WorkerTestCase):
    def test_continuous_worker_polls_and_processes_multiple_jobs(self):
        first = self.store.enqueue({"n": 1}, queue="stream")
        process = self.start_worker(
            "--queue",
            "stream",
            "--name",
            "streamer",
            "--poll-interval",
            "0.05",
            "--",
            sys.executable,
            "-c",
            "import json, sys; print(json.load(sys.stdin)['n'])",
        )
        self.assertTrue(
            wait_for(lambda: self.store.get_job(first["id"])["state"] == "done", timeout=10),
            self.store.get_job(first["id"]),
        )
        second = self.store.enqueue({"n": 2}, queue="stream")
        self.assertTrue(
            wait_for(lambda: self.store.get_job(second["id"])["state"] == "done", timeout=10),
            self.store.get_job(second["id"]),
        )
        self.assertEqual(self.store.get_job(second["id"])["result"]["result"]["stdout"], "2\n")
        self.assertIsNone(process.poll())
        process.send_signal(signal.SIGINT)
        stdout, stderr = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 0, stdout + stderr)
        self.assertEqual(stdout, "")
        self.assertEqual(stderr, "")
        self.assertEqual(self.store.get_job(first["id"])["worker"], "streamer")
        self.assertEqual(self.store.get_job(second["id"])["worker"], "streamer")

    def test_connection_refused_is_exit_two_with_one_line(self):
        proc = run_cli(
            "worker",
            "http://127.0.0.1:1",
            "--queue",
            "default",
            "--once",
            "--",
            sys.executable,
            "-c",
            "pass",
        )
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertEqual(proc.stdout, "")
        self.assertTrue(proc.stderr.startswith("jobgrid: cannot reach "), proc.stderr)
        self.assertEqual(len(proc.stderr.splitlines()), 1, proc.stderr)
        self.assertNotIn("Traceback", proc.stderr)

    def test_invalid_server_url_is_exit_two(self):
        for url in ("not-a-url", "ftp://127.0.0.1:1", "http://", "http://127.0.0.1:1/x?y=1"):
            with self.subTest(url=url):
                proc = run_cli(
                    "worker",
                    url,
                    "--queue",
                    "default",
                    "--once",
                    "--",
                    sys.executable,
                    "-c",
                    "pass",
                )
                self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
                self.assertEqual(proc.stdout, "")
                self.assertTrue(proc.stderr.startswith("jobgrid: "), proc.stderr)
                self.assertEqual(len(proc.stderr.splitlines()), 1, proc.stderr)

    def test_worker_usage_and_validation_errors(self):
        base = ["worker", self.server.url]
        cases = [
            (["--queue", "default"], "COMMAND"),
            (["--queue", "default", "--"], "COMMAND"),
            (["--queue", "default", "--once"], "COMMAND"),
            (["--once", "--", sys.executable, "-c", "pass"], "--queue"),
            (["--queue", "", "--once", "--", sys.executable, "-c", "pass"], "queue"),
            (
                ["--queue", "default", "--name", "", "--once", "--", sys.executable, "-c", "pass"],
                "worker",
            ),
            (
                [
                    "--queue",
                    "default",
                    "--lease-seconds",
                    "0",
                    "--once",
                    "--",
                    sys.executable,
                    "-c",
                    "pass",
                ],
                "positive",
            ),
            (
                [
                    "--queue",
                    "default",
                    "--lease-seconds",
                    "90000",
                    "--once",
                    "--",
                    sys.executable,
                    "-c",
                    "pass",
                ],
                "86400",
            ),
            (
                [
                    "--queue",
                    "default",
                    "--heartbeat",
                    "0",
                    "--once",
                    "--",
                    sys.executable,
                    "-c",
                    "pass",
                ],
                "positive",
            ),
            (
                [
                    "--queue",
                    "default",
                    "--poll-interval",
                    "0",
                    "--once",
                    "--",
                    sys.executable,
                    "-c",
                    "pass",
                ],
                "positive",
            ),
        ]
        for args, needle in cases:
            with self.subTest(args=args):
                proc = run_cli(*base, *args)
                self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
                self.assertEqual(proc.stdout, "")
                self.assertTrue(proc.stderr.startswith("jobgrid: "), proc.stderr)
                self.assertIn(needle.lower(), proc.stderr.lower())
                self.assertEqual(len(proc.stderr.splitlines()), 1, proc.stderr)
                self.assertNotIn("Traceback", proc.stderr)

    def test_worker_command_may_start_with_dash(self):
        # After --, argparse must not treat the command's own flags as worker options.
        job = self.store.enqueue({})
        script = "import sys; print(' '.join(sys.argv[1:]))"
        proc = self.once("--", sys.executable, "-c", script, "--version", "--json", "--queue")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        done = self.store.get_job(job["id"])
        self.assertEqual(done["result"]["result"]["stdout"], "--version --json --queue\n")

    def test_version_and_json_flags_after_subcommand_do_not_break_worker(self):
        job = self.store.enqueue({})
        proc = self.run_worker("--version")
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(proc.stdout, "jobgrid 0.1.0\n")
        self.assertEqual(proc.stderr, "")
        self.assertEqual(self.store.get_job(job["id"])["state"], "queued")
        proc = self.run_worker(
            "--json",
            "--queue",
            "default",
            "--once",
            "--",
            sys.executable,
            "-c",
            "print('json flag ok')",
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        done = self.store.get_job(job["id"])
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["result"]["result"]["stdout"], "json flag ok\n")


if __name__ == "__main__":
    unittest.main()
