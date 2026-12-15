"""Demo database, README examples and packaging documentation stay in sync."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from jobgrid import __version__
from tests.support import ROOT
from tools.make_demo import logical_snapshot

EXAMPLES = ROOT / "examples"
DEMO = EXAMPLES / "demo.db"

EXPECTED_FILES = ["demo.db"]
EXPECTED_UNIT_TESTS = 189

MIT_TEXT = (
    "MIT License\n"
    "\n"
    "Copyright (c) 2026 David Pluhařík\n"
    "\n"
    "Permission is hereby granted, free of charge, to any person obtaining a copy\n"
    'of this software and associated documentation files (the "Software"), to deal\n'
    "in the Software without restriction, including without limitation the rights\n"
    "to use, copy, modify, merge, publish, distribute, sublicense, and/or sell\n"
    "copies of the Software, and to permit persons to whom the Software is\n"
    "furnished to do so, subject to the following conditions:\n"
    "\n"
    "The above copyright notice and this permission notice shall be included in all\n"
    "copies or substantial portions of the Software.\n"
    "\n"
    'THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR\n'
    "IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,\n"
    "FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE\n"
    "AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER\n"
    "LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,\n"
    "OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE\n"
    "SOFTWARE.\n"
)


class DemoFileTests(unittest.TestCase):
    def run_tool(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, *args],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            check=False,
        )

    def test_make_demo_check_passes(self):
        proc = self.run_tool("tools/make_demo.py", "--check")
        self.assertEqual(proc.returncode, 0, proc.stderr or proc.stdout)
        self.assertEqual(proc.stdout, "{} is up to date (1 files)\n".format(EXAMPLES))
        self.assertEqual(proc.stderr, "")

    def test_expected_demo_files_exist(self):
        files = sorted(path.name for path in EXAMPLES.iterdir())
        self.assertEqual(files, EXPECTED_FILES)
        for name in EXPECTED_FILES:
            self.assertTrue((EXAMPLES / name).is_file())

    def test_examples_are_small_and_synthetic(self):
        self.assertGreater(DEMO.stat().st_size, 0)
        self.assertLess(DEMO.stat().st_size, 100_000)
        self.assertEqual(list(EXAMPLES.glob("demo.db-*")), [])

    def test_demo_database_shape(self):
        snapshot = logical_snapshot(DEMO)
        self.assertEqual(snapshot["schema_version"], "1")
        self.assertEqual(snapshot["user_version"], 1)
        self.assertEqual(snapshot["jobs_sequence"], 6)
        jobs = snapshot["jobs"]
        self.assertEqual([job["id"] for job in jobs], [1, 2, 3, 4, 5, 6])
        self.assertEqual(
            [
                (
                    job["queue"],
                    job["state"],
                    job["priority"],
                    job["attempts"],
                    job["max_attempts"],
                    job["worker"],
                    job["available_at"],
                    job["lease_until"],
                    job["last_error"],
                )
                for job in jobs
            ],
            [
                (
                    "default",
                    "done",
                    0,
                    1,
                    3,
                    "worker-1",
                    "2026-01-12T09:00:00Z",
                    None,
                    None,
                ),
                (
                    "reports",
                    "queued",
                    1,
                    0,
                    3,
                    None,
                    "2026-01-12T09:01:00Z",
                    None,
                    None,
                ),
                (
                    "reports",
                    "done",
                    2,
                    2,
                    3,
                    "worker-2",
                    "2026-01-12T09:02:31Z",
                    None,
                    "command exited with code 1: upstream timeout",
                ),
                (
                    "emails",
                    "dead",
                    0,
                    3,
                    3,
                    "worker-2",
                    "2026-01-12T09:03:30Z",
                    None,
                    "command exited with code 1: smtp connection refused",
                ),
                (
                    "reports",
                    "leased",
                    3,
                    1,
                    3,
                    "worker-2",
                    "2026-01-12T09:04:00Z",
                    "2026-01-12T09:14:05Z",
                    None,
                ),
                (
                    "default",
                    "queued",
                    1,
                    0,
                    3,
                    None,
                    "2026-01-12T10:05:00Z",
                    None,
                    None,
                ),
            ],
        )
        self.assertEqual(
            [job["payload"] for job in jobs],
            [
                {"task": "resize", "width": 800},
                {"report": "daily", "format": "csv"},
                {"report": "weekly", "format": "json"},
                {"to": "ops@example.test", "template": "digest"},
                {"report": "monthly", "format": "pdf"},
                {"task": "cleanup", "older_than_days": 30},
            ],
        )
        self.assertEqual(
            [(job["created_at"], job["updated_at"]) for job in jobs],
            [
                ("2026-01-12T09:00:00Z", "2026-01-12T09:00:12Z"),
                ("2026-01-12T09:01:00Z", "2026-01-12T09:01:00Z"),
                ("2026-01-12T09:02:00Z", "2026-01-12T09:02:41Z"),
                ("2026-01-12T09:03:00Z", "2026-01-12T09:03:50Z"),
                ("2026-01-12T09:04:00Z", "2026-01-12T09:04:05Z"),
                ("2026-01-12T09:05:00Z", "2026-01-12T09:05:00Z"),
            ],
        )
        self.assertEqual(
            jobs[0]["result"],
            {"result": {"exit_code": 0, "stdout": "resized 42 images\n", "stderr": ""}},
        )
        self.assertEqual(
            jobs[2]["result"],
            {"result": {"exit_code": 0, "stdout": "wrote weekly.json\n", "stderr": ""}},
        )
        for index in (1, 3, 4, 5):
            self.assertIsNone(jobs[index]["result"], index)

    def test_example_database_matches_fresh_generator_run(self):
        with tempfile.TemporaryDirectory(prefix="jobgrid-demo-test-") as tmp:
            proc = self.run_tool("tools/make_demo.py", "--out", tmp)
            self.assertEqual(proc.returncode, 0, proc.stderr or proc.stdout)
            self.assertIn("wrote", proc.stdout)
            generated_dir = Path(tmp)
            names = sorted(path.name for path in generated_dir.iterdir())
            self.assertEqual(names, EXPECTED_FILES)
            generated = logical_snapshot(generated_dir / "demo.db")
        self.assertEqual(generated, logical_snapshot(DEMO))


class DocumentationTests(unittest.TestCase):
    def run_tool(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, *args],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            check=False,
        )

    def test_check_readme_script_matches_current_output(self):
        proc = self.run_tool("scripts/check_readme.py")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertEqual(proc.stdout, "4 of 4 documented command blocks match real output\n")

    def test_readme_documents_commands_sections_and_codes(self):
        text = (ROOT / "README.md").read_text(encoding="utf-8")
        for phrase in (
            "# jobgrid",
            "## Purpose",
            "## How it works",
            "## HTTP API",
            "## CLI reference",
            "## Quick start",
            "## Security note",
            "## Development",
            "## Limitations",
            "## License",
            "jobgrid init",
            "jobgrid enqueue",
            "jobgrid list",
            "jobgrid show",
            "jobgrid stats",
            "jobgrid serve",
            "jobgrid worker",
            "--queue",
            "--once",
            "--lease-seconds",
            "--heartbeat",
            "--poll-interval",
            "--json",
            "--version",
            "Exit codes",
            "at-least-once",
            "0.1.0",
            "Python 3.9",
            "MIT",
        ):
            self.assertIn(phrase, text, phrase)
        self.assertNotIn("@@", text)
        self.assertNotIn("TODO", text)

    def test_readme_documents_http_endpoints_errors_and_limits(self):
        text = (ROOT / "README.md").read_text(encoding="utf-8")
        for phrase in (
            "GET /health",
            "GET /v1/stats",
            "POST /v1/jobs",
            "GET /v1/jobs",
            "GET /v1/jobs/<id>",
            "POST /v1/leases",
            "heartbeat",
            "complete",
            "fail",
            "invalid_json",
            "invalid_request",
            "not_found",
            "method_not_allowed",
            "conflict",
            "payload_too_large",
            "internal_error",
            "Allow",
            "400",
            "404",
            "405",
            "409",
            "413",
            "500",
            "1 MiB",
            "204",
            "201",
        ):
            self.assertIn(phrase, text, phrase)

    def test_readme_console_blocks_are_only_the_checked_ones(self):
        text = (ROOT / "README.md").read_text(encoding="utf-8")
        blocks = text.split("```console\n")[1:]
        self.assertEqual(len(blocks), 4)
        commands = [block.splitlines()[0] for block in blocks]
        self.assertEqual(
            commands,
            [
                "$ jobgrid stats examples/demo.db",
                "$ jobgrid list examples/demo.db",
                "$ jobgrid show examples/demo.db 4",
                "$ jobgrid --json list examples/demo.db --queue reports",
            ],
        )

    def test_readme_shows_ci_badge(self):
        text = (ROOT / "README.md").read_text(encoding="utf-8")
        badge = (
            "[![CI](https://github.com/davidpluharik-wq/jobgrid/actions/workflows/ci.yml/"
            "badge.svg?branch=main)]"
            "(https://github.com/davidpluharik-wq/jobgrid/actions/workflows/ci.yml)"
        )
        lines = text.splitlines()
        self.assertEqual(lines[0], "# jobgrid")
        self.assertEqual(lines[2], badge)

    def test_changelog_is_current(self):
        text = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
        self.assertTrue(text.startswith("# Changelog\n\n## 0.1.0\n\nFirst release.\n"))
        for phrase in (
            "queued",
            "leased",
            "done",
            "dead",
            "POST /v1/leases",
            "heartbeat",
            "jobgrid enqueue",
            "jobgrid worker",
            "tools/make_demo.py --check",
            "scripts/check_readme.py",
        ):
            self.assertIn(phrase, text, phrase)
        self.assertEqual(
            text.rstrip("\n").splitlines()[-1],
            "- {} unit tests; MIT licensed.".format(EXPECTED_UNIT_TESTS),
        )

    def test_ci_workflow_shape(self):
        text = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
        for phrase in (
            'python-version: ["3.9", "3.11", "3.13", "3.14"]',
            "actions/checkout@v7",
            "actions/setup-python@v7",
            "python -m pip install -e .",
            "python -m unittest discover -s tests -t . -v",
            "jobgrid --version",
            "jobgrid init jobs.db",
            "jobgrid enqueue jobs.db",
            "jobgrid list jobs.db",
            "jobgrid stats jobs.db",
            "jobgrid show jobs.db 1",
            "jobgrid show jobs.db 999",
            "test $? -eq 1",
            'python-version: "3.12"',
            "python tools/make_demo.py --check",
            "python scripts/check_readme.py",
            "ruff==0.17.7",
            "ruff check .",
            "ruff format --check .",
        ):
            self.assertIn(phrase, text, phrase)


class PackagingTests(unittest.TestCase):
    def pyproject(self) -> str:
        return (ROOT / "pyproject.toml").read_text(encoding="utf-8")

    def test_readme_is_shipped_as_project_readme(self):
        pyproject = self.pyproject()
        self.assertIn('readme = "README.md"', pyproject)
        self.assertIn('jobgrid = "jobgrid.cli:main"', pyproject)
        self.assertIn('license-files = ["LICENSE"]', pyproject)
        manifest = (ROOT / "MANIFEST.in").read_text(encoding="utf-8")
        self.assertIn("recursive-include examples *", manifest)

    def test_pyproject_metadata(self):
        pyproject = self.pyproject()
        for phrase in (
            'name = "jobgrid"',
            'version = "0.1.0"',
            'description = "Single-host SQLite-backed job queue with HTTP leasing, retries, heartbeats and a CLI worker."',
            'requires-python = ">=3.9"',
            'license = "MIT"',
            'authors = [{ name = "David Pluhařík" }]',
            'Homepage = "https://github.com/davidpluharik-wq/jobgrid"',
            'packages = ["jobgrid"]',
            "line-length = 100",
            'target-version = "py39"',
            'select = ["E", "F", "I", "B"]',
            'ignore = ["E501"]',
            'known-first-party = ["jobgrid"]',
            'jobgrid = ["py.typed"]',
        ):
            self.assertIn(phrase, pyproject, phrase)
        self.assertEqual(__version__, "0.1.0")

    def test_license_is_exact_mit_text(self):
        text = (ROOT / "LICENSE").read_text(encoding="utf-8")
        self.assertEqual(text, MIT_TEXT)
        self.assertIn("Copyright (c) 2026 David Pluhařík", text)

    def test_manifest_includes_project_directories(self):
        manifest = (ROOT / "MANIFEST.in").read_text(encoding="utf-8")
        for line in (
            "include LICENSE",
            "include README.md",
            "include CHANGELOG.md",
            "recursive-include examples *",
            "recursive-include tests *.py",
            "recursive-include scripts *.py",
            "recursive-include tools *.py",
        ):
            self.assertIn(line, manifest)

    def test_package_layout_files_exist(self):
        for relative in (
            "jobgrid/__init__.py",
            "jobgrid/__main__.py",
            "jobgrid/py.typed",
            "jobgrid/errors.py",
            "jobgrid/store.py",
            "jobgrid/server.py",
            "jobgrid/worker.py",
            "jobgrid/cli.py",
            "tests/__init__.py",
            ".gitignore",
            "LICENSE",
            "MANIFEST.in",
            "README.md",
            "CHANGELOG.md",
            "publish.sh",
            "scripts/check_readme.py",
            "tools/make_demo.py",
            "examples/demo.db",
            ".github/workflows/ci.yml",
        ):
            with self.subTest(path=relative):
                self.assertTrue((ROOT / relative).is_file(), relative)
        self.assertEqual((ROOT / "jobgrid" / "py.typed").read_bytes(), b"")

    def test_publish_script_is_executable_and_targets_repository(self):
        script = ROOT / "publish.sh"
        self.assertTrue(script.stat().st_mode & 0o111)
        text = script.read_text(encoding="utf-8")
        self.assertIn('REPO="davidpluharik-wq/jobgrid"', text)
        self.assertIn('TAG="v0.1.0"', text)
        self.assertIn("v0.1.0", text)
        self.assertIn(
            'DESCRIPTION="Single-host SQLite-backed job queue with HTTP leasing, retries, heartbeats and a CLI worker."',
            text,
        )
        self.assertIn(
            """TOPICS='{"names":["job-queue","sqlite","distributed","http-api","worker","scheduling","cli","queue"]}'""",
            text,
        )
        self.assertIn('--title "jobgrid 0.1.0"', text)
        self.assertIn(
            "[![CI](https://github.com/davidpluharik-wq/jobgrid/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/davidpluharik-wq/jobgrid/actions/workflows/ci.yml)",
            text,
        )

    def test_publish_script_release_notes(self):
        text = (ROOT / "publish.sh").read_text(encoding="utf-8")
        notes = text.split("<<'NOTES'\n", 1)[1].split("\nNOTES", 1)[0]
        self.assertTrue(notes.startswith("First release."))
        self.assertIn("{} unit tests, MIT licensed.".format(EXPECTED_UNIT_TESTS), notes)
        self.assertIn("Python 3.9+", notes)
        self.assertIn("zero runtime dependencies", notes)
        self.assertIn("POST /v1/leases", notes)
        self.assertIn("heartbeat", notes)
        self.assertIn("at-least-once", notes.lower())
        self.assertIn("authentication", notes)
        self.assertIn("tools/make_demo.py --check", notes)
        self.assertIn("scripts/check_readme.py", notes)

    def test_suite_size_matches_release_notes(self):
        loader = unittest.defaultTestLoader
        suite = loader.discover(start_dir=str(ROOT / "tests"), top_level_dir=str(ROOT))
        self.assertEqual(suite.countTestCases(), EXPECTED_UNIT_TESTS)


if __name__ == "__main__":
    unittest.main()
