# jobgrid

[![CI](https://github.com/davidpluharik-wq/jobgrid/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/davidpluharik-wq/jobgrid/actions/workflows/ci.yml)

Single-host SQLite-backed job queue with HTTP leasing, retries, heartbeats and a CLI worker.

## Purpose

`jobgrid` is a small, dependency-free job queue for one machine. Jobs live in a single SQLite
database file, an HTTP server hands them out with time-limited leases, and workers poll that
server, run a command for each leased job and report the outcome. It is meant for local
batch jobs, development setups, small services and teaching the mechanics of leased work
queues without installing a broker, message store or scheduler.

## How it works

Every job has the same 14 fields in storage, JSON and `jobgrid show`:

| Field | Meaning |
| --- | --- |
| `id` | Positive integer, assigned in insertion order. |
| `queue` | Queue name, 1–64 characters, no control characters. |
| `payload` | Any JSON value (an object, array, string, number, boolean or `null`). |
| `state` | `queued`, `leased`, `done` or `dead`. |
| `priority` | Signed 32-bit integer; larger values are leased first. Default `0`. |
| `attempts` | Number of leases handed out so far. Starts at `0`. |
| `max_attempts` | Lease limit at which the job becomes `dead`. Default `3`, minimum `1`. |
| `available_at` | Earliest time a `queued` job may be leased. |
| `created_at` | Enqueue time. |
| `updated_at` | Time of the last state or lease change. |
| `lease_until` | End of the current lease while `leased`, otherwise `null`. |
| `worker` | Worker that holds or last held the lease. |
| `result` | JSON value supplied on completion, otherwise `null`. |
| `last_error` | Text of the most recent failure, otherwise `null`. |

Timestamps in JSON and the CLI are UTC text with one-second precision, formatted
`YYYY-MM-DDTHH:MM:SSZ`. Inside SQLite, `jobgrid` also keeps microsecond columns
(`available_at_us`, `lease_until_us`) so sub-second delays and short leases expire precisely.
The database runs in WAL mode with a busy timeout so the CLI and server can read it at the
same time.

### State machine and lease rules

- **Enqueue** inserts a `queued` row with `attempts = 0`, `available_at = now +
  delay_seconds`, and no worker, lease, result or error.
- **Lease** picks the first job in the requested queue that is either `queued` with
  `available_at <= now`, or `leased` with `lease_until <= now` (an expired lease). Candidates
  are ordered by `priority` descending, then `created_at` ascending, then `id` ascending.
  If the chosen job's next attempt would exceed `max_attempts`, it is marked `dead` (keeping
  its previous `last_error`, or setting `max attempts exceeded`) and the selection continues.
  Otherwise the job becomes `leased`, `worker` is set, `attempts` increases by one and
  `lease_until = now + lease_seconds`. If no job qualifies, the lease request answers with no
  content.
- **Heartbeat** extends `lease_until` to `now + lease_seconds` for the current worker and
  unexpired lease only.
- **Complete** marks the job `done`, stores `result`, clears `lease_until` and keeps
  `worker` as a record of who ran it. Only the current worker with an unexpired lease may
  complete it.
- **Fail** records `error` in `last_error`. If `permanent` is true or the job has already used
  all `max_attempts` attempts, the job becomes `dead` and its lease is cleared. Otherwise it
  returns to `queued` with `available_at = now + retry_after`, its lease and `worker` cleared,
  and keeps its accumulated `attempts`.
- **Expired leases** are not swept by a background thread. The next lease request in that
  queue performs the takeover, exactly as if the job had been queued (with `attempts` already
  incremented). A worker that comes back after expiry can no longer heartbeat, complete or
  fail the job: those calls return `409` `conflict`.

The queue therefore provides **at-least-once** execution: a worker that crashes or loses its
lease can cause the same job to run again on another worker. Commands should be idempotent.

### Worker behaviour

`jobgrid worker` asks `POST /v1/leases` for jobs in one queue and processes one job at a
time. For each job it starts the command directly as an argument vector (`shell=False`, no
shell expansion) with:

- the payload serialized as compact JSON plus a newline on standard input;
- `JOBGRID_JOB_ID`, `JOBGRID_QUEUE`, `JOBGRID_ATTEMPT` and `JOBGRID_WORKER` added to the
  inherited environment;
- standard output and standard error captured into bounded 64 KiB tails.

A heartbeat thread extends the lease while the command runs. The default interval is
`lease_seconds / 3` (with a small floor, never more than half the lease); `--heartbeat`
overrides it. A 4xx answer (typically a lost lease) stops the heartbeat thread; network errors
are retried on the next tick.

- Exit code `0`: the worker sends `{"result": {"exit_code": 0, "stdout": "...", "stderr":
  "..."}}` to `/complete`.
- Non-zero exit code: the worker sends `/fail` with
  `command exited with code N` (plus `: <trimmed stderr>` when stderr is non-empty) and the
  default `retry_after` of `0`.
- A command that cannot be started (missing executable, permission error and so on) is
  reported as a job failure (`cannot execute '<name>': ...`) rather than crashing the worker.
- The worker keeps the command running even if it outlasts the lease, because the heartbeat
  keeps renewing it. Stopping the worker with Ctrl-C exits with code `0`.

With `--once`, the worker leases at most one job and exits: `0` when it completed a job or
found none (printing `no job available`), `1` when the job failed. Without `--once` it keeps
polling every `--poll-interval` seconds and only exits with `2` on a connection or protocol
error.

## HTTP API

The server speaks HTTP/1.x and exchanges JSON. All error responses have the shape:

```json
{"error": {"code": "not_found", "message": "job 99 not found"}}
```

Error codes are `invalid_json`, `invalid_request`, `not_found`, `method_not_allowed`,
`conflict`, `payload_too_large` and `internal_error`. Unknown paths return `404` JSON; a
known path called with the wrong method returns `405` JSON with an `Allow` header (checked
before job ids are parsed or looked up). Request logging is disabled.

| Method and path | Request | Success response |
| --- | --- | --- |
| `GET /health` | none | `200` `{"status": "ok", "version": "0.1.0"}` |
| `GET /v1/stats` | optional `?queue=NAME` | `200` `{"queues": {...}, "totals": {...}}` |
| `POST /v1/jobs` | JSON object, see below | `201` the new job |
| `GET /v1/jobs` | optional `?queue=&state=&limit=` | `200` `{"jobs": [...]}` in id order |
| `GET /v1/jobs/<id>` | none | `200` the job, or `404` |
| `POST /v1/leases` | `{"queue", "worker", "lease_seconds"}` | `200` `{"job": {...}}`, or `204` with an empty body |
| `POST /v1/jobs/<id>/heartbeat` | `{"worker", "lease_seconds"}` | `200` `{"job": {...}}` |
| `POST /v1/jobs/<id>/complete` | `{"worker", "result"}` (`result` optional) | `200` `{"job": {...}}` |
| `POST /v1/jobs/<id>/fail` | `{"worker", "error", "retry_after", "permanent"}` | `200` `{"job": {...}}` |

`POST /v1/jobs` accepts only these fields: `payload` (required, may be any JSON value
including `null`), `queue` (default `"default"`), `priority` (default `0`), `max_attempts`
(default `3`) and `delay_seconds` (default `0`). For example:

```json
{"queue": "reports", "payload": {"report": "daily"}, "priority": 2, "max_attempts": 3}
```

Unknown fields are rejected with `400`. The other bodies also reject unknown fields, and
`worker`/`error`/`queue`/`lease_seconds` must be present where listed. A job object always
contains all 14 fields. `result` may be omitted on completion (stored as `null`) and a
`fail` body may omit `retry_after` (`0`) and `permanent` (`false`).

`stats` returns every state count for each non-empty queue, sorted by queue name, plus a
`totals` object:

```json
{
  "queues": {"reports": {"queued": 1, "leased": 1, "done": 1, "dead": 0}},
  "totals": {"queued": 1, "leased": 1, "done": 1, "dead": 0}
}
```

Validation and limits:

- `queue`: 1–64 characters; `worker`: 1–128 characters; neither may contain control
  characters or be empty. `state` must be one of the four state names.
- `lease_seconds`: positive, at most `86400`; `delay_seconds` and `retry_after`:
  non-negative finite numbers.
- `priority`: signed 32-bit integer; `max_attempts`: integer from `1` to `2147483647`.
- `limit`: integer from `1` to `500`, default `50`; job ids are positive integers.
- `error`: non-empty string; `permanent`: boolean; `payload` and `result`: valid JSON
  (NaN and Infinity are rejected).
- Request bodies must be UTF-8 JSON objects sent with `Content-Length`. Bodies over 1 MiB
  (1,048,576 bytes) receive `413` `payload_too_large`; `Transfer-Encoding` is rejected.
- Ownership failures — job not leased, leased by another worker, or lease expired — return
  `409` `conflict`. A missing job returns `404` `not_found`. Invalid JSON syntax or a
  non-object body returns `400` (`invalid_json` or `invalid_request`). Unexpected storage
  problems return `500` `internal_error`.

`jobgrid serve DB --host 127.0.0.1 --port 8765` prints `listening on http://HOST:PORT` once
bound (`--port 0` chooses a free port) and shuts down cleanly on `SIGTERM` or `SIGINT`.

## CLI reference

Global options work before or after the subcommand: `--json` switches output to
pretty-printed JSON, and `--version` prints `jobgrid 0.1.0`. Usage errors, validation errors,
storage errors and network errors print a single `jobgrid: message` line to standard error.

| Command | Purpose |
| --- | --- |
| `jobgrid init DB` | Create the SQLite schema. Safe to run repeatedly. |
| `jobgrid enqueue DB PAYLOAD [--queue NAME] [--priority N] [--max-attempts N] [--delay SECONDS]` | Add a queued job from a JSON string and print its id. |
| `jobgrid list DB [--queue NAME] [--state STATE] [--limit N]` | List jobs in id order as an aligned table. |
| `jobgrid show DB ID` | Show every field of one job (`payload`/`result` as compact JSON). |
| `jobgrid stats DB [--queue NAME]` | Count jobs per queue and state. |
| `jobgrid serve DB [--host HOST] [--port PORT]` | Run the HTTP lease server (defaults: `127.0.0.1`, `8765`). |
| `jobgrid worker URL --queue NAME [--name NAME] [--lease-seconds S] [--once] [--heartbeat S] [--poll-interval S] -- COMMAND [ARG...]` | Lease jobs from `URL` and run `COMMAND` for each. |

### Exit codes

- `0`: success, including `serve` after a clean signal and a `--once` worker that either
  completed a job or found the queue empty.
- `1`: the requested job does not exist (`show`) or a `--once` worker's job failed.
- `2`: usage, validation, database or network error, or `serve` failing to bind/initialize.

`jobgrid show DB ID` prints the 14 fields one per line with aligned labels; missing values
appear as `-` and JSON strings such as `last_error` are quoted. `jobgrid list` escapes
newlines and carriage returns in table cells. Errors are always text on standard error, even
with `--json`.

The demo database in `examples/demo.db` contains all four states and can be inspected
without starting a server:

```console
$ jobgrid stats examples/demo.db
queue    queued  leased  done  dead
default       1       0     1     0
emails        0       0     0     1
reports       1       1     1     0
total         2       1     2     1
```

```console
$ jobgrid list examples/demo.db
id  queue    state   priority  attempts  worker    available_at          last_error
 1  default  done           0         1  worker-1  2026-01-12T09:00:00Z  -
 2  reports  queued         1         0  -         2026-01-12T09:01:00Z  -
 3  reports  done           2         2  worker-2  2026-01-12T09:02:31Z  command exited with code 1: upstream timeout
 4  emails   dead           0         3  worker-2  2026-01-12T09:03:30Z  command exited with code 1: smtp connection refused
 5  reports  leased         3         1  worker-2  2026-01-12T09:04:00Z  -
 6  default  queued         1         0  -         2026-01-12T10:05:00Z  -
```

```console
$ jobgrid show examples/demo.db 4
id:           4
queue:        emails
payload:      {"to":"ops@example.test","template":"digest"}
state:        dead
priority:     0
attempts:     3
max_attempts: 3
available_at: 2026-01-12T09:03:30Z
created_at:   2026-01-12T09:03:00Z
updated_at:   2026-01-12T09:03:50Z
lease_until:  -
worker:       worker-2
result:       -
last_error:   "command exited with code 1: smtp connection refused"
```

```console
$ jobgrid --json list examples/demo.db --queue reports
{
  "jobs": [
    {
      "id": 2,
      "queue": "reports",
      "payload": {
        "report": "daily",
        "format": "csv"
      },
      "state": "queued",
      "priority": 1,
      "attempts": 0,
      "max_attempts": 3,
      "available_at": "2026-01-12T09:01:00Z",
      "created_at": "2026-01-12T09:01:00Z",
      "updated_at": "2026-01-12T09:01:00Z",
      "lease_until": null,
      "worker": null,
      "result": null,
      "last_error": null
    },
    {
      "id": 3,
      "queue": "reports",
      "payload": {
        "report": "weekly",
        "format": "json"
      },
      "state": "done",
      "priority": 2,
      "attempts": 2,
      "max_attempts": 3,
      "available_at": "2026-01-12T09:02:31Z",
      "created_at": "2026-01-12T09:02:00Z",
      "updated_at": "2026-01-12T09:02:41Z",
      "lease_until": null,
      "worker": "worker-2",
      "result": {
        "result": {
          "exit_code": 0,
          "stdout": "wrote weekly.json\n",
          "stderr": ""
        }
      },
      "last_error": "command exited with code 1: upstream timeout"
    },
    {
      "id": 5,
      "queue": "reports",
      "payload": {
        "report": "monthly",
        "format": "pdf"
      },
      "state": "leased",
      "priority": 3,
      "attempts": 1,
      "max_attempts": 3,
      "available_at": "2026-01-12T09:04:00Z",
      "created_at": "2026-01-12T09:04:00Z",
      "updated_at": "2026-01-12T09:04:05Z",
      "lease_until": "2026-01-12T09:14:05Z",
      "worker": "worker-2",
      "result": null,
      "last_error": null
    }
  ]
}
```

## Quick start

Requires Python 3.9 or newer; there are no runtime dependencies. Install in editable mode
from the repository root:

```bash
python -m pip install -e .
```

Create a database, enqueue work, inspect it and start the server:

```bash
jobgrid init jobs.db
jobgrid enqueue jobs.db '{"task": "resize", "width": 800}' --queue default
jobgrid list jobs.db
jobgrid stats jobs.db
jobgrid serve jobs.db --host 127.0.0.1 --port 8765
```

In another terminal, run one job with the worker and then inspect the result:

```bash
jobgrid worker http://127.0.0.1:8765 --queue default --once -- \
  python3 -c 'import json, sys; data = json.load(sys.stdin); print(data["task"])'
jobgrid show jobs.db 1
```

A JSON payload can also be enqueued over HTTP:

```bash
curl -sS -X POST http://127.0.0.1:8765/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"queue": "reports", "payload": {"report": "daily"}, "priority": 1}'
```

Run multiple workers with different `--name` values to process queues in parallel, and keep
commands idempotent because delivery is at-least-once.

## Security note

`jobgrid` is designed for a **trusted single host** and has no authentication or
authorisation, no TLS and no request rate limiting. Anyone who can reach the server port can
enqueue jobs, read every payload and result, lease jobs, and complete or fail them; the
server binds to `127.0.0.1` by default, and you should keep it on loopback or a trusted
network. If remote access is required, put it behind an authenticated TLS reverse proxy.

The database file stores payloads, results and errors in plain text, so protect it with
normal file permissions. The worker executes the configured command vector directly without
a shell, but it is not a sandbox: commands run with the worker user's full privileges and
inherit its environment, and untrusted payloads must not be interpolated into commands or
arguments. Request bodies are limited to 1 MiB and stored command output tails are limited
to 64 KiB, but neither is a defence against a hostile local user. Do not expose the server
to untrusted clients.

## Development

The project uses only the Python standard library at runtime and supports Python 3.9+.
From the repository root, with a suitable Python interpreter:

```bash
python -m unittest discover -s tests -t . -v
python tools/make_demo.py --check
python scripts/check_readme.py
ruff check . && ruff format --check .
```

The test suite covers storage rules, the HTTP API, the worker and CLI in-process and via
real subprocesses, Python 3.9 syntax compatibility, demo database reproducibility, README
console drift and packaging metadata. The CI workflow runs the unit tests on Ubuntu 24.04
across Python 3.9, 3.11, 3.13 and 3.14, then checks the demo database and README output on
Python 3.12 and runs Ruff on Python 3.12. `tools/make_demo.py` rebuilds
`examples/demo.db` deterministically with a fixed clock; `--check` compares its logical
contents instead of raw SQLite bytes. `scripts/check_readme.py` reruns the four documented
commands above and fails if the README drifts.

## Limitations

- **Single host only.** All state is in one SQLite file on local disk with one server
  process; sharing the database across machines over a network filesystem is not supported.
- **At-least-once delivery.** A crashed, stalled or partitioned worker can lose its lease and
  have the job run again; there is no exactly-once or transactional side-effect guarantee.
- **No authentication, TLS or encryption.** Use loopback or a trusted network and protect the
  database file yourself.
- **Server wall clock.** Lease expiry, scheduling and timestamps come from the single
  server/host clock; clock jumps or unsynchronised hosts can change retry timing.
- **No cancellation or preemption.** Jobs cannot be cancelled, stopped while running, or
  kicked off a worker; there is no maximum run time or command timeout, only lease expiry.
- **No recurring schedules.** Scheduling is limited to `delay_seconds` on enqueue and
  `retry_after` on failure; there is no cron syntax, periodic job definition or priority
  ageing (low-priority jobs can starve).
- **One job per worker.** Each worker process runs one job at a time and never uses a shell;
  concurrency comes from starting more workers. Commands must be executable argument vectors.
- **Bounded output capture.** Standard output and error tails are truncated to 64 KiB in the
  stored result, and the whole stream is still drained to avoid blocking the child.
- **No dead-letter redrive tooling.** Dead jobs can be inspected and re-enqueued manually,
  but there is no bulk replay or administrative API.
- **Local process semantics.** The worker cannot enforce memory, CPU or filesystem limits and
  passes its environment to commands; run it as an unprivileged user when possible.

## License

MIT. See [LICENSE](LICENSE).
