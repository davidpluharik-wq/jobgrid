"""Command-line interface for jobgrid."""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from typing import Any, Dict, List, NoReturn, Optional, Sequence

from . import __version__
from .errors import JobGridError, JobNotFound, ValidationError
from .server import create_server, serve_server
from .store import (
    DEFAULT_LIMIT,
    JOB_FIELDS,
    SCHEMA_VERSION,
    QueueStore,
    init_db,
    parse_job_id,
    validate_queue,
    validate_worker,
)
from .worker import (
    DEFAULT_LEASE_SECONDS,
    DEFAULT_POLL_INTERVAL,
    JobGridClient,
    Worker,
    run_worker,
)

DESCRIPTION = "Single-host SQLite-backed job queue with HTTP leasing and a CLI worker."


class _ArgumentParser(argparse.ArgumentParser):
    """ArgumentParser whose errors follow the ``jobgrid: message`` contract."""

    def error(self, message: str) -> NoReturn:
        self.exit(2, "jobgrid: {}\n".format(message))


def _positive_number(value: str) -> float:
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("expected a positive number") from None
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("expected a positive number")
    return number


def _nonnegative_number(value: str) -> float:
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("expected a non-negative number") from None
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("expected a non-negative number")
    return number


def _port(value: str) -> int:
    try:
        port = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("port must be an integer") from None
    if not 0 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be in 0..65535")
    return port


def build_parser() -> argparse.ArgumentParser:
    parser = _ArgumentParser(prog="jobgrid", description=DESCRIPTION)
    parser.add_argument("--version", action="version", version="jobgrid {}".format(__version__))
    parser.add_argument("--json", action="store_true", help="print JSON instead of text")
    subparsers = parser.add_subparsers(dest="command", metavar="COMMAND", required=True)

    init_parser = subparsers.add_parser(
        "init", help="create the SQLite schema (safe to run repeatedly)"
    )
    init_parser.add_argument("db", help="database file")

    enqueue_parser = subparsers.add_parser("enqueue", help="add a job to a queue")
    enqueue_parser.add_argument("db", help="database file")
    enqueue_parser.add_argument("payload", help="job payload as a JSON string")
    enqueue_parser.add_argument("--queue", default="default", help="queue name (default: default)")
    enqueue_parser.add_argument("--priority", type=int, default=0, help="larger runs first")
    enqueue_parser.add_argument(
        "--max-attempts", type=int, default=3, help="lease attempts before the job is dead"
    )
    enqueue_parser.add_argument(
        "--delay", type=_nonnegative_number, default=0.0, help="delay before the job is eligible"
    )

    list_parser = subparsers.add_parser("list", help="list jobs in id order")
    list_parser.add_argument("db", help="database file")
    list_parser.add_argument("--queue", help="only jobs in this queue")
    list_parser.add_argument("--state", help="only jobs in this state")
    list_parser.add_argument(
        "--limit", type=int, default=DEFAULT_LIMIT, help="maximum rows (default 50, max 500)"
    )

    show_parser = subparsers.add_parser("show", help="show every field of one job")
    show_parser.add_argument("db", help="database file")
    show_parser.add_argument("id", help="job id")

    stats_parser = subparsers.add_parser("stats", help="count jobs per queue and state")
    stats_parser.add_argument("db", help="database file")
    stats_parser.add_argument("--queue", help="only count this queue")

    serve_parser = subparsers.add_parser("serve", help="run the HTTP lease server")
    serve_parser.add_argument("db", help="database file")
    serve_parser.add_argument(
        "--host", default="127.0.0.1", help="listen address (default 127.0.0.1)"
    )
    serve_parser.add_argument(
        "--port", type=_port, default=8765, help="listen port; 0 picks a free port (default 8765)"
    )

    worker_parser = subparsers.add_parser(
        "worker",
        help="poll leases and run a command per job",
        usage="jobgrid worker URL --queue NAME [options] -- COMMAND [ARG...]",
    )
    worker_parser.add_argument("url", help="server base URL such as http://127.0.0.1:8765")
    worker_parser.add_argument("--queue", required=True, help="queue name to lease from")
    worker_parser.add_argument("--name", help="worker name (default: worker-<pid>)")
    worker_parser.add_argument(
        "--lease-seconds",
        type=_positive_number,
        default=DEFAULT_LEASE_SECONDS,
        help="lease duration requested for each job (default 30)",
    )
    worker_parser.add_argument(
        "--once", action="store_true", help="lease and process at most one job, then exit"
    )
    worker_parser.add_argument(
        "--heartbeat",
        type=_positive_number,
        default=None,
        help="heartbeat interval in seconds (default: lease_seconds/3)",
    )
    worker_parser.add_argument(
        "--poll-interval",
        type=_positive_number,
        default=DEFAULT_POLL_INTERVAL,
        help="seconds between empty lease attempts without --once (default 1.0)",
    )
    return parser


def _extract_global(argv: List[str]) -> List[str]:
    flags: List[str] = []
    rest: List[str] = []
    for index, token in enumerate(argv):
        if token == "--":
            rest.extend(argv[index:])
            break
        if token == "--json":
            flags.append(token)
        else:
            rest.append(token)
    return flags + rest


def _emit_json(payload: Any) -> None:
    print(json.dumps(payload, indent=2, ensure_ascii=False))


def _format_cell(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, str):
        return value.replace("\n", "\\n").replace("\r", "\\r")
    return str(value)


def render_table(
    headers: Sequence[str], rows: Sequence[Sequence[Any]], numeric: Sequence[int] = ()
):
    widths = [len(header) for header in headers]
    cells = [[_format_cell(value) for value in row] for row in rows]
    for row in cells:
        for index, value in enumerate(row):
            widths[index] = max(widths[index], len(value))

    def line(values: Sequence[str]) -> str:
        parts = []
        for index, value in enumerate(values):
            if index in numeric:
                parts.append(value.rjust(widths[index]))
            else:
                parts.append(value.ljust(widths[index]))
        return "  ".join(parts).rstrip()

    output = [line(list(headers))]
    for row in cells:
        output.append(line(row))
    return "\n".join(output) + "\n"


def render_jobs(jobs: Sequence[Dict[str, Any]]) -> str:
    headers = [
        "id",
        "queue",
        "state",
        "priority",
        "attempts",
        "worker",
        "available_at",
        "last_error",
    ]
    rows = [
        [
            job["id"],
            job["queue"],
            job["state"],
            job["priority"],
            job["attempts"],
            job["worker"],
            job["available_at"],
            job["last_error"],
        ]
        for job in jobs
    ]
    return render_table(headers, rows, numeric=(0, 3, 4))


def render_job(job: Dict[str, Any]) -> str:
    width = max(len(field) for field in JOB_FIELDS) + 2
    output = []
    for field in JOB_FIELDS:
        value = job[field]
        if field in ("payload", "result"):
            text = (
                "-"
                if value is None
                else json.dumps(value, ensure_ascii=False, separators=(",", ":"))
            )
        elif field == "last_error":
            text = "-" if value is None else json.dumps(value, ensure_ascii=False)
        elif value is None:
            text = "-"
        else:
            text = str(value)
        output.append("{}{}".format((field + ":").ljust(width), text))
    return "\n".join(output) + "\n"


def render_stats(stats: Dict[str, Any]) -> str:
    headers = ["queue", "queued", "leased", "done", "dead"]
    rows = []
    for name, counts in stats["queues"].items():
        rows.append([name, counts["queued"], counts["leased"], counts["done"], counts["dead"]])
    totals = stats["totals"]
    rows.append(["total", totals["queued"], totals["leased"], totals["done"], totals["dead"]])
    return render_table(headers, rows, numeric=(1, 2, 3, 4))


def _cmd_init(args: argparse.Namespace) -> int:
    init_db(args.db)
    if args.json:
        _emit_json({"database": args.db, "schema_version": SCHEMA_VERSION, "initialized": True})
    else:
        print("initialized {}".format(args.db))
    return 0


def _cmd_enqueue(args: argparse.Namespace) -> int:
    try:
        payload = json.loads(args.payload)
    except ValueError as exc:
        raise ValidationError("invalid payload JSON: {}".format(exc)) from None
    store = QueueStore(args.db)
    job = store.enqueue(
        payload,
        queue=args.queue,
        priority=args.priority,
        max_attempts=args.max_attempts,
        delay_seconds=args.delay,
    )
    if args.json:
        _emit_json(job)
    else:
        print(job["id"])
    return 0


def _cmd_list(args: argparse.Namespace) -> int:
    store = QueueStore(args.db)
    jobs = store.list_jobs(queue=args.queue, state=args.state, limit=args.limit)
    if args.json:
        _emit_json({"jobs": jobs})
    else:
        sys.stdout.write(render_jobs(jobs))
    return 0


def _cmd_show(args: argparse.Namespace) -> int:
    identifier = parse_job_id(args.id)
    store = QueueStore(args.db)
    job = store.get_job(identifier)
    if job is None:
        raise JobNotFound(identifier)
    if args.json:
        _emit_json(job)
    else:
        sys.stdout.write(render_job(job))
    return 0


def _cmd_stats(args: argparse.Namespace) -> int:
    store = QueueStore(args.db)
    stats = store.stats(queue=args.queue)
    if args.json:
        _emit_json(stats)
    else:
        sys.stdout.write(render_stats(stats))
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    server = create_server(args.db, host=args.host, port=args.port)
    serve_server(
        server,
        host=args.host,
        on_ready=lambda url: print("listening on {}".format(url), flush=True),
    )
    return 0


def _cmd_worker(args: argparse.Namespace) -> int:
    try:
        client = JobGridClient(args.url)
    except ValueError as exc:
        raise ValidationError(str(exc)) from None
    queue = validate_queue(args.queue)
    name = validate_worker(args.name if args.name is not None else "worker-{}".format(os.getpid()))
    try:
        worker = Worker(
            client,
            queue=queue,
            name=name,
            command=args.command_argv,
            lease_seconds=args.lease_seconds,
            heartbeat_interval=args.heartbeat,
            poll_interval=args.poll_interval,
        )
    except ValueError as exc:
        raise ValidationError(str(exc)) from None
    return run_worker(worker, once=args.once)


def _split_worker(parser: argparse.ArgumentParser, tokens: List[str]) -> argparse.Namespace:
    if "--" in tokens:
        index = tokens.index("--")
        head = tokens[:index]
        command = tokens[index + 1 :]
        if not command:
            parser.error("worker requires a command after --")
        args = parser.parse_args(head)
        args.command_argv = command
        return args
    if any(token in ("-h", "--help") for token in tokens):
        return parser.parse_args(tokens)
    parser.error("worker requires -- COMMAND [ARG...]")
    raise AssertionError("unreachable")


def main(argv: Optional[List[str]] = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    before_delimiter = raw[: raw.index("--")] if "--" in raw else raw
    if "--version" in before_delimiter:
        print("jobgrid {}".format(__version__))
        return 0
    extracted = _extract_global(raw)
    parser = build_parser()
    sub_index = next((i for i, token in enumerate(extracted) if token != "--json"), None)
    if sub_index is not None and extracted[sub_index] == "worker":
        args = _split_worker(parser, extracted[sub_index:])
        args.json = True if extracted[:sub_index].count("--json") else False
    else:
        args = parser.parse_args(extracted)
        if args.command is None:
            parser.error("the following arguments are required: COMMAND")
    try:
        if args.command == "init":
            return _cmd_init(args)
        if args.command == "enqueue":
            return _cmd_enqueue(args)
        if args.command == "list":
            return _cmd_list(args)
        if args.command == "show":
            return _cmd_show(args)
        if args.command == "stats":
            return _cmd_stats(args)
        if args.command == "serve":
            return _cmd_serve(args)
        if args.command == "worker":
            return _cmd_worker(args)
    except JobNotFound as exc:
        print("jobgrid: {}".format(exc), file=sys.stderr)
        return 1
    except JobGridError as exc:
        print("jobgrid: {}".format(exc), file=sys.stderr)
        return 2
    except OSError as exc:
        detail = exc.strerror or str(exc)
        print("jobgrid: {}".format(detail), file=sys.stderr)
        return 2
    parser.error("unknown command")
    return 2


if __name__ == "__main__":
    sys.exit(main())
