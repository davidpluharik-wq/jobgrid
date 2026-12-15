# Changelog

## 0.1.0

First release.

- SQLite-backed job store with `queued`, `leased`, `done` and `dead` states, priorities,
  delays, retry limits and lease expiry with attempt counting.
- HTTP lease server (`GET /health`, `GET /v1/stats`, `POST /v1/jobs`, `GET /v1/jobs`,
  `GET /v1/jobs/<id>`, `POST /v1/leases`, heartbeat/complete/fail endpoints) with JSON
  errors, `Allow` headers on 405 and a 1 MiB body limit.
- CLI commands `jobgrid init`, `jobgrid enqueue`, `jobgrid list`, `jobgrid show`,
  `jobgrid stats`, `jobgrid serve` and `jobgrid worker` with `--json` output, stable exit
  codes 0/1/2 and text error messages.
- Worker loop that leases one job at a time, passes the payload on stdin, renews leases with
  a background heartbeat, captures bounded stdout/stderr tails and reports completion or
  failure with retry support.
- Deterministic synthetic demo database (`tools/make_demo.py --check`), README drift checker
  (`scripts/check_readme.py`), CI workflow and publish script.
- 189 unit tests; MIT licensed.
