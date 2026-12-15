#!/usr/bin/env bash
# Publish jobgrid 0.1.0 to github.com/davidpluharik-wq/jobgrid.
#
# Safe to run twice: each step checks whether it already happened. It never
# force-pushes and never touches any other repository.

set -euo pipefail

cd "$(dirname "$0")"

REPO="davidpluharik-wq/jobgrid"
DESCRIPTION="Single-host SQLite-backed job queue with HTTP leasing, retries, heartbeats and a CLI worker."
TOPICS='{"names":["job-queue","sqlite","distributed","http-api","worker","scheduling","cli","queue"]}'
TAG="v0.1.0"

say() { printf '\n\033[1m%s\033[0m\n' "$*"; }
ok()  { printf '  ok  %s\n' "$*"; }
skip() { printf '  --  %s\n' "$*"; }

say "Checking local repository"
if [ "$(git branch --show-current)" != "main" ] || [ -n "$(git status --porcelain)" ]; then
  echo "  Publish requires main with all changes committed." >&2
  exit 1
fi
EXPECTED_REMOTE="https://github.com/$REPO.git"
if [ "$(git remote get-url --push origin)" != "$EXPECTED_REMOTE" ]; then
  echo "  Expected origin push URL: $EXPECTED_REMOTE" >&2
  exit 1
fi
if git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
  if [ "$(git rev-parse "$TAG^{commit}")" != "$(git rev-parse HEAD)" ]; then
    echo "  $TAG points to a different commit; review the release version before publishing." >&2
    exit 1
  fi
fi

say "Checking authentication"
LOGIN=$(gh api user --jq .login)
if [ "$LOGIN" != "davidpluharik-wq" ]; then
  echo "  Logged in as $LOGIN, expected davidpluharik-wq." >&2
  echo "  Run: gh auth login -h github.com" >&2
  exit 1
fi
ok "authenticated as $LOGIN"

say "Checking the repository exists"
if gh repo view "$REPO" >/dev/null 2>&1; then
  ok "repository exists"
else
  gh repo create "$REPO" --public --description "$DESCRIPTION"
  ok "created public repository $REPO"
fi

say "Pushing main"
git push -u origin main
ok "main pushed"

say "Setting repository metadata"
gh api -X PATCH "repos/$REPO" -f description="$DESCRIPTION" >/dev/null
ok "description set"
gh api -X PUT "repos/$REPO/topics" --input - <<<"$TOPICS" >/dev/null
ok "8 topics set"

say "Tagging $TAG"
if git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
  skip "tag $TAG already exists locally"
else
  git tag -a "$TAG" -m "jobgrid 0.1.0"
  ok "tagged $TAG"
fi
git push origin "$TAG"
ok "tag pushed"

say "Creating the release"
if gh release view "$TAG" -R "$REPO" >/dev/null 2>&1; then
  skip "release $TAG already exists"
else
  gh release create "$TAG" --verify-tag -R "$REPO" --title "jobgrid 0.1.0" --notes-file - <<'NOTES'
First release. Single-host SQLite-backed job queue with HTTP leasing, retries, heartbeats
and a CLI worker.

### What it does

- `jobgrid init`, `enqueue`, `list`, `show`, `stats` and `serve`: manage a SQLite job queue
  with queued, leased, done and dead states, priorities, delays, retry limits and aligned
  tables or pretty `--json` output.
- HTTP API (`GET /health`, `GET /v1/stats`, `POST /v1/jobs`, `GET /v1/jobs`,
  `GET /v1/jobs/<id>`, `POST /v1/leases`, and heartbeat/complete/fail endpoints): JSON
  errors with stable codes, `Allow` headers on 405, a 1 MiB request body limit and clean
  SIGTERM/SIGINT shutdown.
- `jobgrid worker URL --queue NAME -- COMMAND`: leases one job at a time, sends the payload
  as JSON on stdin, adds `JOBGRID_*` environment variables, renews the lease with a
  heartbeat, captures bounded output tails and reports completion or failure.
- At-least-once semantics: leases expire, attempts are counted and jobs become `dead` after
  `max_attempts` or a permanent failure. Deterministic synthetic demo database
  (`tools/make_demo.py --check`) and README drift check (`scripts/check_readme.py`).

### Notes

- Python 3.9+, zero runtime dependencies, 189 unit tests, MIT licensed.
- Single host only: no authentication, TLS or encryption and no multi-host locking. Bind to
  loopback or a trusted network and keep commands idempotent.
NOTES
  ok "release published"
fi

say "Done"
printf '  repo     https://github.com/%s\n' "$REPO"
printf '  release  https://github.com/%s/releases/tag/%s\n' "$REPO" "$TAG"
printf '  actions  https://github.com/%s/actions\n' "$REPO"
cat <<'NEXT'

Next: wait for CI to finish on Python 3.9, 3.11, 3.13 and 3.14. Once it is green,
add this line under the first heading in README.md and commit:

  [![CI](https://github.com/davidpluharik-wq/jobgrid/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/davidpluharik-wq/jobgrid/actions/workflows/ci.yml)

Only add the badge if the run passed; a red badge is worse than no badge.
NEXT
