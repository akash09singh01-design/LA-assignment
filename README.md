# Outreach dispatcher

Sends 500 scheduled outreach emails through an unreliable provider, without sending any email
twice and without losing any. Three copies of the same worker run side by side. They never talk to
each other: they share one PostgreSQL database, which holds each action's state, who is working on
it, and the provider's rate-limit cooldown.

How it works and why: [`DECISIONS.md`](DECISIONS.md) (one page). The full design is in
[`docs/`](docs/); start with [`docs/architecture.md`](docs/architecture.md).

## Prerequisites

- Python 3.12, `make`, and Docker with Compose.
- The dependencies: `pip install -r requirements.txt` (or `uv sync`). If they are not installed,
  `make seed` creates `.venv` and installs them itself, which needs network access.

`docker-compose.yml`, `provider/`, `verify.py` and `seed/actions.json` are the take-home kit's
files, unchanged.

## Running it

```sh
docker compose up -d --build --wait   # PostgreSQL 16 and the mock provider
make seed                             # creates the tables and loads the 500 actions
make worker                           # one worker in the foreground; start three of them
python3 verify.py                     # the kit's report, once the workers have stopped
```

`make seed` and `make worker` read `DATABASE_URL` and `PROVIDER_URL` from the environment. If they
are not set, they default to the kit's local addresses: `postgresql://dispatch:dispatch@127.0.0.1:5432/dispatch`
and `http://127.0.0.1:8080`.

- **`make seed`** is safe to run twice; the second time it prints `nothing changed`. A malformed
  entry in `seed/actions.json` stops it with a message naming the entry, and nothing is loaded.
- **`make worker`** runs until it is stopped. Ctrl-C or `SIGTERM` lets it finish the action in
  hand, then exit. After `kill -9` there is nothing to clean up: the other workers notice the dead
  worker's lease expire, check the provider's `/sent` for what it was sending, and finish the job.
- The worker writes one JSON line per event to stdout (`claimed`, `sent`, `rate_limited`,
  `cooldown_wait`, `reconciled`, `stale_result`, anomalies, ...).
- Inspect with `psql "$DATABASE_URL"`: `actions` holds each action's state, `action_history` has
  one row per transition.

  ```sql
  SELECT status, count(*) FROM actions GROUP BY 1;
  SELECT transition, outcome, count(*) FROM action_history GROUP BY 1, 2 ORDER BY 1, 2;
  ```

## Configuration

All values come from environment variables; the table is architecture §8
([`docs/architecture.md`](docs/architecture.md#8-configuration) is the source of truth). The
Makefile supplies development defaults for `DATABASE_URL` and `PROVIDER_URL` only if they are unset.

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL connection string |
| `PROVIDER_URL` | required | Provider base URL |
| `WORKER_ID` | `<hostname>-<pid>` | Written to `lease_owner`, history rows and logs |
| `SEED_FILE` | `seed/actions.json` | Seed input |
| `SEND_TIMEOUT_S` | `2` | Total timeout per provider request |
| `LEASE_S` | `10` | Lease length; startup fails unless `LEASE_S >= SEND_TIMEOUT_S + LEASE_MARGIN_S` |
| `LEASE_MARGIN_S` | `5` | Safety margin, and the maximum claim age at which a send may still start |
| `MAX_ATTEMPTS` | `20` | Backstop on claims per action |
| `RETRY_BACKOFF_BASE_S` | `0.5` | First backoff after a `500` (doubles per attempt); also paces retries of an aborted reconciliation pass |
| `RETRY_BACKOFF_MAX_S` | `10` | Backoff cap |
| `DEFAULT_RETRY_AFTER_S` | `1` | Cooldown used when `Retry-After` is missing or unparseable |
| `POLL_INTERVAL_S` | `0.2` | Idle sleep when nothing is claimable |

A bad value (missing required variable, non-numeric or non-positive duration, a lease shorter than
timeout plus margin) stops the worker at startup with a message naming the variable.

## Development

```sh
make venv            # .venv with the runtime requirements and the package
make db-up           # docker compose up: PostgreSQL on 127.0.0.1:5432 (dispatch/dispatch) and the provider
make db-down         # stops both and DELETES the database volume
make test            # unit, integration and devkit tests (needs `make db-up`)
make check           # ruff check, ruff format --check, mypy --strict src, make test
make test-contract   # provider conformance suite against $PROVIDER_URL
```

Tests use a real PostgreSQL (each test gets its own throwaway database) and fake the provider only
at the HTTP boundary.

**The fake provider** (`devkit/`) is a stand-in built from the brief before the kit arrived. The
tests use it (it can force any fault on demand), and it can run fault-heavy scenarios the kit's
defaults don't reach. Nothing in `src/dispatcher/` imports it.

```sh
.venv/bin/python -m devkit.fake_provider --port 8081   # fault rates from the environment, see devkit/README.md
```

`make test-contract` runs the provider conformance tests against `$PROVIDER_URL`, for example the
kit's provider: the behaviour the design relies on (a hang or drop is recorded before the
connection fails, `429` sends nothing, `/sent` paging).

## How it was verified

- **The test suite** (`make test`, 440 tests, against a real PostgreSQL): every state transition and
  its guard, concurrent claims, lease expiry and recovery, `kill -9` mid-send, the shared `429`
  cooldown, `500` backoff, hangs and drops resolved from `/sent` (receipt found, and proven absent),
  resuming `/sent` after a crash, and malformed provider replies.
- **The kit's own check, three runs**, done exactly as the kit's README describes (one from a fresh
  clone): `verify.py` reported nothing out of bounds each time. The results are in
  `DECISIONS.md` §7.
- **Fault-heavy runs** on the fake provider (15 % hangs, or all four faults at 10 %), with a kill
  timed to land mid-send: no duplicates, and after each run a check that every action ended `SENT`
  or `FAILED` with a history that matches.

## Repository layout

```
Makefile                 seed, worker, test, check, db-up/db-down, ...
docker-compose.yml       the kit's: PostgreSQL 16 and the mock provider
provider/  verify.py     the kit's mock provider and report, unchanged
seed/actions.json        the kit's 500 actions
src/dispatcher/
  config.py              environment configuration, checked at startup
  schema.sql             the four tables (docs/schema.md)
  db.py  seed.py         database connection; `make seed`
  provider.py            HTTP client; sorts every reply into sent, retry, failed, or unknown
  retry_after.py         reads the Retry-After header
  gate.py                the shared rate-limit cooldown, checked before every request
  transitions.py         every state change: one guarded UPDATE plus one history row
  reconcile.py           reads /sent to settle unknown outcomes, one worker at a time
  worker.py              the worker loop; `make worker`
  log.py                 one JSON line per event
devkit/                  fake provider and a local copy of verify's checks (development only)
scripts/                 test-data generator, drain measurement
tests/                   unit/, integration/, devkit/, contract/
docs/                    architecture.md (how it works), schema.md (the tables)
DECISIONS.md             the one-page decision record
```

