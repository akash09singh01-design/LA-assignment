# Architecture

How the dispatcher works. The tables are in `schema.md`; the short version of the reasoning is in `DECISIONS.md`.

## 1. Processes

| Process | Started by | Role |
|---|---|---|
| Seeder | `make seed` | Creates the schema, inserts `provider_state`, loads `seed/actions.json`. Idempotent. Exits. |
| Worker ×3 | `make worker` | Recovers expired leases, reconciles, claims and sends. Runs until stopped. |
| PostgreSQL | `docker compose up` | All shared state: the queue, leases, the cooldown, and the mirror of `/sent`. |
| Provider | `docker compose up` | The kit's mock in `provider/`. |

![Processes: make seed writes to PostgreSQL; workers 1–3 (make worker) each read and write PostgreSQL and call the mock provider](artifact/architecture_hld.png)

Workers never talk to each other. Any single worker can finish the run alone.

## 2. Worker loop

Each worker repeats, one step at a time, with at most one provider request in flight (this keeps rate-limit violations bounded, §6):

1. **Recover.** Apply T7 to every `SENDING` action whose `lease_until < now()`.
2. **Reconcile.** If any action is `RECONCILING` and `pg_try_advisory_lock` succeeds, run one reconciliation pass (§5), then release the lock.
3. **Claim.** Pass the cooldown gate (§6) and claim one action (T1). If nothing is claimable, sleep `POLL_INTERVAL_S` and go back to step 1.
4. **Send.** If the claim is older than `LEASE_MARGIN_S` by the worker's monotonic clock, skip the send and let the lease expire (T7). Otherwise `POST /send` with `SEND_TIMEOUT_S` and record the outcome (§4).

On `SIGINT` or `SIGTERM` the worker finishes its current transaction and exits. `kill -9` gets no such chance; steps 1 and 2 in the surviving workers handle it.

## 3. State machine

![State machine: PENDING → SENDING (T1); SENDING → SENT (T2), → PENDING (T3, T4), → FAILED (T5), → RECONCILING (T6, T7); RECONCILING → SENT (T8), → PENDING (T9), → FAILED (T10)](artifact/machine_state.png)

Every transition is one `UPDATE … WHERE <guard>` plus one `action_history` insert, in one transaction. If the guard matches no row, nothing changes and the worker logs `stale_result`, including any `receipt_id` it received; reconciliation will find that receipt in `/sent`. Each transition clears the columns that belong to the state it leaves (schema §2).

| # | Transition | Trigger | Guard | Sets |
|---|---|---|---|---|
| T1 | `PENDING → SENDING` | Claim | `status = 'PENDING'`, `next_attempt_at <= now()`, no row in `provider_receipts` for the action, cooldown closed (checked under the `provider_state` lock in the same transaction), row not locked (`SKIP LOCKED`) | `lease_owner`, new `lease_token`, `lease_until = now() + LEASE_S`, `attempt_count + 1` |
| T2 | `SENDING → SENT` | `200` with a valid `receipt_id` | `status = 'SENDING'`, `lease_token = mine` | `receipt_id` |
| T3 | `SENDING → PENDING` | `429` | `status = 'SENDING'`, `lease_token = mine`, `attempt_count < MAX_ATTEMPTS` | `next_attempt_at = cooldown_until`; `provider_state.cooldown_until` extended in the same transaction (§6) |
| T4 | `SENDING → PENDING` | `500` | `status = 'SENDING'`, `lease_token = mine`, `attempt_count < MAX_ATTEMPTS` | `next_attempt_at = now() + backoff(attempt_count)` |
| T5 | `SENDING → FAILED` | A `4xx` other than `429`; or `429`/`500` with `attempt_count >= MAX_ATTEMPTS` | `status = 'SENDING'`, `lease_token = mine` | `failure_reason` |
| T6 | `SENDING → RECONCILING` | Timeout, connection error, unparseable `200`, or a `5xx` other than `500` | `status = 'SENDING'`, `lease_token = mine` | `reconcile_after = now()` |
| T7 | `SENDING → RECONCILING` | Lease expired (any worker, loop step 1) | `status = 'SENDING'`, `lease_until < now()` | `reconcile_after = now()` |
| T8 | `RECONCILING → SENT` | Reconciliation finds a receipt | `status = 'RECONCILING'`, receipt exists in `provider_receipts` | `receipt_id` = first mirrored receipt for the action |
| T9 | `RECONCILING → PENDING` | Proven absent | `status = 'RECONCILING'`, no receipt, `synced_through > reconcile_after`, `attempt_count < MAX_ATTEMPTS` | `next_attempt_at = now()` |
| T10 | `RECONCILING → FAILED` | Proven absent, attempts exhausted | As T9, but `attempt_count >= MAX_ATTEMPTS` | `failure_reason = 'max attempts exceeded'` |

**Invariants**

- At most one worker holds a live lease on an action. T1 requires `PENDING` and takes a row lock.
- An action with a mirrored receipt is never claimed (T1 guard).
- An action leaves `RECONCILING` for `PENDING` only through T9, which requires proof of absence (§5).
- `SENT` and `FAILED` have no outgoing transitions.
- Every transition writes exactly one `action_history` row in the same transaction.

## 4. Classifying a `/send` result

| Result | Transition |
|---|---|
| `200` whose JSON body has a non-empty string `receipt_id` | T2 |
| `200` with any other body | T6 (the provider may have sent) |
| `429` | T3, or T5 if attempts are exhausted |
| `500` | T4, or T5 if attempts are exhausted |
| Other `4xx` | T5 (rejected; resending will not help) |
| Other `5xx` | T6 (not covered by the brief's "nothing was sent") |
| Timeout after `SEND_TIMEOUT_S`, connection refused/reset/closed, any transport error | T6 |

## 5. Reconciliation

**Who runs it.** Any worker, in loop step 2, while at least one action is `RECONCILING`. `pg_try_advisory_lock` makes sure only one pass runs at a time. The lock is tied to the worker's database session, so `kill -9` releases it.

**A pass.**

1. Read `pass_started_at = now()` from the database.
2. Repeat: pass the cooldown gate (§6); `GET /sent?since=<sent_cursor>` (omit `since` while the cursor is null); validate the page. In one transaction, insert its receipts into `provider_receipts` (`ON CONFLICT (receipt_id) DO NOTHING`) and set `sent_cursor` to `next` if `next` is not null. Stop when a page has no receipts: that is the end of the list.
3. Having reached the end: set `synced_through = pass_started_at`.
4. Apply T8 to every `RECONCILING` action that has a receipt, then T9 or T10 to every one that has none and `reconcile_after < synced_through`.

Any provider error (`429`, `500`, timeout, drop, malformed page) ends the pass early. A `429` also extends the cooldown. Only committed pages advance the cursor, so the next pass resumes where this one stopped, and GET requests are safe to repeat.

**Why absence is proof.** `reconcile_after` is set only after the request has ended: the client gave up or saw the connection close (T6), or the lease expired after the dead worker's connection closed (T7). The provider records a send before it hangs or drops (the brief says so and `provider/server.py` does it), so any receipt for that request was already in `/sent` at `reconcile_after`. A pass that started later and read to the end has therefore seen it. The one gap: a worker that freezes, rather than dies, after its last check could still send after its lease expired. `DECISIONS.md` §2 states the guarantee.

**Anomalies, logged and never acted on.**
- More than one receipt for one `action_id` (a duplicate send).
- A receipt whose recipient differs from the action's.
- A receipt for an action that is already `SENT` with a different `receipt_id`.
- A receipt for an `action_id` that is not in `actions`.

## 6. Rate limiting: the cooldown gate

Before every provider request (`/send` and `/sent`):

```
BEGIN
  SELECT cooldown_until, now() FROM provider_state FOR UPDATE
  if cooldown_until > now():
      COMMIT; sleep(cooldown_until - now()); start again
  for /send: claim the action (T1) in this same transaction
COMMIT
issue the HTTP request immediately (no transaction open)
```

On a `429`, in one transaction that locks `provider_state` first: `cooldown_until = greatest(cooldown_until, now() + Retry-After)`, then T3 for a send. `Retry-After` is read as seconds or an HTTP date; a missing or unreadable value means `DEFAULT_RETRY_AFTER_S`.

**Why this meets `verify.py` check 3.** Each worker has at most one request in flight. When a window opens, at most three requests can already be on their way, including the one that received the `429`. Every request started afterwards first sees the new `cooldown_until` and waits. A request can arrive more than 100 ms into a window only if it passed the gate before the `429` was committed and then spent over 100 ms in transit, which should not happen on a local network.

## 7. Seeding

`make seed`, in one transaction:

1. Create the schema if it does not exist (schema.md).
2. Insert the single `provider_state` row if it is missing.
3. Validate `SEED_FILE`: a list of objects with non-empty string `id`, `recipient` and `body`, and no duplicate `id`. Any invalid entry aborts the seed with an error that names it.
4. Insert each action as `PENDING` (`ON CONFLICT (action_id) DO NOTHING`), with a history row `NULL → PENDING` for each new row.

Running it again changes nothing.

## 8. Configuration

All values come from the environment. The timeout defaults are set from the kit provider's normal response time of 20–120 ms.

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL connection string. |
| `PROVIDER_URL` | required | Provider base URL. |
| `WORKER_ID` | `<hostname>-<pid>` | Written to `lease_owner`, history rows and logs. |
| `SEED_FILE` | `seed/actions.json` | Seed input. |
| `SEND_TIMEOUT_S` | `2` | Total timeout per provider request. |
| `LEASE_S` | `10` | Lease length. Startup fails unless `LEASE_S >= SEND_TIMEOUT_S + LEASE_MARGIN_S`. |
| `LEASE_MARGIN_S` | `5` | Safety margin, and the maximum claim age at which a send may still start. |
| `MAX_ATTEMPTS` | `20` | Backstop on claims per action; with recoverable faults it is never reached. |
| `RETRY_BACKOFF_BASE_S` | `0.5` | First backoff after a `500`; doubles per attempt. |
| `RETRY_BACKOFF_MAX_S` | `10` | Backoff cap. |
| `DEFAULT_RETRY_AFTER_S` | `1` | Cooldown used when `Retry-After` is missing or unparseable. |
| `POLL_INTERVAL_S` | `0.2` | Idle sleep when nothing is claimable. |

**Timing budget for the kill.** The worker is killed at 60 s. Its lease expires by about 70 s (T7). The next pass proves the action sent or absent within a few seconds (T8/T9). If absent, it is resent by about 75 s, leaving about 45 s of slack.

## 9. Observability

- `action_history` holds every transition, with `worker_id`, `attempt_number`, `http_status`, `receipt_id`, `outcome` and `detail`.
- Workers log one JSON line per event to stdout: transitions, `stale_result`, cooldowns set and waited out, reconciliation passes, and anomalies.
- `psql` is the inspection tool; there is no HTTP API.
