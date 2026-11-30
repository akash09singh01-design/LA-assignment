# DECISIONS

Three workers share one PostgreSQL database and nothing else. Full design: `docs/`.

## 1. State machine

Five states; `SENT` and `FAILED` are final. Each guard is checked inside the `UPDATE` itself.

| From → to | When | Guard |
|---|---|---|
| `PENDING → SENDING` | A worker claims it | Due, not held by another worker (`SKIP LOCKED`), no known receipt, no rate-limit cooldown open. The worker gets a lease: a token that expires after `LEASE_S`. |
| `SENDING → SENT` | `200` with a `receipt_id` | The worker's lease token still matches. |
| `SENDING → PENDING` | `429` (retry after the cooldown) or `500` (retry after a backoff) | Same, and attempts remain. |
| `SENDING → FAILED` | Any other `4xx`, or attempts used up | Same. |
| `SENDING → RECONCILING` | Timeout, dropped connection, unreadable reply | Same. The email may or may not have gone out. |
| `SENDING → RECONCILING` | The lease expired (the worker died) | Any worker; the old token is voided, so a late reply changes nothing. |
| `RECONCILING → SENT` | The provider's `/sent` list has a receipt for it | — |
| `RECONCILING → PENDING` / `FAILED` | Proven not sent (§2) | `FAILED` only if attempts are used up. |

Every change also writes one row to `action_history`, in the same transaction.

## 2. When the provider times out after possibly sending

The provider does not deduplicate, so a blind resend can send the email twice. A timed-out action is never resent without proof it was not sent: a complete read of `/sent`, started after the request ended, with no receipt for it. If a receipt is there, the action is `SENT`.

- **Guaranteed:** no resend without that proof.
- **Relies on:** the provider recording a send before it hangs or drops, as the brief says and `provider/server.py` does.
- **Not guaranteed:** a worker that freezes (not dies) after its last check and wakes after its lease expired can still send a duplicate. The window is small, not zero.
- **Not claimed:** exactly-once delivery. No client can promise that with this API.

## 3. What I would ask the provider for

An idempotency key on `POST /send`: if an `action_id` was already sent, return the original receipt instead of sending again. It makes every retry safe, including the frozen-worker case, and the provider already stores `action_id`.

## 4. What `verify.py` cannot catch, and what I check instead

It sees only the provider: not the email body, not our records (an action stuck in `SENDING` or wrongly `FAILED`), not whether our stored receipt is the provider's. I checked them after every test run, from the database: every action ends `SENT` or `FAILED`, receipts match `/sent`, and each action's history replays to its final state.

## 5. What breaks first at 50,000 actions an hour

That is about 14 a second; the provider allows 12. The provider's rate breaks first: we need a higher quota or a batch endpoint. Next, our own throughput: a hang holds one of three workers for 2 s, and we only react to `429`s. I would add workers, cap requests in flight in the database, and pace to the published rate.

## 6. Deliberately not built

No HTTP API, message broker, dead-letter table, lease heartbeat or separate reconciler process; the database covers them. No proactive pacing: reacting to `429` already runs clean (§7).

## 7. `verify.py` results

The kit's procedure and defaults (one worker `kill -9`ed at 60 s, stop at 120 s): **nothing out of bounds.** 500 of 500 sent, no duplicates, at most 2 requests in a rate-limit window, none late; last send at about 80 s. All 38 hangs and drops were found in `/sent`, none resent. The killed worker was idle at 60 s; a kill mid-send, tested on our fake provider, recovered in 10 s without a resend.
