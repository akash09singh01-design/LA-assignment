# Database Schema

Four tables. `make seed` creates them. The state machine that drives `actions.status` is defined in architecture §3.

| Table | Holds |
|---|---|
| `actions` | Each seeded action: its payload and current state. |
| `action_history` | One append-only row per state transition. |
| `provider_receipts` | A local mirror of the provider's `/sent`. |
| `provider_state` | A single row: the shared cooldown and the reconciliation cursor. |

## 1. DDL

```sql
CREATE TABLE IF NOT EXISTS actions (
    action_id        TEXT        PRIMARY KEY,
    recipient        TEXT        NOT NULL,
    body             TEXT        NOT NULL,
    status           TEXT        NOT NULL DEFAULT 'PENDING'
                     CHECK (status IN ('PENDING', 'SENDING', 'RECONCILING', 'SENT', 'FAILED')),
    attempt_count    INTEGER     NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner      TEXT,
    lease_token      UUID,
    lease_until      TIMESTAMPTZ,
    reconcile_after  TIMESTAMPTZ,
    receipt_id       TEXT        UNIQUE,
    failure_reason   TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT lease_iff_sending CHECK ((status = 'SENDING') = (lease_token IS NOT NULL)),
    CONSTRAINT lease_columns_together CHECK (
        (lease_token IS NULL) = (lease_owner IS NULL) AND (lease_token IS NULL) = (lease_until IS NULL)
    ),
    CONSTRAINT reconcile_after_iff_reconciling CHECK ((status = 'RECONCILING') = (reconcile_after IS NOT NULL)),
    CONSTRAINT receipt_iff_sent                CHECK ((status = 'SENT')        = (receipt_id IS NOT NULL)),
    CONSTRAINT reason_iff_failed               CHECK ((status = 'FAILED')      = (failure_reason IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS actions_claimable   ON actions (next_attempt_at) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS actions_sending     ON actions (lease_until)     WHERE status = 'SENDING';
CREATE INDEX IF NOT EXISTS actions_reconciling ON actions (reconcile_after) WHERE status = 'RECONCILING';

CREATE TABLE IF NOT EXISTS action_history (
    history_id      BIGSERIAL   PRIMARY KEY,
    action_id       TEXT        NOT NULL REFERENCES actions (action_id),
    attempt_number  INTEGER     NOT NULL,
    from_status     TEXT,
    to_status       TEXT        NOT NULL,
    transition      TEXT        NOT NULL,
    outcome         TEXT,
    worker_id       TEXT,
    http_status     INTEGER,
    receipt_id      TEXT,
    detail          TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS action_history_by_action ON action_history (action_id, history_id);

CREATE TABLE IF NOT EXISTS provider_receipts (
    seq         BIGSERIAL   PRIMARY KEY,
    receipt_id  TEXT        NOT NULL UNIQUE,
    action_id   TEXT        NOT NULL,
    recipient   TEXT        NOT NULL,
    sent_at     TEXT        NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS provider_receipts_by_action ON provider_receipts (action_id, seq);

CREATE TABLE IF NOT EXISTS provider_state (
    id              BOOLEAN     PRIMARY KEY DEFAULT TRUE CHECK (id),
    cooldown_until  TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
    sent_cursor     TEXT,
    synced_through  TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

## 2. `actions`

Each seeded action has exactly one row. Its payload never changes after seeding.

| Column | Meaning |
|---|---|
| `status` | Current state (architecture §3). |
| `attempt_count` | Number of claims (T1). Compared with `MAX_ATTEMPTS`. |
| `next_attempt_at` | Earliest time T1 may claim the action. Set by T3, T4 and T9. |
| `lease_owner`, `lease_token`, `lease_until` | Set only while `SENDING`. The token fences the sending worker's updates: once the lease has expired and the token is cleared, a late result from that worker matches nothing. |
| `reconcile_after` | Set only while `RECONCILING`: when the uncertain request ended. Reconciliation may prove absence only with a read of `/sent` that started after this time (architecture §5). |
| `receipt_id` | Set only when `SENT`. `UNIQUE`, so one receipt can never be attached to two actions. |
| `failure_reason` | Set only when `FAILED`. |
| `updated_at` | Set to `now()` by every transition. |

The `CHECK` constraints mean each state carries exactly its own columns. A transition that forgets to set or clear one of them fails instead of leaving inconsistent state.

**Indexes.** One partial index per working state, each serving exactly one query:
- `actions_claimable`: T1.
- `actions_sending`: T7.
- `actions_reconciling`: the T8–T10 sweep.

## 3. `action_history`

Append-only; rows are never updated or deleted. Every transition inserts one row in the same transaction as its `UPDATE`.

| Column | Meaning |
|---|---|
| `attempt_number` | The action's `attempt_count` after the transition. |
| `from_status` | `NULL` for the seed row. |
| `transition` | `SEED`, `T1` … `T10`. |
| `outcome` | Why the transition happened: `CLAIMED`, `OK`, `RATE_LIMITED`, `SERVER_ERROR`, `REJECTED`, `TIMEOUT`, `CONNECTION_ERROR`, `INVALID_RESPONSE`, `LEASE_EXPIRED`, `RECEIPT_FOUND`, `PROVEN_ABSENT`, `MAX_ATTEMPTS`. |
| `http_status`, `receipt_id`, `detail` | Whatever the provider returned, and any diagnostic text, when relevant. |

Example: an action whose first send ends in a connection error before reaching the provider, is proven absent, and is then resent.

| `attempt_number` | `from_status → to_status` | `transition` | `outcome` |
|---:|---|---|---|
| 0 | `NULL → PENDING` | `SEED` | |
| 1 | `PENDING → SENDING` | T1 | `CLAIMED` |
| 1 | `SENDING → RECONCILING` | T6 | `TIMEOUT` |
| 1 | `RECONCILING → PENDING` | T9 | `PROVEN_ABSENT` |
| 2 | `PENDING → SENDING` | T1 | `CLAIMED` |
| 2 | `SENDING → SENT` | T2 | `OK` |

After an injected hang or drop the provider has already recorded the send, so the third row would instead be `RECONCILING → SENT` (T8, `RECEIPT_FOUND`) and no resend happens.

## 4. `provider_receipts`

A mirror of `/sent`, written only by the reconciler (architecture §5).

- `seq` records the order in which receipts were read, which is the provider's send order. T8 takes the receipt with the lowest `seq` for the action.
- `action_id` is deliberately not unique and has no foreign key. The table records what the provider says, including duplicates or unknown actions, so they can be detected and logged.
- `sent_at` is stored exactly as the provider returned it; nothing orders by it.

## 5. `provider_state`

A single row (`id = TRUE`), inserted by `make seed`.

| Column | Meaning |
|---|---|
| `cooldown_until` | End of the current rate-limit window; `-infinity` when none. Shared by all workers (architecture §6). |
| `sent_cursor` | Last committed `next` from `/sent`; `NULL` before the first page. |
| `synced_through` | `pass_started_at` of the last pass that read `/sent` to the end. T9 and T10 require `reconcile_after < synced_through`. |

Every transaction that touches both this row and `actions` locks this row first. That fixed order rules out deadlocks between the claim (T1) and the `429` path (T3).
