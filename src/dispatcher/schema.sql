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
